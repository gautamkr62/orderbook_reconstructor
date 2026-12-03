#include "engine/validator.hpp"

#include "utils/price_parser.hpp"
#include "engine/delta.hpp"
#include "utils/metrics.hpp"
#include "engine/apply_delta.hpp"
#include "engine/comparebooks.hpp"
#include "utils/json_levels.hpp"
#include "engine/snapshot_parser.hpp"

#include <simdjson.h>

#include <iostream>
#include <sstream>
#include <thread>
#include <chrono>
#include <iomanip>
#include <algorithm>


// ---------------------------------------------------------------------
// Constructor / Destructor
// ---------------------------------------------------------------------
Validator::Validator(DiffHistoryBuffer &history,
                     RestClient &rest,
                     SymbolEngine &engine,
                     MetricsCollector& metrics,
                     size_t window_size,
                     std::chrono::seconds interval)
    : history_(history), rest_(rest), engine_(engine), metrics_(metrics), window_size_(window_size), interval_(interval),
      next_due_(std::chrono::steady_clock::now() + interval) {}

Validator::~Validator()
{
    stop();
}

void Validator::stop()
{
    {
        // Under the mutex so a sleeper cannot miss the wake-up.
        std::lock_guard<std::mutex> lock(cv_mutex_);
        running_.store(false, std::memory_order_release);
    }
    cv_.notify_all();
}

bool Validator::sleepFor(std::chrono::milliseconds d)
{
    std::unique_lock<std::mutex> lock(cv_mutex_);
    return !cv_.wait_for(lock, d, [this] { return !running_.load(std::memory_order_acquire); });
}

void Validator::updateTimestamp()
{
    last_validation_timestamp_ms_.store(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count(),
        std::memory_order_release);
}

// ---------------------------------------------------------------------
// validateIfDue() – called by the ValidatorService thread
// ---------------------------------------------------------------------
void Validator::validateIfDue(std::chrono::steady_clock::time_point now)
{
    if (!running_.load(std::memory_order_acquire) || now < next_due_)
        return;
    next_due_ = now + interval_;

    // Only a live engine has a book worth checking (not during bootstrap or
    // resync, when it declines freezes anyway).
    if (!engine_.isLive() || engine_.isSyncing())
        return;

    try {
        performValidation();
    } catch (const std::exception& e) {
        // Keep validating this symbol next interval instead of dying silently.
        std::cerr << "[Validator] " << engine_.symbol() << ": validation aborted: " << e.what() << std::endl;
    }
    next_due_ = std::chrono::steady_clock::now() + interval_;
}

// ---------------------------------------------------------------------
// performValidation() – Orchestrates validation with retry logic
// ---------------------------------------------------------------------
bool Validator::performValidation()
{
    if (engine_.isSyncing())
    {
        metrics_.incValidationSkipped();
        return false;
    }

    std::cout << "[Validator] " << engine_.symbol() << ": starting validation cycle..." << std::endl;
    cycle_skipped_ = false;

    auto runAttempt =
        [&](std::string &mismatch_details,
            bool &snapshot_ahead,
            bool &validation_completed) -> bool
    {
        validation_completed = false;
        snapshot_ahead = false;

        // ---- Build shadow ----
        ShadowResult shadow_result;
        if (!buildShadowBook(shadow_result))
        {
            updateTimestamp();
            return false;
        }

        // ---- Freeze live book ----
        uint64_t F = 0;
        std::vector<std::pair<int64_t, uint64_t>> frozen_bids;
        std::vector<std::pair<int64_t, uint64_t>> frozen_asks;
        int64_t known_bid_floor = 0;
        int64_t known_ask_ceiling = INT64_MAX;

        if (!freeze(F, frozen_bids, frozen_asks, known_bid_floor, known_ask_ceiling))
        {
            updateTimestamp();
            return false;
        }

        const uint64_t S = shadow_result.boundary.last_update_id;

        // ---- Snapshot ahead of freeze? Not a failure, just an abort/retry. ----
        if (S > F)
        {
            snapshot_ahead = true;   // signal the caller for immediate retry
            size_t gap = S - F;
            if (gap < 2000)
            {
                
                std::cout << "[Validator] Snapshot ahead (gap=" << gap
                          << "). Waiting for live book to catch up..." << std::endl;

                // Wait up to 5 seconds for the live book to catch up.
                auto start = std::chrono::steady_clock::now();
                const auto timeout = std::chrono::seconds(5);
                while (true)
                {
                    if (!sleepFor(std::chrono::milliseconds(50)))
                        return false;  // stopping
                    uint64_t current_F = engine_.getLastAppliedSeq();
                    if (current_F >= S)
                    {
                        break;
                    }
                    if (std::chrono::steady_clock::now() - start > timeout)
                    {
                        std::cout << "[Validator] Timeout waiting for live book to catch up." << std::endl;
                        break;
                    }
                }

                // Re‑freeze after waiting.
                if (!freeze(F, frozen_bids, frozen_asks, known_bid_floor, known_ask_ceiling))
                {
                    updateTimestamp();
                    return false;
                }

                // After waiting, check if live book actually caught up.
                if (F < S)
                {
                    // Still behind – cannot replay forward.
                    std::cout << "[Validator] Live book still behind snapshot (F=" << F
                              << " < S=" << S << "). Skipping this round." << std::endl;
                    updateTimestamp();
                    cycle_skipped_ = true;
                    return false;
                }
                // Now F >= S, proceed with replay and comparison.
            }
            else
                {
                    // Large gap – usually means engine is temporarily behind.
                    // Count consecutive large gaps; if they persist, force a resync.
                    ++consecutive_large_gap_;

                    std::cout << "[Validator] LARGE GAP: snapshot=" << shadow_result.boundary.last_update_id<< " live_F="<< F<< " gap=" << gap<< " consecutive=" << consecutive_large_gap_ << '\n';

                    if (consecutive_large_gap_ >= MAX_CONSECUTIVE_LARGE_GAP)
                    {
                        std::cerr << "[Validator] Consecutive large gaps threshold reached. "
                                << "Triggering resync." << std::endl;
                        consecutive_large_gap_ = 0;   // reset after triggering resync
                        engine_.triggerResync();
                        updateTimestamp();
                        cycle_skipped_ = true;
                        return false;  // resync will happen asynchronously; skip this round
                    }

                    std::cout << "[Validator] Large gap detected: " << gap << ". Skipping this round." << std::endl;
                    updateTimestamp();
                    cycle_skipped_ = true;
                    return false;
                }
        }

        // ---- Replay ----
        if (!replayHistory(S, F, *shadow_result.book))
        {
            updateTimestamp();
            return false;
        }

        // From here on, validation genuinely ran -- a false return below
        // means a REAL mismatch, not an abort.
        validation_completed = true;

        // ---- Drift telemetry (informational only, not correctness) ----
        ++validation_attempts_;

        const auto& shadow_bids = shadow_result.book->bids();
        const auto& shadow_asks = shadow_result.book->asks();

        size_t bid_tail_drift =
            shadow_result.boundary.bid_depth > shadow_bids.size()
                ? shadow_result.boundary.bid_depth - shadow_bids.size()
                : 0;
        size_t ask_tail_drift =
            shadow_result.boundary.ask_depth > shadow_asks.size()
                ? shadow_result.boundary.ask_depth - shadow_asks.size()
                : 0;

        if (bid_tail_drift > 0)
            ++bid_tail_drift_attempts_;
        if (ask_tail_drift > 0)
            ++ask_tail_drift_attempts_;

        max_bid_tail_drift_ = std::max(max_bid_tail_drift_, bid_tail_drift);
        max_ask_tail_drift_ = std::max(max_ask_tail_drift_, ask_tail_drift);

        // ---- Compare ----
        // Only compare prices the live book can know: inside the REST
        // snapshot's range AND inside the range its own bootstrap snapshot
        // covered. Deeper levels that never changed since bootstrap were
        // never sent to us, so a difference there is not a reconstruction
        // error (this was the cause of the edge-of-book "mismatches").
        SnapshotBoundary compared = shadow_result.boundary;
        if (known_bid_floor > compared.worst_bid_price || known_ask_ceiling < compared.worst_ask_price)
        {
            std::cout << "[Validator] Compare range clipped to live book's known range:"
                      << " bids >= " << std::max(compared.worst_bid_price, known_bid_floor)
                      << " (REST " << compared.worst_bid_price << ")"
                      << ", asks <= " << std::min(compared.worst_ask_price, known_ask_ceiling)
                      << " (REST " << compared.worst_ask_price << ")" << std::endl;
        }
        compared.worst_bid_price = std::max(compared.worst_bid_price, known_bid_floor);
        compared.worst_ask_price = std::min(compared.worst_ask_price, known_ask_ceiling);

        // The book intentionally does not add NEW levels further than
        // MAX_DEPTH_RATIO from the best price, so compare only that band.
        if (!frozen_bids.empty() && !frozen_asks.empty()) {
            const double r = OrderBook::MAX_DEPTH_RATIO;
            const int64_t best_bid = frozen_bids.front().first;
            const int64_t best_ask = frozen_asks.front().first;
            compared.worst_bid_price = std::max(compared.worst_bid_price,
                best_bid - static_cast<int64_t>(static_cast<double>(best_bid) * r));
            compared.worst_ask_price = std::min(compared.worst_ask_price,
                best_ask + static_cast<int64_t>(static_cast<double>(best_ask) * r));
        }

        bool passed = compareBooks(
            shadow_bids,
            shadow_asks,
            frozen_bids,
            frozen_asks,
            compared,
            mismatch_details);

        updateTimestamp();

        if (passed)
        {
            success_count_.fetch_add(1, std::memory_order_relaxed);
            std::cout << "[Validator] Validation PASSED "
                      << "(tail drift: bid=" << bid_tail_drift
                      << ", ask=" << ask_tail_drift << ")" << std::endl;
        }
        else
        {
            // metrics_.incValidationMismatch();
        }

        return passed;
    };

    // ---- Attempt 1 ----
    std::string mismatch_details_1;
    bool snapshot_ahead_1 = false;
    bool completed_1 = false;

    if (runAttempt(mismatch_details_1, snapshot_ahead_1, completed_1))
    {
        metrics_.incValidationSuccess();
        return true;
    }
    if (cycle_skipped_)
    {
        metrics_.incValidationSkipped();  // not comparable this round; no retry
        return false;
    }
    const bool attempt1_genuine_failure = completed_1;

    // ---- Retry policy ----
    if (snapshot_ahead_1)
    {
        std::cout << "[Validator] Snapshot ahead. Retrying immediately." << std::endl;
    }
    else
    {
        std::cout << "[Validator] Validation failed. Retrying in 5 seconds." << std::endl;
        if (!sleepFor(std::chrono::seconds(5)))
            return false;  // stopping
    }

    // ---- Attempt 2 ----
    std::string mismatch_details_2;
    bool snapshot_ahead_2 = false;
    bool completed_2 = false;

    if (runAttempt(mismatch_details_2, snapshot_ahead_2, completed_2))
    {
        if (attempt1_genuine_failure)
        {
            std::cout << "[Validator] Note: attempt 1 found a mismatch ("
                      << mismatch_details_1 << ") but attempt 2 passed. "
                      << "Not resyncing since current state is verified correct."
                      << std::endl;
        }
        std::cout << "[Validator] Retry PASSED." << std::endl;
        metrics_.incValidationSuccess();
        return true;
    }
    const bool attempt2_genuine_failure = completed_2;

    // ---- Neither attempt completed with a genuine failure => pure abort ----
    if (!attempt1_genuine_failure && !attempt2_genuine_failure)
    {
        if (cycle_skipped_)
            metrics_.incValidationSkipped();
        else
            metrics_.incValidationAborted();  // REST / freeze / history unavailable
        std::cout << "[Validator] Validation skipped (no attempt completed "
                     "-- snapshot-ahead or transient failure). No resync."
                  << std::endl;
        return false;
    }

    // ---- At least one attempt found a genuine mismatch: real evidence. ----
    const std::string &final_mismatch =
        attempt2_genuine_failure ? mismatch_details_2 : mismatch_details_1;

    mismatch_count_.fetch_add(1, std::memory_order_relaxed);
    resyncs_triggered_.fetch_add(1, std::memory_order_relaxed);
    metrics_.incValidationMismatch();   

    std::cerr << "[Validator] Validation failed: " << final_mismatch << std::endl;

    engine_.triggerResync();
    return false;
}



// ---------------------------------------------------------------------
// freeze() – Get a consistent copy of the live book from the engine thread
// ---------------------------------------------------------------------
bool Validator::freeze(uint64_t &F,
                       std::vector<std::pair<int64_t, uint64_t>> &frozen_bids,
                       std::vector<std::pair<int64_t, uint64_t>> &frozen_asks,
                       int64_t &known_bid_floor,
                       int64_t &known_ask_ceiling)
{
    // The owning shard copies the live book between messages; nothing here
    // touches the live book or takes a lock the shard would wait on.
    SymbolEngine::FrozenBook& frozen = frozen_;
    if (!engine_.requestFreeze(frozen, std::chrono::seconds(2)))
    {
        std::cerr << "[Validator] Engine did not service the freeze request (busy or resyncing). Skipping this round." << std::endl;
        return false;
    }
    F = frozen.seq;
    known_bid_floor = frozen.known_bid_floor;
    known_ask_ceiling = frozen.known_ask_ceiling;
    OrderBook::ActiveSnapshot& snap = frozen.levels;

    std::cout << "[VALIDATOR] engine copy=" << frozen.copy_ns / 1000 << " us\n";

    // Consistency check on the copy: every level the bitmap
    // marks active must carry a non-zero quantity. O(active levels), not O(window).
    auto hasEmptyLevel = [](const std::vector<std::pair<int64_t, uint64_t>>& side) {
        return std::any_of(side.begin(), side.end(),
                           [](const auto& lvl) { return lvl.second == 0; });
    };
    if (hasEmptyLevel(snap.bids) || hasEmptyLevel(snap.asks))
    {
        std::cerr << "[Validator] Live book consistency check failed! Skipping this validation round." << std::endl;
        return false;
    }

    // Copy (not move): frozen_ keeps its capacity for the next freeze.
    frozen_bids.assign(snap.bids.begin(), snap.bids.end());
    frozen_asks.assign(snap.asks.begin(), snap.asks.end());

    if (frozen_bids.empty() || frozen_asks.empty())
    {
        std::cerr << "[Validator] Frozen book empty." << std::endl;
        return false;
    }
    metrics_.setActiveBids(frozen_bids.size()); 
    metrics_.setActiveAsks(frozen_asks.size()); 
    return true;
}

// ---------------------------------------------------------------------
// parseSnapshot() – Shared JSON → vector parsing
// ---------------------------------------------------------------------
bool Validator::parseSnapshot(const std::string &json,
                              uint64_t &snapshot_seq,
                              std::vector<std::pair<int64_t, uint64_t>> &parsed_bids,
                              std::vector<std::pair<int64_t, uint64_t>> &parsed_asks)
{
    std::cout << "[Validator] parseSnapshot: parsing JSON of size " << json.size() << " bytes" << std::endl;

    const auto &info = engine_.symbolInfo();
    std::string error;
    if (!parseDepthSnapshot(json, info.tick_decimals, info.qty_decimals,
                            snapshot_seq, parsed_bids, parsed_asks, error))
    {
        std::cerr << "[Validator] " << error << std::endl;
        std::cerr << "[Validator] JSON snippet: " << json.substr(0, 200) << "..." << std::endl;
        return false;
    }

    std::cout << "[Validator] parseSnapshot: parsed " << parsed_bids.size() << " bids and "
              << parsed_asks.size() << " asks" << std::endl;

    return true;
}

// ---------------------------------------------------------------------
// replayHistory() – Replay deltas from (S, F] with continuity check
// ---------------------------------------------------------------------
bool Validator::replayHistory(uint64_t S, uint64_t F, ShadowBook &shadow)
{
    if (S == F)
    {
        // No deltas needed; snapshot is already at the frozen sequence.
        return true;
    }

    std::vector<Delta> deltas;
    if (!history_.getRange(S, F, deltas))
    {
        std::cerr << "[Validator] getRange(" << S << ", " << F << ") failed." << std::endl;
        return false;
    }

    std::cout << "[Replay] Replaying " << deltas.size() << " deltas from "
              << S << " to " << F << std::endl;

    if (deltas.empty())
    {
        std::cerr << "[Validator] No deltas in range despite S != F." << std::endl;
        return false;
    }

    uint64_t expected = S + 1;
    for (const auto &d : deltas)
    {
        if (d.U > expected)
        {
            std::cerr << "[Validator] Gap in history: expected U=" << expected
                      << " but got U=" << d.U << std::endl;
            return false;
        }
        expected = d.u + 1;
    }

    for (const auto &d : deltas)
    {
        shadow.apply(d);
    }

    return true;
}
bool Validator::buildShadowBook(ShadowResult &result)
{
    const auto &info = engine_.symbolInfo();

    RestResponse response = rest_.fetchDepthSnapshot(info.symbol, 5000);
    if (!response.ok())
    {
        std::cerr << "[Validator] REST snapshot failed. Status=" << response.status
                  << " body=" << response.body.substr(0, 200) << std::endl;
        return false;
    }

    uint64_t S = 0;
    std::vector<std::pair<int64_t, uint64_t>> parsed_bids, parsed_asks;
    if (!parseSnapshot(response.body, S, parsed_bids, parsed_asks))
    {
        std::cerr << "[Validator] Failed to parse snapshot." << std::endl;
        return false;
    }

    // ------------------------------------------------------------------
    // Safety margin: the last N ranks of a depth-limited REST snapshot
    // are subject to churn between independently-timed samples (a level
    // can flicker in/out of the top-5000 purely from normal order flow
    // between when live's last resync sampled REST and when this shadow
    // cycle's REST call fires). This is NOT a correctness bug in the
    // reconstructor -- comparing two honest, differently-timed samples
    // at the exact edge of a fixed-depth window will disagree sometimes.
    //
    // MARGIN VALUE: currently a placeholder. Before treating this as
    // final, run with [REST-RANK] logging for several hours and set
    // this to comfortably exceed the observed worst-case churn depth.
    // Confirmed observed case: a level churned all the way to rank 5000
    // (zero margin) in a live BTCUSDT session -- do not assume 200 is
    // sufficient without your own measurement.
    // ------------------------------------------------------------------
    constexpr size_t SAFETY_MARGIN = 200; 

    // Raw depth -- used for tail-drift telemetry, NOT for comparison boundary.
    result.boundary.last_update_id = S;
    result.boundary.bid_depth = parsed_bids.size();
    result.boundary.ask_depth = parsed_asks.size();

    // Margined comparison boundary -- this is what compareBooks() actually uses.
    const size_t safe_bid_count = parsed_bids.size() > SAFETY_MARGIN
        ? parsed_bids.size() - SAFETY_MARGIN
        : parsed_bids.size();
    const size_t safe_ask_count = parsed_asks.size() > SAFETY_MARGIN
        ? parsed_asks.size() - SAFETY_MARGIN
        : parsed_asks.size();

    if (safe_bid_count > 0) {
        result.boundary.worst_bid_price = parsed_bids[safe_bid_count - 1].first;
    } else if (!parsed_bids.empty()) {
        // Margin ate the whole side (tiny snapshot) -- fall back to full depth
        // rather than leaving worst_bid_price unset/stale.
        result.boundary.worst_bid_price = parsed_bids.back().first;
    }

    if (safe_ask_count > 0) {
        result.boundary.worst_ask_price = parsed_asks[safe_ask_count - 1].first;
    } else if (!parsed_asks.empty()) {
        result.boundary.worst_ask_price = parsed_asks.back().first;
    }

    std::cout << "[Validator] Snapshot: seq=" << result.boundary.last_update_id
              << ", bids=" << result.boundary.bid_depth
              << ", asks=" << result.boundary.ask_depth
              << " (compared bid_depth=" << safe_bid_count
              << ", compared ask_depth=" << safe_ask_count
              << ", worst bid=" << result.boundary.worst_bid_price
              << ", worst ask=" << result.boundary.worst_ask_price << ")" << std::endl;

    if (parsed_bids.empty() || parsed_asks.empty())
    {
        std::cerr << "[Validator] Snapshot has empty levels." << std::endl;
        return false;
    }


    shadow_.applySnapshot(parsed_bids, parsed_asks);
    result.book = &shadow_;

    return true;
}





// ---------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------
std::chrono::system_clock::time_point Validator::lastValidationTime() const
{
    int64_t ms = last_validation_timestamp_ms_.load(std::memory_order_acquire);
    return std::chrono::time_point<std::chrono::system_clock>(
        std::chrono::milliseconds(ms));
}

// ---------------------------------------------------------------------
// ValidatorService
// ---------------------------------------------------------------------
ValidatorService::~ValidatorService()
{
    stop();
    join();
}

void ValidatorService::add(Validator *validator)
{
    validators_.push_back(validator);
}

void ValidatorService::start()
{
    thread_ = std::thread([this] { run(); });
}

void ValidatorService::stop()
{
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    cv_.notify_all();
    for (Validator *v : validators_)
        v->stop();  // interrupts a validation's sleeps
}

void ValidatorService::join()
{
    if (thread_.joinable())
        thread_.join();
}

void ValidatorService::run()
{
    std::cout << "[Validator] Service started for " << validators_.size() << " symbol(s).\n";
    std::unique_lock<std::mutex> lock(mutex_);
    while (!stopping_)
    {
        lock.unlock();
        const auto now = std::chrono::steady_clock::now();
        for (Validator *v : validators_)
            v->validateIfDue(now);
        lock.lock();
        cv_.wait_for(lock, std::chrono::milliseconds(200), [this] { return stopping_; });
    }
    std::cout << "[Validator] Service stopped.\n";
}

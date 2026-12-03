#pragma once

#include "orderbook/orderbook.hpp"
#include "networking/rest_client.hpp"
#include "engine/diff_history_buffer.hpp"
#include "engine/symbol_engine.hpp"
#include "utils/metrics.hpp"
#include "engine/comparebooks.hpp"
#include "engine/shadow_book.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

/**
 * ShadowResult – carries the shadow book, its sequence, and the depths to compare.
 */
struct ShadowResult {
    ShadowBook* book = nullptr;  // the Validator's reusable shadow book
    // uint64_t snapshot_seq = 0;
    // size_t bid_depth = 0;   // number of bids returned by snapshot
    // size_t ask_depth = 0;   // number of asks returned by snapshot
    SnapshotBoundary boundary;   // <-- add this

};

/**
 * Validator – Background correctness auditor.
 *
 * Periodically checks that the live OrderBook matches the exchange's published
 * depth. Since Binance REST only returns the top N levels (up to 5000), this
 * validator compares only the portion of the book that the exchange exposes.
 *
 * Threading:
 *   - Driven by a ValidatorService thread shared by every symbol
 *     (validateIfDue()); stop() may be called from any thread.
 *   - Gets the live book's levels from SymbolEngine::requestFreeze(); never
 *     reads the live book directly.
 *   - Never modifies the live book.
 */
class Validator {
public:
    Validator(DiffHistoryBuffer& history,
              RestClient& rest,
              SymbolEngine& engine,
              MetricsCollector& metrics,
              size_t window_size = 1'000'000,
              std::chrono::seconds interval = std::chrono::seconds(60));

    ~Validator();

    // Run one validation if the interval has elapsed and the engine is live.
    // Called by the ValidatorService thread.
    void validateIfDue(std::chrono::steady_clock::time_point now);
    void stop();
    const std::string& symbol() const { return engine_.symbol(); }

    // Metrics
    uint64_t successCount() const { return success_count_.load(std::memory_order_acquire); }
    uint64_t mismatchCount() const { return mismatch_count_.load(std::memory_order_acquire); }
    uint64_t resyncsTriggered() const { return resyncs_triggered_.load(std::memory_order_acquire); }
    std::chrono::system_clock::time_point lastValidationTime() const;

private:
    void updateTimestamp();
    // Sleep up to `d`; returns false if stop() was called (abort the cycle).
    bool sleepFor(std::chrono::milliseconds d);
    bool performValidation();
    bool freeze(uint64_t& F,
                std::vector<std::pair<int64_t, uint64_t>>& frozen_bids,
                std::vector<std::pair<int64_t, uint64_t>>& frozen_asks,
                int64_t& known_bid_floor,
                int64_t& known_ask_ceiling);
    bool buildShadowBook(ShadowResult& result);
    bool parseSnapshot(const std::string& json,
                       uint64_t& snapshot_seq,
                       std::vector<std::pair<int64_t, uint64_t>>& parsed_bids,
                       std::vector<std::pair<int64_t, uint64_t>>& parsed_asks);
    bool replayHistory(uint64_t S, uint64_t F, ShadowBook& shadow);
    // bool compareBooks(const OrderBook& shadow,
    //                   const std::vector<std::pair<int64_t, uint64_t>>& frozen_bids,
    //                   const std::vector<std::pair<int64_t, uint64_t>>& frozen_asks,
    //                   size_t bid_depth,
    //                   size_t ask_depth,
    //                   std::string& mismatch_details);   // <-- updated signature

    // Members
    // No reference to the live book: its copy comes from
    // SymbolEngine::requestFreeze(), serviced by the owning shard.
    DiffHistoryBuffer& history_;
    RestClient& rest_;
    SymbolEngine& engine_;
    MetricsCollector& metrics_;


    size_t window_size_;
    std::chrono::seconds interval_;

    // Refilled from each REST snapshot. Sorted vectors sized to the snapshot
    // (~10k levels) rather than a tick-indexed window (320 MB for BTC).
    ShadowBook shadow_;

    // Reused by every freeze so the shard's copy does not allocate once warm.
    SymbolEngine::FrozenBook frozen_;
    std::chrono::steady_clock::time_point next_due_;

    std::atomic<bool> running_{true};
    std::mutex cv_mutex_;
    std::condition_variable cv_;

    std::atomic<uint64_t> success_count_{0};
    std::atomic<uint64_t> mismatch_count_{0};
    std::atomic<uint64_t> resyncs_triggered_{0};
    std::atomic<int64_t> last_validation_timestamp_ms_{0};
    size_t validation_attempts_ = 0;
    size_t bid_tail_drift_attempts_ = 0;
    size_t ask_tail_drift_attempts_ = 0;

    size_t max_bid_tail_drift_ = 0;
    size_t max_ask_tail_drift_ = 0;

    // large gap 

    size_t consecutive_large_gap_ = 0;
    bool cycle_skipped_ = false;  // this cycle found nothing comparable (not a failure)
    static constexpr size_t MAX_CONSECUTIVE_LARGE_GAP = 3;

};

/**
 * ValidatorService – one background thread that runs every symbol's Validator
 * in turn when it is due. Replaces one validator thread per symbol.
 */
class ValidatorService {
public:
    ValidatorService() = default;
    ~ValidatorService();

    ValidatorService(const ValidatorService&) = delete;
    ValidatorService& operator=(const ValidatorService&) = delete;

    void add(Validator* validator);  // before start() only
    void start();
    void stop();   // also interrupts a validation in progress
    void join();

private:
    void run();

    std::vector<Validator*> validators_;
    std::mutex mutex_;
    std::condition_variable cv_;
    bool stopping_ = false;  // guarded by mutex_
    std::thread thread_;
};

#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

/*
Per-symbol metrics. Latencies are recorded in nanoseconds, reported in µs.

Latency stages, per applied live delta (all in-process; network excluded):
  E2E         rx_time (IO callback receives the decoded frame) -> book updated
  queue wait  rx_time -> the owning shard pops the frame
  processing  pop -> book updated (parse, sequence check, apply)

Samples are recorded only after the warmup set by startBenchmark(), and not
during the settle window after each (re)connect (counted as excluded), so
bootstrap and network-backlog effects don't pollute the percentiles.
Counters count from process start.

Threading: every record*() call for a symbol comes from its owning shard
(single writer); counters may come from any thread; readers (metrics
thread, shutdown) may run concurrently and see a slightly stale view.
*/

// Log-linear latency histogram covering the whole run in fixed memory.
// Values below 64 ns are exact; above, each power of two is split into 32
// buckets (<= 3.1% relative error). Range up to ~2^40 ns (~18 min).
// Single writer; readers copy the counts.
class LatencyHistogram {
public:
    static constexpr int kSubBits = 5;
    static constexpr size_t kSub = size_t(1) << kSubBits;  // 32
    static constexpr int kMaxMsb = 40;
    static constexpr size_t kBuckets = (kMaxMsb - kSubBits) * kSub + 2 * kSub;  // 1184

    static size_t indexOf(uint64_t v) noexcept {
        if (v < 2 * kSub)
            return static_cast<size_t>(v);
        int msb = 63 - __builtin_clzll(v);
        if (msb > kMaxMsb) { msb = kMaxMsb; v = (uint64_t(2 * kSub) << (kMaxMsb - kSubBits)) - 1; }
        const uint64_t top = v >> (msb - kSubBits);  // in [32, 63]
        return static_cast<size_t>(msb - kSubBits) * kSub + static_cast<size_t>(top);
    }
    // Midpoint of a bucket, in ns.
    static double valueOf(size_t idx) noexcept {
        if (idx < 2 * kSub)
            return static_cast<double>(idx);
        const size_t shift = idx / kSub - 1;
        const uint64_t top = idx % kSub + kSub;
        const double lo = static_cast<double>(top << shift);
        return lo + static_cast<double>((uint64_t(1) << shift) - 1) / 2.0;
    }

    void record(int64_t ns) noexcept {
        const uint64_t v = ns < 0 ? 0 : static_cast<uint64_t>(ns);
        auto& c = counts_[indexOf(v)];
        c.store(c.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
        total_.store(total_.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
        if (v > max_.load(std::memory_order_relaxed))
            max_.store(v, std::memory_order_relaxed);
    }

    struct Copy {
        std::vector<uint64_t> counts;
        uint64_t total = 0;
        uint64_t max_ns = 0;
    };
    Copy copy() const {
        Copy c;
        c.counts.resize(kBuckets);
        for (size_t i = 0; i < kBuckets; ++i)
            c.counts[i] = counts_[i].load(std::memory_order_relaxed);
        c.total = 0;
        for (uint64_t n : c.counts) c.total += n;
        c.max_ns = max_.load(std::memory_order_relaxed);
        return c;
    }

    struct Summary {
        uint64_t samples = 0;
        double p50_us = 0, p99_us = 0, p999_us = 0, max_us = 0;
    };
    // Percentiles of `cur`, or of the interval (cur - prev) when prev is given.
    static Summary summarize(const Copy& cur, const Copy* prev = nullptr) {
        Summary s;
        std::vector<uint64_t> counts = cur.counts;
        if (prev && prev->counts.size() == counts.size())
            for (size_t i = 0; i < counts.size(); ++i)
                counts[i] -= std::min(counts[i], prev->counts[i]);
        uint64_t total = 0;
        size_t highest = 0;
        for (size_t i = 0; i < counts.size(); ++i) {
            total += counts[i];
            if (counts[i]) highest = i;
        }
        s.samples = total;
        if (total == 0) return s;
        auto pct = [&](double q) {
            const uint64_t rank = static_cast<uint64_t>(q * static_cast<double>(total - 1)) + 1;
            uint64_t acc = 0;
            for (size_t i = 0; i < counts.size(); ++i) {
                acc += counts[i];
                if (acc >= rank) return valueOf(i) / 1000.0;
            }
            return valueOf(highest) / 1000.0;
        };
        s.p50_us = pct(0.50);
        s.p99_us = pct(0.99);
        s.p999_us = pct(0.999);
        // Whole-run max is exact; an interval's max is its highest bucket.
        s.max_us = prev ? valueOf(highest) / 1000.0 : static_cast<double>(cur.max_ns) / 1000.0;
        return s;
    }

private:
    std::array<std::atomic<uint64_t>, kBuckets> counts_{};
    std::atomic<uint64_t> total_{0};
    std::atomic<uint64_t> max_{0};
};

enum class ResyncReason : uint8_t {
    SequenceGap,
    DroppedFrames,
    FeedStall,
    ConnectionClosed,
    Validator,
    BadFrame,
    kCount
};

inline const char* resyncReasonName(ResyncReason r) {
    switch (r) {
    case ResyncReason::SequenceGap:      return "gap";
    case ResyncReason::DroppedFrames:    return "dropped";
    case ResyncReason::FeedStall:        return "stall";
    case ResyncReason::ConnectionClosed: return "closed";
    case ResyncReason::Validator:        return "validator";
    case ResyncReason::BadFrame:         return "bad_frame";
    default:                             return "?";
    }
}

class MetricsCollector {
public:
    explicit MetricsCollector(const std::string& name = "global") : name_(name) {}

    // ---- Latency (owning shard only) ----------------------------------------
    // book_end doubles as "now" for the warmup check (no extra clock read).
    void recordLatency(std::chrono::steady_clock::time_point rx_time,
                       std::chrono::steady_clock::time_point pop_time,
                       std::chrono::steady_clock::time_point book_end) noexcept {
        if (!benchmarkActive(book_end))
            return;
        e2e_.record(toNs(book_end - rx_time));
        if (pop_time.time_since_epoch().count() != 0) {  // stage split enabled
            queue_wait_.record(toNs(pop_time - rx_time));
            processing_.record(toNs(book_end - pop_time));
        }
    }

    // Legacy entry points, kept so the pre-sharding baseline can be built
    // with these same metrics for a like-for-like A/B.
    void recordE2ELatency(std::chrono::steady_clock::time_point rx_time,
                          std::chrono::steady_clock::time_point book_end) noexcept {
        recordLatency(rx_time, {}, book_end);
    }
    void incResyncTriggered() noexcept { incResync(ResyncReason::Validator); }
    void incSettleExcluded() noexcept { bump(settle_excluded_); }

    // ---- Counters --------------------------------------------------------------
    void incDeltaApplied() noexcept { bump(delta_applied_); }

    // Validation outcomes, one per validation cycle:
    //   passed    the live book matched the exchange snapshot
    //   mismatch  a completed comparison found a real difference (-> resync)
    //   aborted   no comparison possible (REST failure/timeout, freeze or
    //             history unavailable) — infrastructure, not correctness
    //   skipped   not attempted (engine resyncing, snapshot not comparable)
    void incValidationSuccess() noexcept { bump(validation_success_); }
    void incValidationMismatch() noexcept { bump(validation_mismatch_); }
    void incValidationAborted() noexcept { bump(validation_aborted_); }
    void incValidationSkipped() noexcept { bump(validation_skipped_); }

    void incResync(ResyncReason r) noexcept {
        bump(resync_triggered_);
        bump(resync_by_reason_[static_cast<size_t>(r)]);
    }
    void incBootstrapFailure() noexcept { bump(bootstrap_failures_); }
    void addDroppedFrames(uint64_t n) noexcept { dropped_frames_.fetch_add(n, std::memory_order_relaxed); }
    void incPoolFallback() noexcept { bump(pool_fallback_allocs_); }  // IO thread
    void observeQueueDepth(uint64_t depth) noexcept {                 // owning shard
        if (depth > queue_max_depth_.load(std::memory_order_relaxed))
            queue_max_depth_.store(depth, std::memory_order_relaxed);
    }

    // ---- Active book levels (Validator) ---------------------------------------
    void setActiveBids(size_t n) noexcept { active_bids_.store(n, std::memory_order_relaxed); }
    void setActiveAsks(size_t n) noexcept { active_asks_.store(n, std::memory_order_relaxed); }

    // ---- Snapshot ----------------------------------------------------------------
    using Percentiles = LatencyHistogram::Summary;

    struct Snapshot {
        uint64_t delta_applied = 0;
        uint64_t validation_success = 0;
        uint64_t validation_mismatch = 0;
        uint64_t validation_aborted = 0;
        uint64_t validation_skipped = 0;
        uint64_t resync_triggered = 0;
        std::array<uint64_t, static_cast<size_t>(ResyncReason::kCount)> resync_by_reason{};
        uint64_t bootstrap_failures = 0;
        uint64_t dropped_frames = 0;
        uint64_t pool_fallback_allocs = 0;
        uint64_t queue_max_depth = 0;
        uint64_t settle_excluded = 0;
        size_t active_bids = 0;
        size_t active_asks = 0;

        Percentiles e2e, queue_wait, processing;
    };

    struct Histograms {
        LatencyHistogram::Copy e2e, queue_wait, processing;
    };
    Histograms histograms() const { return {e2e_.copy(), queue_wait_.copy(), processing_.copy()}; }

    Snapshot snapshot() const {
        Snapshot s;
        s.delta_applied        = load(delta_applied_);
        s.validation_success   = load(validation_success_);
        s.validation_mismatch  = load(validation_mismatch_);
        s.validation_aborted   = load(validation_aborted_);
        s.validation_skipped   = load(validation_skipped_);
        s.resync_triggered     = load(resync_triggered_);
        for (size_t i = 0; i < s.resync_by_reason.size(); ++i)
            s.resync_by_reason[i] = load(resync_by_reason_[i]);
        s.bootstrap_failures   = load(bootstrap_failures_);
        s.dropped_frames       = load(dropped_frames_);
        s.pool_fallback_allocs = load(pool_fallback_allocs_);
        s.queue_max_depth      = load(queue_max_depth_);
        s.settle_excluded      = load(settle_excluded_);
        s.active_bids          = active_bids_.load(std::memory_order_relaxed);
        s.active_asks          = active_asks_.load(std::memory_order_relaxed);
        s.e2e        = LatencyHistogram::summarize(e2e_.copy());
        s.queue_wait = LatencyHistogram::summarize(queue_wait_.copy());
        s.processing = LatencyHistogram::summarize(processing_.copy());
        return s;
    }

    // ---- Printing ----------------------------------------------------------------
    void printSnapshot(std::ostream& os = std::cout) const { os << formatSnapshot(); }

    std::string formatSnapshot() const {
        const Snapshot s = snapshot();
        const uint64_t compared = s.validation_success + s.validation_mismatch;

        std::ostringstream oss;
        oss << std::fixed << std::setprecision(2) << "[" << name_ << "] "
            << "\n========== Metrics Snapshot ==========\n"
            << "Deltas applied          : " << s.delta_applied << '\n'
            << "Validation passed       : " << s.validation_success << '\n'
            << "Validation mismatches   : " << s.validation_mismatch << '\n'
            << "Validation aborted      : " << s.validation_aborted << "  (REST/freeze/history unavailable)\n"
            << "Validation skipped      : " << s.validation_skipped << '\n'
            << "Validation success rate : "
            << (compared ? 100.0 * static_cast<double>(s.validation_success) / static_cast<double>(compared) : 0.0)
            << "%  (passed / compared)\n"
            << "Resyncs triggered       : " << s.resync_triggered << "  (";
        for (size_t i = 0; i < s.resync_by_reason.size(); ++i)
            oss << (i ? ", " : "") << resyncReasonName(static_cast<ResyncReason>(i)) << "=" << s.resync_by_reason[i];
        oss << ")\n"
            << "Bootstrap failures      : " << s.bootstrap_failures << '\n'
            << "Dropped frames          : " << s.dropped_frames << '\n'
            << "Pool fallback allocs    : " << s.pool_fallback_allocs << '\n'
            << "Queue max depth         : " << s.queue_max_depth << '\n'
            << "Active bids/asks        : " << s.active_bids << " / " << s.active_asks << '\n'
            << "Settle-excluded samples : " << s.settle_excluded << '\n';
        formatLatency(oss, "E2E       ", s.e2e);
        formatLatency(oss, "Queue wait", s.queue_wait);
        formatLatency(oss, "Processing", s.processing);
        oss << "=======================================\n";
        return oss.str();
    }

    // Latency recording starts `warmup` after this call; nothing before.
    void startBenchmark(std::chrono::seconds warmup = std::chrono::seconds(60)) {
        const auto now = std::chrono::steady_clock::now().time_since_epoch();
        start_ns_.store(toNs(now), std::memory_order_relaxed);
        record_from_ns_.store(toNs(now + warmup), std::memory_order_release);
    }

    bool benchmarkActive(std::chrono::steady_clock::time_point now =
                             std::chrono::steady_clock::now()) const noexcept {
        const int64_t from = record_from_ns_.load(std::memory_order_acquire);
        return from != 0 && toNs(now.time_since_epoch()) >= from;
    }

    const std::string& name() const { return name_; }

private:
    static int64_t toNs(std::chrono::steady_clock::duration d) noexcept {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
    }
    static void bump(std::atomic<uint64_t>& a) noexcept { a.fetch_add(1, std::memory_order_relaxed); }
    static uint64_t load(const std::atomic<uint64_t>& a) noexcept { return a.load(std::memory_order_relaxed); }

    static void formatLatency(std::ostream& os, const char* label, const Percentiles& p) {
        os << label << " samples   : " << p.samples << '\n'
           << label << " p50/p99/p99.9/max : "
           << p.p50_us << " / " << p.p99_us << " / " << p.p999_us << " / " << p.max_us << " us\n";
    }

    std::string name_;

    LatencyHistogram e2e_;
    LatencyHistogram queue_wait_;
    LatencyHistogram processing_;

    std::atomic<uint64_t> delta_applied_{0};
    std::atomic<uint64_t> validation_success_{0};
    std::atomic<uint64_t> validation_mismatch_{0};
    std::atomic<uint64_t> validation_aborted_{0};
    std::atomic<uint64_t> validation_skipped_{0};
    std::atomic<uint64_t> resync_triggered_{0};
    std::array<std::atomic<uint64_t>, static_cast<size_t>(ResyncReason::kCount)> resync_by_reason_{};
    std::atomic<uint64_t> bootstrap_failures_{0};
    std::atomic<uint64_t> dropped_frames_{0};
    std::atomic<uint64_t> pool_fallback_allocs_{0};
    std::atomic<uint64_t> queue_max_depth_{0};
    std::atomic<uint64_t> settle_excluded_{0};

    std::atomic<size_t> active_bids_{0};
    std::atomic<size_t> active_asks_{0};

    std::atomic<int64_t> start_ns_{0};
    std::atomic<int64_t> record_from_ns_{0};
};

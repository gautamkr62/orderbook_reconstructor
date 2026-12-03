#pragma once

#include <algorithm>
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
Latencies are recorded in nanoseconds and reported in microseconds (2 dp).

end-to-end application processing latency per received delta

End-to-end in-process processing latency of a live WebSocket order-book update, from receipt by your handler until both the order book and history buffer have been updated.

Latency samples are only recorded once the warmup set by startBenchmark() has
elapsed, so bootstrap / cold-cache outliers don't pollute the percentiles.
Counters (deltas, validations, resyncs) count from process start.
*/

class MetricsCollector {
public:
    // -------------------------------------------------------------------------
    // Latency tracking
    // -------------------------------------------------------------------------
    explicit MetricsCollector(const std::string& name = "global")
        : name_(name),
          e2e_(LATENCY_BUF_SIZE) {}

    // Takes both timestamps so the warmup check reuses `book_end` instead of
    // reading the clock again on the engine thread.
    void recordE2ELatency(std::chrono::steady_clock::time_point rx_time,
                          std::chrono::steady_clock::time_point book_end) noexcept {
        if (benchmarkActive(book_end))
            e2e_.record(toNs(book_end - rx_time));
    }

    // -------------------------------------------------------------------------
    // Counters
    // -------------------------------------------------------------------------

    void incValidationSuccess() noexcept {
        validation_success_.fetch_add(1, std::memory_order_relaxed);
    }

    void incValidationMismatch() noexcept {
        validation_mismatch_.fetch_add(1, std::memory_order_relaxed);
    }

    void incValidationSkipped() noexcept {
        validation_skipped_.fetch_add(1, std::memory_order_relaxed);
    }

    void incResyncTriggered() noexcept {
        resync_triggered_.fetch_add(1, std::memory_order_relaxed);
    }

    void incDeltaApplied() noexcept {
        delta_applied_.fetch_add(1, std::memory_order_relaxed);
    }

    // -------------------------------------------------------------------------
    // Active book levels
    // -------------------------------------------------------------------------

    void setActiveBids(size_t n) noexcept {
        active_bids_.store(n, std::memory_order_relaxed);
    }

    void setActiveAsks(size_t n) noexcept {
        active_asks_.store(n, std::memory_order_relaxed);
    }

    // -------------------------------------------------------------------------
    // Snapshot
    // -------------------------------------------------------------------------

    struct Percentiles {
        // Samples currently in the ring buffer, NOT the lifetime count
        // (they differ once the ring wraps).
        uint64_t samples = 0;
        double   p50_us  = 0.0;
        double   p99_us  = 0.0;
    };

    struct Snapshot {
        uint64_t delta_applied = 0;

        uint64_t validation_success = 0;
        uint64_t validation_mismatch = 0;
        uint64_t validation_skipped = 0;
        uint64_t resync_triggered = 0;

        size_t active_bids = 0;
        size_t active_asks = 0;

        Percentiles e2e;
    };

    Snapshot snapshot() const {
        Snapshot s;

        s.delta_applied       = delta_applied_.load(std::memory_order_relaxed);
        s.validation_success  = validation_success_.load(std::memory_order_relaxed);
        s.validation_mismatch = validation_mismatch_.load(std::memory_order_relaxed);
        s.validation_skipped  = validation_skipped_.load(std::memory_order_relaxed);
        s.resync_triggered    = resync_triggered_.load(std::memory_order_relaxed);
        s.active_bids         = active_bids_.load(std::memory_order_relaxed);
        s.active_asks         = active_asks_.load(std::memory_order_relaxed);

        s.e2e = e2e_.percentiles();

        return s;
    }

    // -------------------------------------------------------------------------
    // Printing
    // -------------------------------------------------------------------------

    void printSnapshot(std::ostream& os = std::cout) const {
        os << formatSnapshot();
    }

    std::string formatSnapshot() const {
        const Snapshot s = snapshot();

        std::ostringstream oss;
        oss << std::fixed << std::setprecision(2) << "[" << name_ << "] "
            << "\n========== Metrics Snapshot ==========\n"
            << "Deltas applied          : " << s.delta_applied << '\n'
            << "Validation success      : " << s.validation_success << '\n'
            << "Validation mismatches   : " << s.validation_mismatch << '\n'
            << "Validation skipped      : " << s.validation_skipped << '\n'
            << "Resyncs triggered       : " << s.resync_triggered << '\n'
            << "Active bids/asks        : "
            << s.active_bids << " / " << s.active_asks << '\n';

        formatLatency(oss, "E2E     ", s.e2e);

        oss << "=======================================\n";
        return oss.str();
    }

    // Latency recording starts `warmup` after this call. Until it is called,
    // nothing is recorded.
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

    double throughput() const {
        const int64_t start = start_ns_.load(std::memory_order_relaxed);
        if (start == 0)
            return 0.0;
        const double elapsed_s =
            (toNs(std::chrono::steady_clock::now().time_since_epoch()) - start) / 1e9;
        return elapsed_s > 0
            ? static_cast<double>(delta_applied_.load(std::memory_order_relaxed)) / elapsed_s
            : 0.0;
    }

private:
    // 2^17 samples per ring: ~3.6 h of a 10 msg/s stream, 1 MB per ring.
    static constexpr size_t LATENCY_BUF_SIZE = 1u << 17;

    // -------------------------------------------------------------------------
    // Lock-free latency ring: single writer (the engine thread), readers take
    // a best-effort copy for percentiles.
    // -------------------------------------------------------------------------
    class LatencyRing {
    public:
        explicit LatencyRing(size_t capacity) : buf_(capacity) {}

        void record(long long value_ns) noexcept {
            const uint64_t i = count_.load(std::memory_order_relaxed);
            buf_[i % buf_.size()].store(value_ns, std::memory_order_relaxed);
            count_.store(i + 1, std::memory_order_release);
        }

        Percentiles percentiles() const {
            Percentiles out;
            const uint64_t total = count_.load(std::memory_order_acquire);
            const size_t n = static_cast<size_t>(
                std::min<uint64_t>(total, buf_.size()));
            if (n == 0)
                return out;

            std::vector<long long> samples;
            samples.reserve(n);
            const uint64_t first = total - n;
            for (uint64_t i = first; i < total; ++i)
                samples.push_back(buf_[i % buf_.size()].load(std::memory_order_relaxed));

            std::sort(samples.begin(), samples.end());
            out.samples = samples.size();
            out.p50_us  = percentile(samples, 0.50) / 1000.0;
            out.p99_us  = percentile(samples, 0.99) / 1000.0;
            return out;
        }

    private:
        std::vector<std::atomic<long long>> buf_;
        std::atomic<uint64_t> count_{0};   // lifetime number of observations
    };

    static int64_t toNs(std::chrono::steady_clock::duration d) noexcept {
        return std::chrono::duration_cast<std::chrono::nanoseconds>(d).count();
    }

    static void formatLatency(std::ostream& os, const char* label, const Percentiles& p) {
        os << label << " samples        : " << p.samples << '\n'
           << label << " p50/p99        : "
           << p.p50_us << "us / " << p.p99_us << "us\n";
    }

    // -------------------------------------------------------------------------
    // Percentile
    // -------------------------------------------------------------------------

    static double percentile(
        const std::vector<long long>& sorted,
        double p)
    {
        if (sorted.empty())
            return 0.0;

        if (sorted.size() == 1)
            return static_cast<double>(sorted[0]);

        // Linear interpolation between nearest ranks.
        const double position =
            p * static_cast<double>(sorted.size() - 1);

        const size_t lower =
            static_cast<size_t>(position);

        const size_t upper =
            lower + 1;

        if (upper >= sorted.size())
            return static_cast<double>(sorted.back());

        const double fraction =
            position - static_cast<double>(lower);

        return static_cast<double>(sorted[lower]) * (1.0 - fraction)
             + static_cast<double>(sorted[upper]) * fraction;
    }

    std::string name_;

    // -------------------------------------------------------------------------
    // Latency ring (E2E only; per-stage costs are measured offline by
    // bench_latency so the live hot path reads the clock once per message)
    // -------------------------------------------------------------------------
    LatencyRing e2e_;

    // -------------------------------------------------------------------------
    // Counters
    // -------------------------------------------------------------------------
    std::atomic<uint64_t> delta_applied_{0};
    std::atomic<uint64_t> validation_success_{0};
    std::atomic<uint64_t> validation_mismatch_{0};
    std::atomic<uint64_t> validation_skipped_{0};
    std::atomic<uint64_t> resync_triggered_{0};

    // -------------------------------------------------------------------------
    // Current book state
    // -------------------------------------------------------------------------
    std::atomic<size_t> active_bids_{0};
    std::atomic<size_t> active_asks_{0};

    // steady_clock nanoseconds; 0 = startBenchmark() not called yet.
    std::atomic<int64_t> start_ns_{0};
    std::atomic<int64_t> record_from_ns_{0};
};

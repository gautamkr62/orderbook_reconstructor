#pragma once

#include "utils/metrics.hpp"

#include <chrono>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <sstream>
#include <string>

// Per-interval time series (one CSV per symbol) for long benchmark runs.
// Runs on the metrics thread only: reads counters and copies histograms, never
// touches the engine path. Interval latency percentiles come from the
// difference between consecutive cumulative histogram copies.

inline long readProcessRssKb() {
    std::ifstream in("/proc/self/status");
    for (std::string line; std::getline(in, line);)
        if (line.rfind("VmRSS:", 0) == 0)
            return std::atol(line.c_str() + 6);
    return -1;
}

// Minor page faults of one thread (field 10 of /proc/self/task/<tid>/stat).
inline long readThreadMinorFaults(long tid) {
    if (tid <= 0) return -1;
    std::ifstream in("/proc/self/task/" + std::to_string(tid) + "/stat");
    std::string stat;
    std::getline(in, stat);
    const size_t close = stat.rfind(')');
    if (close == std::string::npos) return -1;
    std::istringstream rest(stat.substr(close + 2));
    std::string field;
    for (int i = 3; i <= 10 && rest >> field; ++i)
        if (i == 10) return std::atol(field.c_str());
    return -1;
}

inline long readCpuMhz(int cpu) {
    if (cpu < 0) return -1;
    std::ifstream in("/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/cpufreq/scaling_cur_freq");
    long khz = -1;
    in >> khz;
    return khz > 0 ? khz / 1000 : -1;
}

struct TimeseriesWriter {
    std::ofstream out;
    MetricsCollector::Histograms prev;
    uint64_t prev_deltas = 0;
    std::chrono::steady_clock::time_point prev_time;

    void open(const std::string& symbol) {
        out.open(symbol + "_timeseries.csv");
        out << "unix_ts,uptime_s,symbol,shard,live,deltas,deltas_per_s,"
               "e2e_n,e2e_p50_us,e2e_p99_us,e2e_p999_us,e2e_max_us,"
               "qwait_p50_us,qwait_p99_us,qwait_max_us,proc_p50_us,proc_p99_us,proc_p999_us,proc_max_us,"
               "settle_excluded,resyncs,rs_gap,rs_dropped,rs_stall,rs_closed,rs_validator,rs_bad_frame,"
               "boot_failures,val_passed,val_mismatch,val_aborted,val_skipped,"
               "dropped_frames,pool_fallback,queue_max,rss_kb,shard_minflt,shard_cpu_mhz\n";
        prev_time = std::chrono::steady_clock::now();
    }

    void row(const std::string& symbol, int shard, bool live, const MetricsCollector& m,
             long shard_tid, int shard_cpu, std::chrono::steady_clock::time_point start) {
        const auto now = std::chrono::steady_clock::now();
        const auto s = m.snapshot();
        const auto h = m.histograms();
        const auto e2e = LatencyHistogram::summarize(h.e2e, &prev.e2e);
        const auto qw = LatencyHistogram::summarize(h.queue_wait, &prev.queue_wait);
        const auto pr = LatencyHistogram::summarize(h.processing, &prev.processing);
        const double dt = std::chrono::duration<double>(now - prev_time).count();
        const double rate = dt > 0 ? static_cast<double>(s.delta_applied - prev_deltas) / dt : 0.0;
        out << std::fixed << std::setprecision(2)
            << std::chrono::duration_cast<std::chrono::seconds>(
                   std::chrono::system_clock::now().time_since_epoch()).count() << ','
            << std::chrono::duration<double>(now - start).count() << ','
            << symbol << ',' << shard << ',' << (live ? 1 : 0) << ','
            << s.delta_applied << ',' << rate << ','
            << e2e.samples << ',' << e2e.p50_us << ',' << e2e.p99_us << ',' << e2e.p999_us << ',' << e2e.max_us << ','
            << qw.p50_us << ',' << qw.p99_us << ',' << qw.max_us << ','
            << pr.p50_us << ',' << pr.p99_us << ',' << pr.p999_us << ',' << pr.max_us << ','
            << s.settle_excluded << ',' << s.resync_triggered;
        for (uint64_t n : s.resync_by_reason) out << ',' << n;
        out << ',' << s.bootstrap_failures << ',' << s.validation_success << ',' << s.validation_mismatch << ','
            << s.validation_aborted << ',' << s.validation_skipped << ','
            << s.dropped_frames << ',' << s.pool_fallback_allocs << ',' << s.queue_max_depth << ','
            << readProcessRssKb() << ',' << readThreadMinorFaults(shard_tid) << ',' << readCpuMhz(shard_cpu) << '\n';
        out.flush();
        prev = h;
        prev_deltas = s.delta_applied;
        prev_time = now;
    }
};

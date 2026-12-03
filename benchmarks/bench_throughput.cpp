// bench_throughput: how many messages per second one shard sustains.
//
// Replays the recorded BTCUSDT stream through real SymbolEngines on one Shard
// thread, K symbols at a time, pushed as fast as feeder threads can go (each
// feeder plays the IO thread for its symbols). No network: connection and
// REST are test doubles, so this measures the engine path only (queue
// hand-off, parse, sequence check, apply, history) — not TLS/WebSocket.
//
//   bench_throughput [data_dir] [reps]

#include "engine/apply_delta.hpp"
#include "engine/delta_parser.hpp"
#include "engine/shard.hpp"
#include "engine/snapshot_parser.hpp"
#include "engine/symbol_engine.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

namespace {

std::string readFile(const std::string& path)
{
    std::ifstream in(path, std::ios::binary);
    if (!in) throw std::runtime_error("cannot open " + path);
    std::stringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

struct Corpus {
    std::string snapshot_json;
    std::vector<std::string> frames;  // only frames that continue the snapshot
    uint64_t final_seq = 0;
    size_t bridge_frames = 0;         // frames needed to go live
};

Corpus loadBtc(const std::string& dir)
{
    Corpus c;
    c.snapshot_json = readFile(dir + "/btcusdt_snapshot.json");
    std::vector<std::pair<int64_t, uint64_t>> b, a;
    uint64_t S = 0;
    std::string err;
    if (!parseDepthSnapshot(c.snapshot_json, 2, 5, S, b, a, err)) throw std::runtime_error(err);
    std::ifstream in(dir + "/btcusdt_depth_100ms.jsonl");
    Delta d;
    std::string buf;
    for (std::string line; std::getline(in, line);) {
        if (line.empty()) continue;
        fillFrameBuffer(buf, line);
        parseDelta(buf, line.size(), 2, 5, d);
        if (d.u <= S) continue;
        c.frames.push_back(line);
        c.final_seq = d.u;
        S = d.u;
    }
    c.bridge_frames = 20;
    return c;
}

class InstantFeed final : public FeedConnection {
public:
    bool open(const std::string&) override { s_.store(FeedState::Open); return true; }
    void close(bool) override { if (s_.exchange(FeedState::Disconnected) != FeedState::Disconnected) ++closes_; }
    FeedState state() const override { return s_.load(); }
    uint64_t closeCount() const override { return closes_.load(); }
private:
    std::atomic<FeedState> s_{FeedState::Disconnected};
    std::atomic<uint64_t> closes_{0};
};

// Answers synchronously from submit(), i.e. on the shard thread itself: the
// engine's inbox then has exactly one producer (the shard) as required.
class InstantProvider final : public SnapshotProvider {
public:
    explicit InstantProvider(const Corpus& c) : c_(c) {}
    void submit(std::unique_ptr<BootstrapResult> r) override
    {
        if (r->kind == BootstrapKind::SymbolInfo) {
            r->info.tick_decimals = 2;
            r->info.qty_decimals = 5;
            r->ok = true;
        } else {
            r->ok = parseDepthSnapshot(c_.snapshot_json, 2, 5, r->last_update_id, r->bids, r->asks, r->error);
        }
        r->engine->deliverBootstrapResult(std::move(r));
    }
private:
    const Corpus& c_;
};

struct Sym {
    std::unique_ptr<OrderBook> book;
    std::unique_ptr<LiveQueue> queue;
    std::unique_ptr<DiffHistoryBuffer> history;
    std::unique_ptr<MetricsCollector> metrics;
    InstantFeed feed;
    std::unique_ptr<SymbolEngine> engine;
};

struct Result {
    double msgs_per_s = 0;
    double feeder_msgs_per_s = 0;
    LatencyHistogram::Summary e2e, proc;
};

Result runOnce(const Corpus& c, int k, InstantProvider& provider)
{
    EngineConfig cfg;
    cfg.frame_pool_buffers = 256;
    cfg.latency_settle = 0ms;
    cfg.stage_timing = true;   // processing column needs the pop timestamp
    cfg.feed_stall_timeout = 600s;

    std::vector<std::unique_ptr<Sym>> syms;
    for (int i = 0; i < k; ++i) {
        auto s = std::make_unique<Sym>();
        s->book = std::make_unique<OrderBook>(0, 0, 10'000'000, "TP");
        s->queue = std::make_unique<LiveQueue>();
        s->history = std::make_unique<DiffHistoryBuffer>(65'536, 1'000'000);
        s->metrics = std::make_unique<MetricsCollector>("BTC" + std::to_string(i));
        s->engine = std::make_unique<SymbolEngine>("BTCUSDT", *s->book, *s->queue, *s->history,
                                                   *s->metrics, s->feed, provider, cfg);
        syms.push_back(std::move(s));
    }

    ShardConfig scfg;
    scfg.cpu = -1;
    scfg.max_msgs_per_turn = 8;
    Shard shard(scfg);
    for (auto& s : syms) shard.add(s->engine.get());
    shard.start();

    auto waitAll = [&](auto pred) {
        const auto deadline = Clock::now() + 10s;
        while (Clock::now() < deadline) {
            bool all = true;
            for (auto& s : syms) all = all && pred(*s);
            if (all) return true;
            std::this_thread::yield();
        }
        return false;
    };
    using St = SymbolEngine::State;
    waitAll([](Sym& s) { auto st = s.engine->state(); return st == St::Draining || st == St::Live; });
    for (auto& s : syms)
        for (size_t i = 0; i < c.bridge_frames; ++i) s->engine->onFrame(c.frames[i]);
    if (!waitAll([](Sym& s) { return s.engine->isLive(); }))
        throw std::runtime_error("engines did not go live");
    for (auto& s : syms) s->metrics->startBenchmark(0s);

    // Blast: one feeder per symbol (single producer per queue), max 4 threads.
    const int feeders = std::min(k, 4);
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::vector<std::thread> threads;
    std::vector<double> feed_secs(feeders);
    for (int f = 0; f < feeders; ++f) {
        threads.emplace_back([&, f] {
            ready.fetch_add(1);
            while (!go.load()) {}
            const auto t0 = Clock::now();
            for (size_t i = c.bridge_frames; i < c.frames.size(); ++i)
                for (int s = f; s < k; s += feeders)
                    syms[static_cast<size_t>(s)]->engine->onFrame(c.frames[i]);
            feed_secs[static_cast<size_t>(f)] = std::chrono::duration<double>(Clock::now() - t0).count();
        });
    }
    while (ready.load() < feeders) {}
    const auto t0 = Clock::now();
    go.store(true);
    waitAll([&](Sym& s) { return s.engine->getLastAppliedSeq() == c.final_seq; });
    const double secs = std::chrono::duration<double>(Clock::now() - t0).count();
    for (auto& t : threads) t.join();
    shard.stop();
    shard.join();

    const double msgs = static_cast<double>((c.frames.size() - c.bridge_frames) * static_cast<size_t>(k));
    Result r;
    r.msgs_per_s = msgs / secs;
    r.feeder_msgs_per_s = msgs / *std::max_element(feed_secs.begin(), feed_secs.end());
    // Aggregate latency over all symbols of this run.
    LatencyHistogram::Copy e2e, proc;
    for (auto& s : syms) {
        auto h = s->metrics->histograms();
        if (e2e.counts.empty()) { e2e = h.e2e; proc = h.processing; continue; }
        for (size_t i = 0; i < e2e.counts.size(); ++i) { e2e.counts[i] += h.e2e.counts[i]; proc.counts[i] += h.processing.counts[i]; }
        e2e.max_ns = std::max(e2e.max_ns, h.e2e.max_ns);
        proc.max_ns = std::max(proc.max_ns, h.processing.max_ns);
    }
    r.e2e = LatencyHistogram::summarize(e2e);
    r.proc = LatencyHistogram::summarize(proc);
    for (auto& s : syms) s->engine->stop();
    return r;
}

} // namespace

int main(int argc, char** argv)
{
    const std::string dir = argc > 1 ? argv[1] : "benchmarks/data";
    const int reps = argc > 2 ? std::atoi(argv[2]) : 15;
    const Corpus c = loadBtc(dir);
    InstantProvider provider(c);
    prefaultEngineThreadLocals();

    std::printf("bench_throughput: BTCUSDT @depth@100ms, %zu frames/symbol (22 levels/msg avg), %d reps, one shard\n",
                c.frames.size() - c.bridge_frames, reps);
    std::printf("  symbols | shard msgs/s (median) | feeder msgs/s | processing p50/p99/p99.9/max us | E2E p50/p99/p99.9/max us (saturated: includes queue backlog)\n");
    for (int k : {1, 2, 4, 8}) {
        std::vector<Result> rs;
        for (int r = 0; r < reps; ++r) rs.push_back(runOnce(c, k, provider));
        std::sort(rs.begin(), rs.end(), [](const Result& a, const Result& b) { return a.msgs_per_s < b.msgs_per_s; });
        const Result& m = rs[rs.size() / 2];
        std::printf("  %7d | %21.0f | %13.0f | %6.2f / %6.2f / %6.2f / %7.2f | %7.1f / %7.1f / %7.1f / %7.1f\n", k, m.msgs_per_s,
                    m.feeder_msgs_per_s, m.proc.p50_us, m.proc.p99_us, m.proc.p999_us, m.proc.max_us,
                    m.e2e.p50_us, m.e2e.p99_us, m.e2e.p999_us, m.e2e.max_us);
    }
    return 0;
}

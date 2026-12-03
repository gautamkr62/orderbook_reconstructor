// Symbol sharding tests. Network-free: recorded Binance frames and REST
// snapshots from benchmarks/data drive the real SymbolEngine state machine
// through test doubles for the WebSocket (TestFeed) and REST (TestProvider).
//
// Thread roles match production: a "feeder" thread plays the IO thread
// (SymbolEngine::onFrame), the TestProvider thread plays the bootstrap
// worker, and a Shard thread owns the engines.

#include "engine/apply_delta.hpp"
#include "engine/delta_parser.hpp"
#include "engine/shard.hpp"
#include "engine/snapshot_parser.hpp"
#include "engine/symbol_engine.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <fstream>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

namespace {

std::string readFile(const std::string& path)
{
    std::ifstream in(path, std::ios::binary);
    if (!in) throw std::runtime_error("cannot open " + path);
    std::stringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

// ---------------------------------------------------------------------------
// Recorded data for one symbol + the expected final book.
// ---------------------------------------------------------------------------
struct Corpus {
    std::string symbol;
    int tick_decimals = 0;
    int qty_decimals = 0;
    size_t window_size = 0;
    std::string snapshot_json;
    std::vector<std::string> frames;        // raw WebSocket messages, in order
    std::vector<uint64_t> frame_u;          // u of each frame
    uint64_t snapshot_seq = 0;
    uint64_t final_seq = 0;                 // u of the last frame that continues the snapshot
    OrderBook::ActiveSnapshot expected;     // book after snapshot + every bridged frame

    static Corpus load(const std::string& symbol, const std::string& file_prefix,
                       int td, int qd, size_t window)
    {
        Corpus c;
        c.symbol = symbol;
        c.tick_decimals = td;
        c.qty_decimals = qd;
        c.window_size = window;
        const std::string dir = TEST_DATA_DIR;
        c.snapshot_json = readFile(dir + "/" + file_prefix + "_snapshot.json");
        {
            std::ifstream in(dir + "/" + file_prefix + "_depth_100ms.jsonl");
            for (std::string line; std::getline(in, line);)
                if (!line.empty()) c.frames.push_back(line);
        }

        std::vector<std::pair<int64_t, uint64_t>> bids, asks;
        std::string err;
        if (!parseDepthSnapshot(c.snapshot_json, td, qd, c.snapshot_seq, bids, asks, err))
            throw std::runtime_error("snapshot: " + err);

        // Reference book: same algorithm, applied directly, single-threaded.
        OrderBook ref(bids.front().first, asks.front().first, window, "REF");
        ref.applySnapshot(bids, asks);
        uint64_t seq = c.snapshot_seq;
        bool bridged = false;
        Delta d;
        std::string buf;
        for (const auto& f : c.frames) {
            fillFrameBuffer(buf, f);
            parseDelta(buf, f.size(), td, qd, d);
            c.frame_u.push_back(d.u);
            if (d.u <= seq) continue;
            if (!bridged) {
                if (d.U > seq + 1) throw std::runtime_error("recorded data does not bridge");
                bridged = true;
            } else if (d.U != seq + 1) {
                throw std::runtime_error("recorded data has a gap");
            }
            applyDelta(d, ref);
            seq = d.u;
        }
        c.final_seq = seq;
        c.expected = ref.snapshotActiveLevels();
        return c;
    }
};

const Corpus& btc()
{
    static const Corpus c = Corpus::load("BTCUSDT", "btcusdt", 2, 5, 20'000'000);
    return c;
}
const Corpus& doge()
{
    static const Corpus c = Corpus::load("DOGEUSDT", "dogeusdt", 5, 0, 1'000'000);
    return c;
}

// ---------------------------------------------------------------------------
// Test doubles
// ---------------------------------------------------------------------------

// Connection that opens instantly. drop() simulates the exchange closing it.
class TestFeed final : public FeedConnection {
public:
    bool open(const std::string&) override
    {
        opens.fetch_add(1);
        state_.store(FeedState::Open, std::memory_order_release);
        return true;
    }
    void close(bool) override
    {
        if (state_.exchange(FeedState::Disconnected, std::memory_order_acq_rel) != FeedState::Disconnected)
            closes_.fetch_add(1, std::memory_order_acq_rel);
    }
    FeedState state() const override { return state_.load(std::memory_order_acquire); }
    uint64_t closeCount() const override { return closes_.load(std::memory_order_acquire); }
    void drop() { close(true); }

    std::atomic<int> opens{0};

private:
    std::atomic<FeedState> state_{FeedState::Disconnected};
    std::atomic<uint64_t> closes_{0};
};

// Serves exchangeInfo / snapshots from memory on its own thread, after a
// per-symbol delay (to model a slow REST call). Requests are served in
// ready-time order, so one symbol's delay never holds up another's.
class TestProvider final : public SnapshotProvider {
public:
    struct Source {
        const Corpus* corpus = nullptr;
        std::atomic<int> delay_ms{0};
        std::atomic<int> fail_next{0};  // fail this many DepthSnapshot requests
    };

    explicit TestProvider(std::vector<const Corpus*> corpora)
    {
        for (const Corpus* c : corpora)
            sources_[c->symbol].corpus = c;
        thread_ = std::thread([this] { run(); });
    }
    ~TestProvider() override { shutdown(); }

    Source& source(const std::string& symbol) { return sources_.at(symbol); }

    void submit(std::unique_ptr<BootstrapResult> req) override
    {
        Source& src = sources_.at(req->info.symbol);
        const auto ready = Clock::now() + std::chrono::milliseconds(
            req->kind == BootstrapKind::DepthSnapshot ? src.delay_ms.load() : 0);
        {
            std::lock_guard<std::mutex> lock(mutex_);
            pending_.push_back({ready, std::move(req)});
        }
        cv_.notify_one();
    }

    void shutdown()
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stopping_ = true;
        }
        cv_.notify_all();
        if (thread_.joinable()) thread_.join();
    }

    std::atomic<int> snapshots_served{0};

private:
    struct Item { Clock::time_point ready; std::unique_ptr<BootstrapResult> req; };

    void run()
    {
        std::unique_lock<std::mutex> lock(mutex_);
        while (!stopping_) {
            if (pending_.empty()) { cv_.wait(lock); continue; }
            auto it = std::min_element(pending_.begin(), pending_.end(),
                                       [](const Item& a, const Item& b) { return a.ready < b.ready; });
            if (Clock::now() < it->ready) { cv_.wait_until(lock, it->ready); continue; }
            std::unique_ptr<BootstrapResult> req = std::move(it->req);
            pending_.erase(it);
            lock.unlock();
            serve(*req);
            req->engine->deliverBootstrapResult(std::move(req));  // single producer: this thread
            lock.lock();
        }
    }

    void serve(BootstrapResult& r)
    {
        Source& src = sources_.at(r.info.symbol);
        if (r.kind == BootstrapKind::DepthSnapshot && src.fail_next.load() > 0) {
            src.fail_next.fetch_sub(1);
            r.error = "injected failure";
            return;
        }
        if (r.kind == BootstrapKind::SymbolInfo) {
            r.info.tick_decimals = src.corpus->tick_decimals;
            r.info.qty_decimals = src.corpus->qty_decimals;
            r.ok = true;
        } else {
            r.ok = parseDepthSnapshot(src.corpus->snapshot_json, r.info.tick_decimals, r.info.qty_decimals,
                                      r.last_update_id, r.bids, r.asks, r.error);
            snapshots_served.fetch_add(1);
        }
    }

    std::map<std::string, Source> sources_;  // fixed after construction
    std::mutex mutex_;
    std::condition_variable cv_;
    std::vector<Item> pending_;
    bool stopping_ = false;
    std::thread thread_;
};

// Everything one symbol needs, as main.cpp builds it.
struct Rig {
    const Corpus& corpus;
    std::unique_ptr<OrderBook> book;
    std::unique_ptr<LiveQueue> queue;
    std::unique_ptr<DiffHistoryBuffer> history;
    std::unique_ptr<MetricsCollector> metrics;
    TestFeed feed;
    std::unique_ptr<SymbolEngine> engine;

    Rig(const Corpus& c, SnapshotProvider& provider, EngineConfig cfg = fastConfig())
        : corpus(c),
          book(std::make_unique<OrderBook>(0, 0, c.window_size, "LIVE")),
          queue(std::make_unique<LiveQueue>()),
          history(std::make_unique<DiffHistoryBuffer>(65'536, 1'000'000)),
          metrics(std::make_unique<MetricsCollector>(c.symbol))
    {
        engine = std::make_unique<SymbolEngine>(c.symbol, *book, *queue, *history, *metrics,
                                                feed, provider, cfg);
    }

    static EngineConfig fastConfig()
    {
        EngineConfig cfg;
        cfg.frame_pool_buffers = 32;
        cfg.retry_backoff = 50ms;
        cfg.drain_timeout = 3s;
        cfg.feed_stall_timeout = 60s;  // tests feed in bursts
        cfg.latency_settle = 0ms;      // record latency from the first live frame
        return cfg;
    }

    // Plays the IO thread for frames [from, to).
    void feed_frames(size_t from, size_t to, std::chrono::microseconds pace = 0us)
    {
        for (size_t i = from; i < to && i < corpus.frames.size(); ++i) {
            engine->onFrame(corpus.frames[i]);
            if (pace.count() > 0) std::this_thread::sleep_for(pace);
        }
    }
    void feed_all(std::chrono::microseconds pace = 0us) { feed_frames(0, corpus.frames.size(), pace); }

    // A consistent copy through the real freeze handshake (served by the shard).
    OrderBook::ActiveSnapshot frozen()
    {
        SymbolEngine::FrozenBook fb;
        if (!engine->requestFreeze(fb, 2s)) throw std::runtime_error(corpus.symbol + ": freeze failed");
        return fb.levels;
    }
};

// Declared after the Rigs: stops the provider thread before they are
// destroyed, so it never delivers to a dead engine (even on ASSERT exit).
struct StopProviderFirst {
    TestProvider& p;
    ~StopProviderFirst() { p.shutdown(); }
};

bool waitFor(const std::function<bool()>& pred, std::chrono::milliseconds timeout)
{
    const auto deadline = Clock::now() + timeout;
    while (Clock::now() < deadline) {
        if (pred()) return true;
        std::this_thread::sleep_for(1ms);
    }
    return pred();
}

bool readyForFrames(const SymbolEngine& e)
{
    const auto s = e.state();
    return s == SymbolEngine::State::AwaitSnapshot || s == SymbolEngine::State::Draining ||
           s == SymbolEngine::State::Live;
}

void expectSameBook(const OrderBook::ActiveSnapshot& got, const OrderBook::ActiveSnapshot& want,
                    const std::string& who)
{
    ASSERT_EQ(got.bids.size(), want.bids.size()) << who << " bid count";
    ASSERT_EQ(got.asks.size(), want.asks.size()) << who << " ask count";
    EXPECT_TRUE(got.bids == want.bids) << who << " bids differ";
    EXPECT_TRUE(got.asks == want.asks) << who << " asks differ";
}

ShardConfig shardConfig(int id)
{
    ShardConfig cfg;
    cfg.id = id;
    cfg.cpu = -1;              // no pinning in tests
    cfg.tick_every_passes = 256;
    return cfg;
}

} // namespace

// ---------------------------------------------------------------------------
// 1. One symbol on one shard reproduces the reference book exactly.
// ---------------------------------------------------------------------------
TEST(Shard, SingleSymbolMatchesReference)
{
    TestProvider provider({&btc()});
    provider.source("BTCUSDT").delay_ms = 50;  // frames buffer while the snapshot "downloads"
    Rig r(btc(), provider);
    StopProviderFirst stop_provider_first{provider};

    Shard shard(shardConfig(0));
    shard.add(r.engine.get());
    shard.start();

    ASSERT_TRUE(waitFor([&] { return readyForFrames(*r.engine); }, 5s));
    r.feed_all();
    ASSERT_TRUE(waitFor([&] { return r.engine->isLive() && r.engine->getLastAppliedSeq() == btc().final_seq; }, 10s))
        << "state=" << int(r.engine->state()) << " seq=" << r.engine->getLastAppliedSeq();

    expectSameBook(r.frozen(), btc().expected, "BTCUSDT");
    EXPECT_EQ(r.engine->resyncCount(), 0u);

    shard.stop();
    shard.join();
}

// ---------------------------------------------------------------------------
// 2. Two symbols with different decimals share a shard (shared thread-local
//    parser and scratch Delta) without corrupting each other.
// ---------------------------------------------------------------------------
TEST(Shard, TwoSymbolsShareShardWithoutInterference)
{
    TestProvider provider({&btc(), &doge()});
    Rig b(btc(), provider), d(doge(), provider);
    StopProviderFirst stop_provider_first{provider};

    Shard shard(shardConfig(0));
    shard.add(b.engine.get());
    shard.add(d.engine.get());
    shard.start();

    ASSERT_TRUE(waitFor([&] { return readyForFrames(*b.engine) && readyForFrames(*d.engine); }, 5s));

    // One feeder interleaves both symbols, like the shared IO thread.
    const size_t n = std::max(btc().frames.size(), doge().frames.size());
    for (size_t i = 0; i < n; ++i) {
        b.feed_frames(i, i + 1);
        d.feed_frames(i, i + 1);
    }

    ASSERT_TRUE(waitFor([&] {
        return b.engine->getLastAppliedSeq() == btc().final_seq && d.engine->getLastAppliedSeq() == doge().final_seq &&
               b.engine->isLive() && d.engine->isLive();
    }, 10s));

    expectSameBook(b.frozen(), btc().expected, "BTCUSDT");
    expectSameBook(d.frozen(), doge().expected, "DOGEUSDT");
    EXPECT_EQ(b.engine->resyncCount(), 0u);
    EXPECT_EQ(d.engine->resyncCount(), 0u);

    shard.stop();
    shard.join();
}

// ---------------------------------------------------------------------------
// 3. A slow snapshot for one symbol does not stall the other symbol on the
//    same shard: BTC applies every frame, with low latency, while DOGE is
//    still waiting for its snapshot.
// ---------------------------------------------------------------------------
TEST(Shard, SlowSnapshotDoesNotStallNeighbour)
{
    TestProvider provider({&btc(), &doge()});
    provider.source("DOGEUSDT").delay_ms = 3000;
    Rig b(btc(), provider), d(doge(), provider);
    StopProviderFirst stop_provider_first{provider};
    b.metrics->startBenchmark(0s);  // record E2E from the first frame

    Shard shard(shardConfig(0));
    shard.add(b.engine.get());
    shard.add(d.engine.get());
    shard.start();

    ASSERT_TRUE(waitFor([&] { return readyForFrames(*b.engine) && readyForFrames(*d.engine); }, 5s));
    d.feed_all();  // DOGE frames pile up behind its slow snapshot

    // BTC: wait until live, then stream the rest paced like a real feed.
    b.feed_frames(0, 50);
    ASSERT_TRUE(waitFor([&] { return b.engine->isLive(); }, 5s));
    b.feed_frames(50, btc().frames.size(), 200us);

    ASSERT_TRUE(waitFor([&] { return b.engine->getLastAppliedSeq() == btc().final_seq; }, 5s));
    EXPECT_EQ(d.engine->state(), SymbolEngine::State::AwaitSnapshot)
        << "DOGE should still be waiting: BTC finished during DOGE's slow snapshot";

    const auto lat = b.metrics->snapshot().e2e;
    EXPECT_GT(lat.samples, 100u);
    EXPECT_LT(lat.p99_us, 5000.0) << "BTC p99 receive-to-book while DOGE bootstraps";

    // DOGE then completes on its own and is correct.
    ASSERT_TRUE(waitFor([&] { return d.engine->isLive() && d.engine->getLastAppliedSeq() == doge().final_seq; }, 10s));
    expectSameBook(d.frozen(), doge().expected, "DOGEUSDT");
    expectSameBook(b.frozen(), btc().expected, "BTCUSDT");

    shard.stop();
    shard.join();
}

// ---------------------------------------------------------------------------
// 4. A forced resync rebuilds one symbol (new connection, new snapshot,
//    drain) while its neighbour stays live and untouched.
// ---------------------------------------------------------------------------
TEST(Shard, ForcedResyncRecoversWithoutTouchingNeighbour)
{
    TestProvider provider({&btc(), &doge()});
    Rig b(btc(), provider), d(doge(), provider);
    StopProviderFirst stop_provider_first{provider};

    Shard shard(shardConfig(0));
    shard.add(b.engine.get());
    shard.add(d.engine.get());
    shard.start();

    ASSERT_TRUE(waitFor([&] { return readyForFrames(*b.engine) && readyForFrames(*d.engine); }, 5s));
    b.feed_all();
    d.feed_all();
    ASSERT_TRUE(waitFor([&] { return b.engine->isLive() && d.engine->isLive() &&
                                     d.engine->getLastAppliedSeq() == doge().final_seq; }, 10s));
    const int doge_opens = d.feed.opens.load();

    provider.source("DOGEUSDT").delay_ms = 300;
    d.engine->triggerResync();
    ASSERT_TRUE(waitFor([&] { return !d.engine->isLive(); }, 2s));
    EXPECT_TRUE(d.engine->isSyncing());
    EXPECT_TRUE(b.engine->isLive()) << "neighbour must stay live";

    // New session: replay DOGE's stream; the drain bridges it to the snapshot.
    ASSERT_TRUE(waitFor([&] { return readyForFrames(*d.engine) && d.feed.opens.load() > doge_opens; }, 5s));
    d.feed_all();
    ASSERT_TRUE(waitFor([&] { return d.engine->isLive() && d.engine->getLastAppliedSeq() == doge().final_seq; }, 10s));

    EXPECT_EQ(d.engine->resyncCount(), 1u);
    EXPECT_EQ(b.engine->resyncCount(), 0u);
    expectSameBook(d.frozen(), doge().expected, "DOGEUSDT after resync");
    expectSameBook(b.frozen(), btc().expected, "BTCUSDT");

    shard.stop();
    shard.join();
}

// ---------------------------------------------------------------------------
// 5. A sequence gap is detected and repaired by a resync.
// ---------------------------------------------------------------------------
TEST(Shard, SequenceGapTriggersResyncAndRecovers)
{
    TestProvider provider({&btc()});
    Rig r(btc(), provider);
    StopProviderFirst stop_provider_first{provider};

    Shard shard(shardConfig(0));
    shard.add(r.engine.get());
    shard.start();

    ASSERT_TRUE(waitFor([&] { return readyForFrames(*r.engine); }, 5s));
    const size_t k = btc().frames.size() / 2;
    r.feed_frames(0, k);
    ASSERT_TRUE(waitFor([&] { return r.engine->isLive() && r.engine->getLastAppliedSeq() == btc().frame_u[k - 1]; }, 10s));

    r.feed_frames(k + 1, k + 2);  // skip frame k: a gap
    ASSERT_TRUE(waitFor([&] { return r.engine->resyncCount() == 1; }, 2s));

    ASSERT_TRUE(waitFor([&] { return readyForFrames(*r.engine) && !r.engine->isLive(); }, 5s));
    r.feed_all();
    ASSERT_TRUE(waitFor([&] { return r.engine->isLive() && r.engine->getLastAppliedSeq() == btc().final_seq; }, 10s));
    expectSameBook(r.frozen(), btc().expected, "BTCUSDT after gap");

    shard.stop();
    shard.join();
}

// ---------------------------------------------------------------------------
// 6. A full queue drops frames, counts them and forces a resync; the book is
//    never continued after a loss. Driven manually (the test thread owns the
//    engine), so the queue can be filled while nothing consumes it.
// ---------------------------------------------------------------------------
TEST(Shard, QueueOverflowForcesResync)
{
    TestProvider provider({&btc()});
    Rig r(btc(), provider);
    StopProviderFirst stop_provider_first{provider};

    auto pump = [&](std::chrono::milliseconds dur) {
        const auto end = Clock::now() + dur;
        while (Clock::now() < end) {
            r.engine->poll(8);
            r.engine->onTick(Clock::now());
        }
    };
    auto pumpUntil = [&](const std::function<bool()>& pred, std::chrono::milliseconds timeout) {
        const auto end = Clock::now() + timeout;
        while (Clock::now() < end && !pred()) {
            r.engine->poll(8);
            r.engine->onTick(Clock::now());
        }
        return pred();
    };

    ASSERT_TRUE(pumpUntil([&] { return readyForFrames(*r.engine); }, 5s));
    r.feed_all();
    ASSERT_TRUE(pumpUntil([&] { return r.engine->isLive(); }, 5s));

    // Nobody polls now: overfill the 8192-slot queue.
    const size_t pushes = LiveQueue::capacity() + 100;
    for (size_t i = 0; i < pushes; ++i)
        r.engine->onFrame(btc().frames[i % btc().frames.size()]);
    EXPECT_GT(r.queue->droppedCount(), 0u);

    pump(50ms);
    EXPECT_EQ(r.engine->resyncCount(), 1u);
    EXPECT_FALSE(r.engine->isLive());
    EXPECT_EQ(r.queue->droppedCount(), 0u) << "drop count is cleared when the resync starts";
}

// ---------------------------------------------------------------------------
// 7. While an engine is bootstrapping, freeze requests are declined at once
//    instead of making the Validator wait for its timeout.
// ---------------------------------------------------------------------------
TEST(Shard, FreezeDeclinedQuicklyWhenNotLive)
{
    TestProvider provider({&btc()});
    provider.source("BTCUSDT").delay_ms = 5000;
    Rig r(btc(), provider);
    StopProviderFirst stop_provider_first{provider};

    Shard shard(shardConfig(0));
    shard.add(r.engine.get());
    shard.start();
    ASSERT_TRUE(waitFor([&] { return r.engine->state() == SymbolEngine::State::AwaitSnapshot; }, 5s));

    SymbolEngine::FrozenBook fb;
    const auto t0 = Clock::now();
    EXPECT_FALSE(r.engine->requestFreeze(fb, 2s));
    EXPECT_LT(Clock::now() - t0, 500ms);

    shard.stop();
    shard.join();
}

// ---------------------------------------------------------------------------
// 8. A failed snapshot is retried without leaving the symbol half-built.
// ---------------------------------------------------------------------------
TEST(Shard, FailedSnapshotIsRetried)
{
    TestProvider provider({&btc()});
    provider.source("BTCUSDT").fail_next = 2;
    Rig r(btc(), provider);
    StopProviderFirst stop_provider_first{provider};

    Shard shard(shardConfig(0));
    shard.add(r.engine.get());
    shard.start();

    // Two injected failures, then a good snapshot.
    ASSERT_TRUE(waitFor([&] { return provider.source("BTCUSDT").fail_next.load() == 0 &&
                                     readyForFrames(*r.engine); }, 5s));
    EXPECT_GE(r.feed.opens.load(), 3) << "each failed snapshot reconnects";
    r.feed_all();
    ASSERT_TRUE(waitFor([&] { return r.engine->isLive() && r.engine->getLastAppliedSeq() == btc().final_seq; }, 10s));
    expectSameBook(r.frozen(), btc().expected, "BTCUSDT after failed snapshots");

    shard.stop();
    shard.join();
}

// ---------------------------------------------------------------------------
// 9. Shutdown is prompt: shards never block.
// ---------------------------------------------------------------------------
TEST(Shard, ShutdownIsPrompt)
{
    TestProvider provider({&btc(), &doge()});
    provider.source("DOGEUSDT").delay_ms = 10'000;  // one symbol stuck mid-bootstrap
    Rig b(btc(), provider), d(doge(), provider);
    StopProviderFirst stop_provider_first{provider};

    Shard shard(shardConfig(0));
    shard.add(b.engine.get());
    shard.add(d.engine.get());
    shard.start();
    ASSERT_TRUE(waitFor([&] { return readyForFrames(*b.engine); }, 5s));
    b.feed_all();
    ASSERT_TRUE(waitFor([&] { return b.engine->isLive(); }, 10s));

    const auto t0 = Clock::now();
    shard.stop();
    shard.join();
    b.engine->stop();
    d.engine->stop();
    EXPECT_LT(Clock::now() - t0, 200ms);
}

// ---------------------------------------------------------------------------
// 10. No message stalls the shard: every frame, timed individually (onFrame
//     -> book updated), stays far below a window rebuild (~10 ms). Guards
//     the snapshot window placement: the recorded BTC stream contains a bid
//     ~20% below the best price that used to force a full 20M-slot recenter.
// ---------------------------------------------------------------------------
TEST(Shard, NoPerMessageStall)
{
    TestProvider provider({&btc()});
    Rig b(btc(), provider);
    StopProviderFirst stop_provider_first{provider};
    Shard shard(shardConfig(0));
    shard.add(b.engine.get());
    shard.start();
    ASSERT_TRUE(waitFor([&] { return readyForFrames(*b.engine); }, 5s));
    b.feed_frames(0, 50);
    ASSERT_TRUE(waitFor([&] { return b.engine->isLive(); }, 5s));

    double worst_us = 0;
    size_t worst_frame = 0;
    for (size_t i = 50; i < btc().frames.size(); ++i) {
        const auto t0 = Clock::now();
        b.engine->onFrame(btc().frames[i]);
        while (b.engine->getLastAppliedSeq() < btc().frame_u[i])
            std::this_thread::yield();
        const double us = std::chrono::duration<double, std::micro>(Clock::now() - t0).count();
        if (us > worst_us) { worst_us = us; worst_frame = i; }
    }
    EXPECT_LT(worst_us, 3000.0) << "worst frame " << worst_frame;
    expectSameBook(b.frozen(), btc().expected, "BTCUSDT");

    shard.stop();
    shard.join();
}

#pragma once

#include "engine/bootstrap.hpp"
#include "engine/diff_history_buffer.hpp"
#include "engine/spscringqueue.hpp"
#include "orderbook/orderbook.hpp"
#include "utils/metrics.hpp"
#include "utils/symbol_info.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>

// One raw WebSocket frame handed from the IO thread to the engine.
//
// `buf` holds the frame in [0, len) followed by at least SIMDJSON_PADDING zero
// bytes, so the engine parses it in place (no copy). Buffers are recycled:
// the engine returns each one through FreeBufferQueue once parsed, and the IO
// thread reuses it for a later frame, so neither side allocates per message.
struct QueuedDelta
{
    std::string buf;
    size_t len = 0;
    std::chrono::steady_clock::time_point rx_time;  // stamped when the IO callback receives the decoded frame (after kernel, TLS, WebSocket)
};

using LiveQueue = SpscRingQueue<QueuedDelta, 8192>;

// Engine -> IO thread: empty frame buffers ready for reuse (capacity retained).
using FreeBufferQueue = SpscRingQueue<std::string, 8192>;

struct EngineConfig
{
    size_t frame_pool_buffers = 256;  // pre-allocated 32 KB frame buffers
    int snapshot_depth = 5000;        // REST /depth limit used for bootstrap

    std::chrono::milliseconds feed_stall_timeout{15'000};  // live, no frame for this long -> resync
    std::chrono::milliseconds close_timeout{5'000};        // graceful close, then force
    std::chrono::milliseconds force_close_timeout{2'000};
    std::chrono::milliseconds connect_timeout{5'000};
    std::chrono::milliseconds rest_timeout{70'000};        // exchangeInfo / snapshot (REST client caps at ~65 s)
    std::chrono::milliseconds drain_timeout{5'000};        // wait for the bridging delta
    std::chrono::milliseconds retry_backoff{2'000};
    // After every (re)connect, latency samples are not recorded for this long
    // (counted as settle-excluded): the first frames include network backlog.
    std::chrono::milliseconds latency_settle{5'000};
    // Read the clock when the shard pops a frame, to split E2E into queue
    // wait and processing. Off by default: one extra clock read per message.
    bool stage_timing = false;
};

// ---------------------------------------------------------------------------
// SymbolEngine
//
// Everything needed to keep one symbol's order book correct: the live book,
// sequence state, history, frame queue + buffer pool, and the bootstrap /
// resync state machine. It owns no thread. Threads touch it as follows:
//
//   IO thread      onFrame()                      LiveQueue producer, FreeBufferQueue consumer
//   owning shard   poll(), onTick()               LiveQueue consumer, FreeBufferQueue producer,
//                                                 the ONLY writer of the book, history and sequence
//   provider       deliverBootstrapResult()       result-inbox producer
//   any thread     triggerResync(), requestFreeze(), isLive(), stop(), getters
//
// poll() and onTick() never block, sleep or allocate in steady state.
// Network work (exchangeInfo, REST snapshot, JSON parsing) runs on the
// SnapshotProvider's thread; connection control is nonblocking through
// FeedConnection. A symbol is owned by exactly one shard for its lifetime.
// ---------------------------------------------------------------------------
class SymbolEngine
{
public:
    enum class State : uint8_t {
        Init,           // nothing requested yet
        FetchInfo,      // exchangeInfo request outstanding
        InfoBackoff,    // exchangeInfo failed; retry after backoff
        Closing,        // closing the previous connection
        Connecting,     // waiting for the new connection to open
        AwaitSnapshot,  // REST snapshot request outstanding; frames buffer in the queue
        Draining,       // snapshot applied; replaying buffered frames until bridged and empty
        Live,           // steady state
        Backoff,        // bootstrap failed; retry after backoff
    };

    SymbolEngine(std::string symbol,
                 OrderBook& book,
                 LiveQueue& queue,
                 DiffHistoryBuffer& history,
                 MetricsCollector& metrics,
                 FeedConnection& feed,
                 SnapshotProvider& provider,
                 EngineConfig config = {});

    SymbolEngine(const SymbolEngine&) = delete;
    SymbolEngine& operator=(const SymbolEngine&) = delete;

    // ---- IO thread ----------------------------------------------------------
    // Queue one decoded frame. Never blocks; on a full queue the frame is
    // dropped and counted, which forces a resync.
    void onFrame(std::string_view frame);

    // ---- Owning shard thread ------------------------------------------------
    // Do up to max_msgs units of work. Returns how much work was done
    // (0 = nothing to do). Never blocks.
    size_t poll(size_t max_msgs);

    // Time-based checks: feed stall, connection drops, bootstrap timeouts and
    // backoff. The shard calls this every few thousand passes.
    void onTick(std::chrono::steady_clock::time_point now);

    // ---- SnapshotProvider thread --------------------------------------------
    void deliverBootstrapResult(std::unique_ptr<BootstrapResult> result);

    // ---- Any thread ----------------------------------------------------------
    void stop();
    void triggerResync();

    bool waitUntilInitialized(std::chrono::milliseconds timeout = std::chrono::milliseconds::max());
    bool isLive() const { return state_.load(std::memory_order_acquire) == State::Live; }
    bool isSyncing() const { return syncing_.load(std::memory_order_acquire); }
    State state() const { return state_.load(std::memory_order_acquire); }
    uint64_t getLastAppliedSeq() const { return lastAppliedSeq_.load(std::memory_order_acquire); }
    uint64_t resyncCount() const { return resync_count_.load(std::memory_order_relaxed); }
    const std::string& symbol() const { return symbol_; }

    // Decimals are written once by the owning shard before the engine first
    // goes live; read them only after isLive() / waitUntilInitialized().
    const SymbolInfo& symbolInfo() const { return symbol_info_; }

    // --- Freeze (Validator -> engine) ---
    // The owning shard is the only thread that touches the live book. To get
    // a consistent copy, the Validator posts a request and the shard fills it
    // between two messages. Returns false on timeout, shutdown, or when the
    // engine is not live (declined immediately).
    struct FrozenBook
    {
        OrderBook::ActiveSnapshot levels;  // reused across requests: keep the FrozenBook alive
        uint64_t seq = 0;                  // lastAppliedSeq the copy reflects
        int64_t copy_ns = 0;               // time the shard spent copying
        bool available = false;            // false: engine was not live

        // Price range the live book can know completely. The bootstrap REST
        // snapshot lists only the top snapshot_depth levels per side, so a
        // level deeper than that which never changes afterwards is never
        // sent to us. Bids are complete at/above known_bid_floor, asks
        // at/below known_ask_ceiling.
        int64_t known_bid_floor = 0;
        int64_t known_ask_ceiling = INT64_MAX;
    };
    bool requestFreeze(FrozenBook& out, std::chrono::milliseconds timeout);

private:
    using Clock = std::chrono::steady_clock;

    size_t pollLive(size_t max_msgs);
    size_t pollDrain(size_t max_msgs);
    size_t pollInbox();

    void processLiveDelta(const QueuedDelta& msg, Clock::time_point pop_time);
    void requestResync(ResyncReason reason);
    void requestJob(BootstrapKind kind);
    void handleResult(std::unique_ptr<BootstrapResult> result);
    void beginBootstrap(bool is_resync, ResyncReason reason);
    void startConnect();
    void applySnapshotAndDrain(const BootstrapResult& result);
    void goLive();
    void fail(const std::string& reason);
    void setState(State s) { state_.store(s, std::memory_order_release); }
    void setInitialized(bool value);

    void serviceFreezeRequest();
    void declineFreezeRequest();
    void recycleBuffer(QueuedDelta& msg);
    void flushQueue();
    std::string webSocketTarget() const;

    // ---- Wiring ----
    const std::string symbol_;
    OrderBook& book_;
    LiveQueue& queue_;
    DiffHistoryBuffer& history_;
    MetricsCollector& metrics_;
    FeedConnection& feed_;
    SnapshotProvider& provider_;
    const EngineConfig cfg_;

    // ---- Shared with other threads ----
    std::atomic<State> state_{State::Init};
    std::atomic<bool> running_{true};
    std::atomic<bool> syncing_{true};             // true from start until live; again during every resync
    std::atomic<bool> resync_requested_{false};   // validator / engine
    std::atomic<ResyncReason> resync_reason_{ResyncReason::Validator};  // why, for metrics
    std::atomic<uint64_t> lastAppliedSeq_{0};
    std::atomic<uint64_t> resync_count_{0};
    std::atomic<int64_t> last_rx_ns_{0};          // steady_clock ns of the last frame (IO thread)

    std::mutex init_mutex_;
    std::condition_variable init_cv_;
    bool initialized_ = false;                    // guarded by init_mutex_

    std::atomic<bool> freeze_pending_{false};     // polled by the shard
    std::mutex freeze_mutex_;
    std::condition_variable freeze_cv_;
    FrozenBook* freeze_target_ = nullptr;         // guarded by freeze_mutex_
    bool freeze_done_ = false;                    // guarded by freeze_mutex_

    // ---- IO thread only ----
    FreeBufferQueue free_buffers_;                // shard produces, IO thread consumes
    std::string io_spare_buf_;                    // buffer kept back when the queue rejected a frame
    bool io_has_spare_ = false;

    // ---- Provider -> shard ----
    SpscRingQueue<std::unique_ptr<BootstrapResult>, 8> inbox_;

    // ---- Owning shard only ----
    SymbolInfo symbol_info_;
    bool job_outstanding_ = false;
    uint64_t job_epoch_ = 0;
    uint64_t bootstrap_epoch_ = 0;
    std::unique_ptr<BootstrapResult> spare_result_;  // reused request: keeps its vectors' capacity
    Clock::time_point last_tick_;                 // last onTick() time
    Clock::time_point live_since_;                // when the engine last went live (settle window)
    Clock::time_point deadline_;
    bool forced_close_ = false;
    uint64_t close_count_at_connect_ = 0;         // feed_.closeCount() when the current session started
    uint64_t drain_snapshot_seq_ = 0;             // S of the snapshot being bridged
    uint64_t drain_seq_ = 0;
    bool drain_bridged_ = false;
    int64_t known_bid_floor_ = 0;
    int64_t known_ask_ceiling_ = INT64_MAX;
};

// Warm the calling thread's parser and scratch Delta so the first live message
// does not pay for allocations. Call once per shard thread.
void prefaultEngineThreadLocals();

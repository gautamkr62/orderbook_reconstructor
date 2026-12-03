#include "engine/symbol_engine.hpp"

#include "engine/apply_delta.hpp"
#include "engine/delta.hpp"
#include "engine/delta_parser.hpp"

#include <algorithm>
#include <exception>
#include <iostream>

namespace {

// One scratch Delta per thread, shared by every symbol the thread serves.
// Symbols on a shard are processed one message at a time, and parseDelta()
// overwrites U/u and clears both sides first, so nothing leaks between them.
Delta& scratchDelta()
{
    thread_local Delta delta = [] {
        Delta d;
        d.bids.reserve(2048);
        d.asks.reserve(2048);
        return d;
    }();
    return delta;
}

int64_t toNs(std::chrono::steady_clock::time_point t)
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(t.time_since_epoch()).count();
}

} // namespace

void prefaultEngineThreadLocals()
{
    scratchDelta();
    prefaultDeltaParser(2, 5);
}

// ---------------------------------------------------------------------
// Construction (main thread, before the IO thread and shards start)
// ---------------------------------------------------------------------
SymbolEngine::SymbolEngine(std::string symbol,
                           OrderBook& book,
                           LiveQueue& queue,
                           DiffHistoryBuffer& history,
                           MetricsCollector& metrics,
                           FeedConnection& feed,
                           SnapshotProvider& provider,
                           EngineConfig config)
    : symbol_(std::move(symbol)),
      book_(book),
      queue_(queue),
      history_(history),
      metrics_(metrics),
      feed_(feed),
      provider_(provider),
      cfg_(config),
      last_tick_(Clock::now()),
      deadline_(last_tick_)
{
    symbol_info_.symbol = symbol_;

    // Pre-fill the frame-buffer pool. This thread is its producer only until
    // the owning shard starts; thread creation orders these writes before the
    // shard's and the IO thread's first access.
    for (size_t i = 0; i < cfg_.frame_pool_buffers; ++i) {
        std::string buf;
        buf.resize(kMinFrameBuffer);
        free_buffers_.tryPush(std::move(buf));
    }
}

// ---------------------------------------------------------------------
// IO thread
// ---------------------------------------------------------------------
void SymbolEngine::onFrame(std::string_view frame)
{
    const auto rx_time = Clock::now();
    last_rx_ns_.store(toNs(rx_time), std::memory_order_relaxed);

    QueuedDelta item;
    if (io_has_spare_) {
        item.buf = std::move(io_spare_buf_);
        io_has_spare_ = false;
    } else if (!free_buffers_.tryPop(item.buf)) {
        metrics_.incPoolFallback();      // empty pool -> fillFrameBuffer allocates
    }
    fillFrameBuffer(item.buf, frame);
    item.len = frame.size();
    item.rx_time = rx_time;

    if (!queue_.tryPushOrKeep(item)) {
        // Keep the buffer for the next frame instead of freeing it. The drop
        // is counted by the queue; the shard sees it and resyncs.
        io_spare_buf_ = std::move(item.buf);
        io_has_spare_ = true;
        // Log once per overflow episode (the count resets when the resync
        // starts), not once per frame from the IO thread.
        if (!queue_.isClosed() && queue_.droppedCount() == 1)
            std::cerr << "WARNING: [" << symbol_ << "] queue full, dropping WebSocket messages. Resync follows." << std::endl;
    }
}

// ---------------------------------------------------------------------
// Owning shard: poll
// ---------------------------------------------------------------------
size_t SymbolEngine::poll(size_t max_msgs)
{
    if (!running_.load(std::memory_order_relaxed))
        return 0;

    switch (state_.load(std::memory_order_relaxed)) {
    case State::Live:
        return pollLive(max_msgs);

    case State::Draining:
        if (freeze_pending_.load(std::memory_order_acquire))
            declineFreezeRequest();
        return pollDrain(max_msgs);

    case State::Init:
        requestJob(BootstrapKind::SymbolInfo);
        setState(State::FetchInfo);
        return 1;

    case State::Closing:
        if (freeze_pending_.load(std::memory_order_acquire))
            declineFreezeRequest();
        pollInbox();
        if (feed_.state() == FeedState::Disconnected) {
            startConnect();
            return 1;
        }
        return 0;

    case State::Connecting: {
        if (freeze_pending_.load(std::memory_order_acquire))
            declineFreezeRequest();
        pollInbox();
        if (feed_.closeCount() != close_count_at_connect_) {
            fail("WebSocket connection failed.");
            return 1;
        }
        if (feed_.state() == FeedState::Open) {
            std::cout << "[Bootstrap] " << symbol_ << " WebSocket connected." << std::endl;
            requestJob(BootstrapKind::DepthSnapshot);
            setState(State::AwaitSnapshot);
            deadline_ = Clock::now() + cfg_.rest_timeout;
            return 1;
        }
        return 0;
    }

    case State::AwaitSnapshot:
        if (freeze_pending_.load(std::memory_order_acquire))
            declineFreezeRequest();
        if (feed_.closeCount() != close_count_at_connect_) {
            fail("WebSocket closed while waiting for the snapshot.");
            return 1;
        }
        return pollInbox();

    case State::FetchInfo:
    case State::InfoBackoff:
    case State::Backoff:
        if (freeze_pending_.load(std::memory_order_acquire))
            declineFreezeRequest();
        return pollInbox();
    }
    return 0;
}

size_t SymbolEngine::pollLive(size_t max_msgs)
{
    if (const uint64_t dropped = queue_.droppedCount(); dropped > 0) {
        std::cerr << "[Engine] " << symbol_ << ": detected " << dropped
                  << " dropped WebSocket messages. Triggering resync." << std::endl;
        metrics_.addDroppedFrames(dropped);
        queue_.resetDroppedCount();
        beginBootstrap(true, ResyncReason::DroppedFrames);
        return 1;
    }
    if (resync_requested_.load(std::memory_order_acquire)) {
        beginBootstrap(true, resync_reason_.load(std::memory_order_acquire));
        return 1;
    }

    size_t n = 0;
    QueuedDelta msg;
    while (n < max_msgs && queue_.tryPop(msg)) {
        try {
            processLiveDelta(msg, cfg_.stage_timing ? Clock::now() : Clock::time_point{});
        } catch (const std::exception& e) {
            // A bad frame must not take the shard down or freeze the book.
            std::cerr << "[Engine] " << symbol_ << ": failed to process message: " << e.what()
                      << ". Triggering resync." << std::endl;
            requestResync(ResyncReason::BadFrame);
        }
        recycleBuffer(msg);
        ++n;
        if (resync_requested_.load(std::memory_order_relaxed))
            return n;  // never copy a book that is about to be rebuilt
    }

    if (n > 0)
        metrics_.observeQueueDepth(n + queue_.size());

    // Between two messages the book is consistent: serve a pending freeze
    // after every batch, so a busy queue cannot starve the Validator.
    if (freeze_pending_.load(std::memory_order_acquire))
        serviceFreezeRequest();
    return n;
}

void SymbolEngine::processLiveDelta(const QueuedDelta& msg, Clock::time_point pop_time)
{
    // 1. Parse (into this thread's reusable Delta).
    Delta& delta = scratchDelta();
    parseDelta(msg.buf, msg.len, symbol_info_.tick_decimals, symbol_info_.qty_decimals, delta);

    // 2. Sequence checks.
    const uint64_t U = delta.U;
    const uint64_t u = delta.u;
    const uint64_t seq = lastAppliedSeq_.load(std::memory_order_relaxed);

    if (u <= seq)
        return;  // stale / duplicate

    if (U != seq + 1) {
        // Gap or overlap in steady state.
        requestResync(ResyncReason::SequenceGap);
        return;
    }

    // 3. Apply. Only this shard writes the book, so no lock: the Validator
    //    gets its copy through requestFreeze() between messages.
    applyDelta(delta, book_);
    // The only clock read on the engine path: E2E is the one live metric.
    const auto book_end = Clock::now();

    lastAppliedSeq_.store(u, std::memory_order_release);

    // 4. History & metrics.
    history_.push(delta);  // copies into the preallocated ring — no allocation

    // End-to-end: frame received on the IO thread -> book updated
    // (excludes history push), split into queue wait and processing.
    // Not recorded in the settle window after a (re)connect.
    if (book_end - live_since_ >= cfg_.latency_settle)
        metrics_.recordLatency(msg.rx_time, pop_time, book_end);
    else
        metrics_.incSettleExcluded();
    metrics_.incDeltaApplied();
}

// Replay frames buffered during the snapshot fetch on top of the snapshot.
// Same rules as Binance's documented procedure: skip u <= S, the first
// applied event must satisfy U <= S+1 <= u, then every event U == prev u + 1.
size_t SymbolEngine::pollDrain(size_t max_msgs)
{
    if (queue_.droppedCount() > 0) {
        fail("Dropped messages during bootstrap.");
        return 1;
    }
    if (feed_.closeCount() != close_count_at_connect_) {
        fail("WebSocket closed during drain.");
        return 1;
    }

    size_t n = 0;
    QueuedDelta msg;
    Delta& delta = scratchDelta();
    while (n < max_msgs) {
        if (!queue_.tryPop(msg)) {
            if (drain_bridged_) {
                goLive();
                return n + 1;
            }
            return n;  // keep waiting for the bridging event (onTick enforces the deadline)
        }
        ++n;

        try {
            parseDelta(msg.buf, msg.len, symbol_info_.tick_decimals, symbol_info_.qty_decimals, delta);
        } catch (const std::exception& e) {
            recycleBuffer(msg);
            fail(std::string("Failed to parse buffered delta: ") + e.what());
            return n;
        }
        recycleBuffer(msg);

        const uint64_t U = delta.U;
        const uint64_t u = delta.u;
        if (u <= drain_seq_)
            continue;  // older than the snapshot

        const bool bridging = !drain_bridged_;
        if (bridging) {
            if (!(U <= drain_seq_ + 1 && u >= drain_seq_ + 1)) {
                fail("Gap before bridge: first new delta U=" + std::to_string(U) +
                     " but snapshot S+1=" + std::to_string(drain_seq_ + 1) + ".");
                return n;
            }
        } else if (U != drain_seq_ + 1) {
            fail("Gap after bridge: expected U=" + std::to_string(drain_seq_ + 1) +
                 ", got U=" + std::to_string(U) + ".");
            return n;
        }

        try {
            applyDelta(delta, book_);
        } catch (const std::exception& e) {
            fail(std::string("Failed to apply buffered delta: ") + e.what());
            return n;
        }
        drain_bridged_ = true;  // only once the bridging delta is applied
        drain_seq_ = u;
        lastAppliedSeq_.store(u, std::memory_order_release);
        history_.push(delta);
    }
    return n;
}

size_t SymbolEngine::pollInbox()
{
    size_t n = 0;
    std::unique_ptr<BootstrapResult> result;
    while (inbox_.tryPop(result)) {
        ++n;
        handleResult(std::move(result));
    }
    return n;
}

// ---------------------------------------------------------------------
// Owning shard: timers
// ---------------------------------------------------------------------
void SymbolEngine::onTick(Clock::time_point now)
{
    last_tick_ = now;
    if (!running_.load(std::memory_order_relaxed))
        return;

    // Late answers to abandoned requests can arrive in any state (Live,
    // Draining); draining them keeps the 8-slot inbox from filling up.
    pollInbox();

    switch (state_.load(std::memory_order_relaxed)) {
    case State::Live: {
        if (feed_.closeCount() != close_count_at_connect_) {
            std::cerr << "[Engine] " << symbol_ << ": WebSocket closed unexpectedly. Triggering resync." << std::endl;
            beginBootstrap(true, ResyncReason::ConnectionClosed);
            return;
        }
        const int64_t silent_ns = toNs(now) - last_rx_ns_.load(std::memory_order_relaxed);
        if (silent_ns > std::chrono::duration_cast<std::chrono::nanoseconds>(cfg_.feed_stall_timeout).count()) {
            std::cerr << "[Engine] " << symbol_ << ": feed stalled: no WebSocket message for "
                      << silent_ns / 1'000'000 << " ms. Triggering resync." << std::endl;
            beginBootstrap(true, ResyncReason::FeedStall);
        }
        return;
    }

    case State::Closing:
        if (now < deadline_)
            return;
        if (!forced_close_) {
            feed_.close(true);
            forced_close_ = true;
            deadline_ = now + cfg_.force_close_timeout;
        } else {
            fail("Previous connection did not close.");
        }
        return;

    case State::Connecting:
        if (now >= deadline_)
            fail("WebSocket connection failed or timeout.");
        return;

    case State::AwaitSnapshot:
        if (now >= deadline_)
            fail("Snapshot fetch timed out.");
        return;

    case State::Draining:
        if (now >= deadline_ && !drain_bridged_)
            fail("Timed out waiting for bridge event (snapshot=" + std::to_string(drain_snapshot_seq_) + ").");
        return;

    case State::FetchInfo:
        if (now >= deadline_) {
            job_outstanding_ = false;  // a late answer is discarded by its epoch
            std::cerr << "[Engine] " << symbol_ << ": exchangeInfo timed out. Retrying in "
                      << cfg_.retry_backoff.count() << " ms." << std::endl;
            setState(State::InfoBackoff);
            deadline_ = now + cfg_.retry_backoff;
        }
        return;

    case State::InfoBackoff:
        if (now >= deadline_) {
            requestJob(BootstrapKind::SymbolInfo);
            setState(State::FetchInfo);
        }
        return;

    case State::Backoff:
        if (now >= deadline_)
            beginBootstrap(false, ResyncReason::Validator);
        return;

    case State::Init:
        return;
    }
}

// ---------------------------------------------------------------------
// Bootstrap state machine (owning shard)
// ---------------------------------------------------------------------
void SymbolEngine::requestJob(BootstrapKind kind)
{
    std::unique_ptr<BootstrapResult> request =
        spare_result_ ? std::move(spare_result_) : std::make_unique<BootstrapResult>();
    request->engine = this;
    request->kind = kind;
    request->epoch = ++job_epoch_;
    request->info = symbol_info_;
    request->depth = cfg_.snapshot_depth;
    request->resetAnswer();

    job_outstanding_ = true;
    if (kind == BootstrapKind::SymbolInfo)
        deadline_ = Clock::now() + cfg_.rest_timeout;
    provider_.submit(std::move(request));
}

void SymbolEngine::deliverBootstrapResult(std::unique_ptr<BootstrapResult> result)
{
    // Inbox full can only mean the shard stopped draining it (shutdown):
    // dropping the result is safe, the engine is not waiting for it anymore.
    inbox_.tryPushOrKeep(result);
}

void SymbolEngine::handleResult(std::unique_ptr<BootstrapResult> result)
{
    if (!job_outstanding_ || result->epoch != job_epoch_) {
        spare_result_ = std::move(result);  // stale (abandoned request): keep it for reuse
        return;
    }
    job_outstanding_ = false;

    if (result->kind == BootstrapKind::SymbolInfo) {
        if (!result->ok) {
            std::cerr << "[Engine] " << symbol_ << ": failed to fetch symbol info: " << result->error
                      << ". Retrying in " << cfg_.retry_backoff.count() << " ms." << std::endl;
            setState(State::InfoBackoff);
            deadline_ = Clock::now() + cfg_.retry_backoff;
        } else {
            symbol_info_.tick_decimals = result->info.tick_decimals;
            symbol_info_.qty_decimals = result->info.qty_decimals;
            prefaultDeltaParser(symbol_info_.tick_decimals, symbol_info_.qty_decimals);
            beginBootstrap(false, ResyncReason::Validator);
        }
    } else if (state_.load(std::memory_order_relaxed) == State::AwaitSnapshot) {
        if (!result->ok)
            fail("Snapshot fetch failed: " + result->error);
        else
            applySnapshotAndDrain(*result);
    }
    spare_result_ = std::move(result);
}

void SymbolEngine::beginBootstrap(bool is_resync, ResyncReason reason)
{
    if (is_resync) {
        std::cout << "[Engine] " << symbol_ << ": re-sync triggered (" << resyncReasonName(reason)
                  << "). Restarting bootstrap..." << std::endl;
        resync_count_.fetch_add(1, std::memory_order_relaxed);
        metrics_.incResync(reason);
    }
    syncing_.store(true, std::memory_order_release);
    setInitialized(false);
    // This bootstrap is the resync: drop requests raised before it started.
    resync_requested_.store(false, std::memory_order_release);
    job_outstanding_ = false;  // an in-flight answer is discarded by its epoch

    std::cout << "[EPOCH] " << symbol_ << " starting bootstrap epoch=" << bootstrap_epoch_++ << std::endl;

    forced_close_ = false;
    if (feed_.state() != FeedState::Disconnected)
        feed_.close(false);
    setState(State::Closing);
    deadline_ = Clock::now() + cfg_.close_timeout;
}

void SymbolEngine::startConnect()
{
    // Frames left from the previous session cannot bridge the new snapshot.
    flushQueue();
    queue_.resetDroppedCount();

    close_count_at_connect_ = feed_.closeCount();
    const std::string target = webSocketTarget();
    std::cout << "[Bootstrap] Connecting to " << target << std::endl;
    if (!feed_.open(target)) {
        fail("Could not start the WebSocket connection.");
        return;
    }
    setState(State::Connecting);
    deadline_ = Clock::now() + cfg_.connect_timeout;
}

void SymbolEngine::applySnapshotAndDrain(const BootstrapResult& result)
{
    try {
        // Reuses the book's window: clears only previously active levels.
        book_.applySnapshot(result.bids, result.asks);
    } catch (const std::exception& e) {
        fail(std::string("Failed to apply snapshot: ") + e.what());
        return;
    }

    const uint64_t S = result.last_update_id;
    lastAppliedSeq_.store(S, std::memory_order_release);

    // A side shorter than the requested depth is the whole side.
    const size_t depth = static_cast<size_t>(std::max(cfg_.snapshot_depth, 0));
    known_bid_floor_ = result.bids.size() >= depth ? result.bids.back().first : 0;
    known_ask_ceiling_ = result.asks.size() >= depth ? result.asks.back().first : INT64_MAX;

    drain_snapshot_seq_ = S;
    drain_seq_ = S;
    drain_bridged_ = false;
    setState(State::Draining);
    deadline_ = Clock::now() + cfg_.drain_timeout;
}

void SymbolEngine::goLive()
{
    // Feed is live as of now: restart the stall clock.
    last_rx_ns_.store(toNs(Clock::now()), std::memory_order_relaxed);
    live_since_ = Clock::now();
    setState(State::Live);
    syncing_.store(false, std::memory_order_release);
    setInitialized(true);
    std::cout << "[Bootstrap] " << symbol_ << " success. final lastAppliedSeq="
              << lastAppliedSeq_.load(std::memory_order_relaxed) << std::endl;
}

void SymbolEngine::fail(const std::string& reason)
{
    std::cerr << "[Bootstrap] " << symbol_ << ": " << reason
              << " Retrying in " << cfg_.retry_backoff.count() << " ms." << std::endl;
    metrics_.incBootstrapFailure();
    flushQueue();
    queue_.resetDroppedCount();
    job_outstanding_ = false;  // an in-flight answer is discarded by its epoch
    if (feed_.state() != FeedState::Disconnected)
        feed_.close(feed_.state() != FeedState::Open);
    setState(State::Backoff);
    deadline_ = Clock::now() + cfg_.retry_backoff;
}

void SymbolEngine::setInitialized(bool value)
{
    {
        std::lock_guard<std::mutex> lock(init_mutex_);
        initialized_ = value;
    }
    if (value)
        init_cv_.notify_all();
}

// ---------------------------------------------------------------------
// Buffers
// ---------------------------------------------------------------------
void SymbolEngine::recycleBuffer(QueuedDelta& msg)
{
    free_buffers_.tryPush(std::move(msg.buf));  // pool full -> buffer is simply freed
}

void SymbolEngine::flushQueue()
{
    QueuedDelta msg;
    while (queue_.tryPop(msg))
        recycleBuffer(msg);  // return every buffer to the pool instead of freeing it
}

std::string SymbolEngine::webSocketTarget() const
{
    std::string lower = symbol_;
    std::transform(lower.begin(), lower.end(), lower.begin(),
                   [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
    // 100ms diff-depth stream (plain "@depth" batches updates every 1000ms).
    return "/ws/" + lower + "@depth@100ms";
}

// ---------------------------------------------------------------------
// Freeze handshake
// ---------------------------------------------------------------------
bool SymbolEngine::requestFreeze(FrozenBook& out, std::chrono::milliseconds timeout)
{
    std::unique_lock<std::mutex> lock(freeze_mutex_);
    out.available = false;
    freeze_target_ = &out;
    freeze_done_ = false;
    freeze_pending_.store(true, std::memory_order_release);

    const bool done = freeze_cv_.wait_for(lock, timeout, [this] {
        return freeze_done_ || !running_.load(std::memory_order_acquire);
    }) && freeze_done_;

    // Withdraw the request so a late shard never writes into `out`.
    freeze_target_ = nullptr;
    freeze_pending_.store(false, std::memory_order_release);
    return done && out.available;
}

// Owning shard, between messages. The book is not changing while we copy,
// because this thread is its only writer.
void SymbolEngine::serviceFreezeRequest()
{
    {
        std::lock_guard<std::mutex> lock(freeze_mutex_);
        if (freeze_target_ != nullptr && !freeze_done_) {
            const auto t0 = Clock::now();
            book_.snapshotActiveLevelsInto(freeze_target_->levels);
            freeze_target_->seq = lastAppliedSeq_.load(std::memory_order_relaxed);
            freeze_target_->known_bid_floor = known_bid_floor_;
            freeze_target_->known_ask_ceiling = known_ask_ceiling_;
            freeze_target_->copy_ns =
                std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0).count();
            freeze_target_->available = true;
            freeze_done_ = true;
        }
        freeze_pending_.store(false, std::memory_order_release);
    }
    freeze_cv_.notify_all();
}

// Owning shard, while not live: answer at once instead of letting the
// Validator wait for its timeout.
void SymbolEngine::declineFreezeRequest()
{
    {
        std::lock_guard<std::mutex> lock(freeze_mutex_);
        if (freeze_target_ != nullptr && !freeze_done_) {
            freeze_target_->available = false;
            freeze_done_ = true;
        }
        freeze_pending_.store(false, std::memory_order_release);
    }
    freeze_cv_.notify_all();
}

// ---------------------------------------------------------------------
// Any thread
// ---------------------------------------------------------------------
void SymbolEngine::triggerResync()
{
    requestResync(ResyncReason::Validator);
}

void SymbolEngine::requestResync(ResyncReason reason)
{
    resync_reason_.store(reason, std::memory_order_release);
    resync_requested_.store(true, std::memory_order_release);
}

bool SymbolEngine::waitUntilInitialized(std::chrono::milliseconds timeout)
{
    std::unique_lock<std::mutex> lock(init_mutex_);
    auto pred = [this] { return initialized_ || !running_.load(std::memory_order_acquire); };
    bool ok;
    if (timeout == std::chrono::milliseconds::max()) {
        init_cv_.wait(lock, pred);
        ok = true;
    } else {
        ok = init_cv_.wait_for(lock, timeout, pred);
    }
    return ok && initialized_ && running_.load(std::memory_order_acquire);
}

void SymbolEngine::stop()
{
    std::cout << "[Engine] " << symbol_ << ": shutdown requested." << std::endl;
    {
        // Under the mutexes so a waiter cannot miss the wake-up.
        std::lock_guard<std::mutex> lock(init_mutex_);
        running_.store(false, std::memory_order_release);
    }
    init_cv_.notify_all();
    {
        std::lock_guard<std::mutex> lock(freeze_mutex_);
    }
    freeze_cv_.notify_all();
    queue_.close();
}

#pragma once

#include "engine/bootstrap.hpp"
#include "networking/websocket_client.hpp"

#include <atomic>
#include <cstdint>
#include <string>

// FeedConnection over WebSocketClient. Connection state is mirrored into
// atomics from the client's open/close callbacks (IO thread), so the owning
// shard can poll it without taking the client's mutex. Both callbacks are
// installed here, once, before any connection exists.
class WsFeed final : public FeedConnection
{
public:
    explicit WsFeed(WebSocketClient& ws) : ws_(ws)
    {
        ws_.setOpenCallback([this] {
            FeedState expected = FeedState::Connecting;
            state_.compare_exchange_strong(expected, FeedState::Open, std::memory_order_acq_rel);
        });
        // The client reports only the current session's close, after its own
        // state is already Disconnected, so a following open() can succeed.
        // Count first, then publish Disconnected: a shard that sees
        // Disconnected (acquire) also sees the new count.
        ws_.setCloseCallback([this] {
            close_count_.fetch_add(1, std::memory_order_acq_rel);
            state_.store(FeedState::Disconnected, std::memory_order_release);
        });
    }

    bool open(const std::string& target) override
    {
        state_.store(FeedState::Connecting, std::memory_order_release);
        const uint64_t before = close_count_.load(std::memory_order_acquire);
        if (ws_.connectAsync(target))
            return true;
        // Setup failure already ran the close callback (state Disconnected).
        // Otherwise the client is still busy with an old session; its close
        // callback will mark us Disconnected when it finishes.
        if (close_count_.load(std::memory_order_acquire) == before) {
            FeedState expected = FeedState::Connecting;
            state_.compare_exchange_strong(expected, FeedState::Closing, std::memory_order_acq_rel);
        }
        return false;
    }

    void close(bool force) override
    {
        FeedState s = state_.load(std::memory_order_acquire);
        // CAS loop: a close callback landing meanwhile (-> Disconnected) wins;
        // an open callback (Connecting -> Open) is retried with the new state.
        while (s != FeedState::Disconnected && s != FeedState::Closing &&
               !state_.compare_exchange_weak(s, FeedState::Closing, std::memory_order_acq_rel)) {
        }
        if (s == FeedState::Disconnected)
            return;
        // A graceful close is a no-op while the client is still connecting.
        if (force || s == FeedState::Connecting)
            ws_.forceClose();
        else
            ws_.disconnect();
    }

    FeedState state() const override { return state_.load(std::memory_order_acquire); }
    uint64_t closeCount() const override { return close_count_.load(std::memory_order_acquire); }

private:
    WebSocketClient& ws_;
    std::atomic<FeedState> state_{FeedState::Disconnected};
    std::atomic<uint64_t> close_count_{0};
};

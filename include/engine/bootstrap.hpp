#pragma once

#include "utils/symbol_info.hpp"

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

class SymbolEngine;

// ---------------------------------------------------------------------------
// Bootstrap requests and results
//
// A SymbolEngine never blocks on the network. It hands a BootstrapResult to a
// SnapshotProvider (submit), which fills it on its own thread and hands it
// back (SymbolEngine::deliverBootstrapResult). Ownership travels with the
// unique_ptr, so exactly one thread touches a request at any time and no lock
// is needed around its vectors.
// ---------------------------------------------------------------------------
enum class BootstrapKind : uint8_t {
    SymbolInfo,     // exchangeInfo: tick/qty decimals
    DepthSnapshot,  // REST /depth: lastUpdateId + levels as fixed-point ticks
};

struct BootstrapResult {
    // ---- Request (set by the engine) ----
    SymbolEngine* engine = nullptr;
    BootstrapKind kind = BootstrapKind::DepthSnapshot;
    uint64_t epoch = 0;      // engine discards results whose epoch is stale
    SymbolInfo info;         // symbol always; decimals too for DepthSnapshot
    int depth = 0;           // DepthSnapshot: REST limit

    // ---- Answer (set by the provider) ----
    bool ok = false;
    std::string error;
    uint64_t last_update_id = 0;
    std::vector<std::pair<int64_t, uint64_t>> bids;
    std::vector<std::pair<int64_t, uint64_t>> asks;

    void resetAnswer() {
        ok = false;
        error.clear();
        last_update_id = 0;
        bids.clear();   // keeps capacity: a reused request does not reallocate
        asks.clear();
    }
};

// Fills BootstrapResults off the engine thread. Contract: every submitted
// request for a given engine is delivered back from ONE thread (the engine's
// result inbox is single-producer), and every request is eventually
// delivered unless the process is shutting down.
class SnapshotProvider {
public:
    virtual ~SnapshotProvider() = default;
    virtual void submit(std::unique_ptr<BootstrapResult> request) = 0;
};

// ---------------------------------------------------------------------------
// Feed connection
//
// Nonblocking control of one symbol's market-data connection. state() and
// closeCount() are lock-free so the owning shard can poll them every pass.
// ---------------------------------------------------------------------------
enum class FeedState : uint8_t { Disconnected, Connecting, Open, Closing };

class FeedConnection {
public:
    virtual ~FeedConnection() = default;

    // Start connecting. Returns false if the connection could not be started
    // (the caller backs off and retries).
    virtual bool open(const std::string& target) = 0;

    // Start closing. force = drop the transport without a close handshake.
    virtual void close(bool force) = 0;

    virtual FeedState state() const = 0;

    // Incremented every time a session ends (closed, failed or dropped).
    virtual uint64_t closeCount() const = 0;
};

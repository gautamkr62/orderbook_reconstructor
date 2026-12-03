#pragma once

#include "engine/symbol_engine.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

struct ShardConfig
{
    int id = 0;
    int cpu = -1;                       // pin to this CPU (SCHED_FIFO); -1 = no pinning
    size_t max_msgs_per_turn = 8;       // per symbol per round-robin pass
    uint32_t tick_every_passes = 4096;  // passes between onTick() rounds (clock reads)
};

// One pinned thread that drives several SymbolEngines with a fair, bounded
// round-robin: each pass gives every symbol up to max_msgs_per_turn messages,
// so a burst on one symbol delays the others by at most one batch. Engines
// never block, so one symbol's resync cannot stall the rest.
//
// Engines are added before start() and stay on this shard for its lifetime
// (each symbol has exactly one owning thread).
class Shard
{
public:
    explicit Shard(ShardConfig config);
    ~Shard();

    Shard(const Shard&) = delete;
    Shard& operator=(const Shard&) = delete;

    void add(SymbolEngine* engine);  // before start() only
    void start();
    void stop();
    void join();

    int id() const { return cfg_.id; }
    int cpu() const { return cfg_.cpu; }
    long tid() const { return tid_.load(std::memory_order_acquire); }  // Linux thread id (0 before start)
    const std::vector<SymbolEngine*>& engines() const { return engines_; }

private:
    void run();

    ShardConfig cfg_;
    std::vector<SymbolEngine*> engines_;
    std::atomic<bool> running_{false};
    std::atomic<long> tid_{0};
    std::thread thread_;
};

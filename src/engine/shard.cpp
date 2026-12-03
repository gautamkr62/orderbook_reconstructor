#include "engine/shard.hpp"

#include "utils/thread_affinity.hpp"

#include <chrono>
#if defined(__linux__)
#include <sys/syscall.h>
#include <unistd.h>
#endif
#include <exception>
#include <iostream>

Shard::Shard(ShardConfig config) : cfg_(config) {}

Shard::~Shard()
{
    stop();
    join();
}

void Shard::add(SymbolEngine* engine)
{
    engines_.push_back(engine);
}

void Shard::start()
{
    running_.store(true, std::memory_order_release);
    thread_ = std::thread([this] { run(); });
}

void Shard::stop()
{
    running_.store(false, std::memory_order_release);
}

void Shard::join()
{
    if (thread_.joinable())
        thread_.join();
}

void Shard::run()
{
#if defined(__linux__)
    tid_.store(syscall(SYS_gettid), std::memory_order_release);
#endif
    if (cfg_.cpu >= 0)
        pinAndPrioritize("Shard " + std::to_string(cfg_.id), cfg_.cpu, SCHED_FIFO, 80);

    // The thread-local parser and scratch Delta are shared by all symbols on
    // this shard: warm them once, before the first message.
    prefaultEngineThreadLocals();

    {
        std::string names;
        for (const SymbolEngine* e : engines_)
            names += (names.empty() ? "" : ", ") + e->symbol();
        std::cout << "[Shard " << cfg_.id << "] started on CPU " << cfg_.cpu
                  << " with symbols: " << names << std::endl;
    }

    auto guarded = [this](SymbolEngine* e, auto&& fn) {
        try {
            fn();
        } catch (const std::exception& ex) {
            // One symbol's failure must not stop its neighbours.
            std::cerr << "[Shard " << cfg_.id << "] " << e->symbol() << ": " << ex.what()
                      << ". Triggering resync." << std::endl;
            e->triggerResync();
        }
    };

    for (SymbolEngine* e : engines_)
        guarded(e, [&] { e->onTick(std::chrono::steady_clock::now()); });

    const size_t max_msgs = cfg_.max_msgs_per_turn;
    uint32_t passes = 0;
    while (running_.load(std::memory_order_relaxed)) {
        size_t work = 0;
        for (SymbolEngine* e : engines_)
            guarded(e, [&] { work += e->poll(max_msgs); });

        if (++passes >= cfg_.tick_every_passes) {
            passes = 0;
            const auto now = std::chrono::steady_clock::now();
            for (SymbolEngine* e : engines_)
                guarded(e, [&] { e->onTick(now); });
        }

        if (work == 0)
            SPSC_CPU_PAUSE();  // _mm_pause on x86, yield on ARM64
    }

    std::cout << "[Shard " << cfg_.id << "] stopped." << std::endl;
}

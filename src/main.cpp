#include "orderbook/orderbook.hpp"
#include "networking/rest_client.hpp"
#include "networking/websocket_client.hpp"
#include "networking/ws_feed.hpp"
#include "engine/symbol_engine.hpp"
#include "engine/shard.hpp"
#include "engine/rest_snapshot_worker.hpp"
#include "engine/validator.hpp"
#include "engine/diff_history_buffer.hpp"
#include "utils/thread_affinity.hpp"
#include "utils/timeseries_writer.hpp"

#include <boost/asio.hpp>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <csignal>
#include <chrono>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <pthread.h>
#if defined(__linux__)
#include <dirent.h>
#include <sched.h>
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace {

std::atomic<bool> g_shutdown_requested{false};

void signalHandler(int) {
    g_shutdown_requested.store(true, std::memory_order_release);
}

// -----------------------------------------------------------------------------
// CPU placement (Linux, i5-12450H: P-cores = CPUs 0-7 as SMT pairs (0,1)(2,3)
// (4,5)(6,7); E-cores = CPUs 8-11, no SMT).
//   CPUs 0,1   OS, desktop, interrupts                         (nothing of ours)
//   CPU  2     IO thread                                       (CPU 3 left empty)
//   CPUs 4,6   shard threads, default --shard-cores            (CPUs 5,7 left empty)
//   CPUs 8-11  main, bootstrap worker, validator service,
//              metrics, IO helpers (non-latency-critical)
// The number of threads no longer grows with the number of symbols.
// -----------------------------------------------------------------------------
constexpr int kIoCore = 2;
const std::vector<int> kDefaultShardCores = {4, 6};
constexpr int kBackgroundCandidates[] = {8, 9, 10, 11};

#if defined(__linux__)
cpu_set_t backgroundCpuSet(const std::vector<int>& shard_cores) {
    cpu_set_t set;
    CPU_ZERO(&set);
    for (int c : kBackgroundCandidates)
        if (std::find(shard_cores.begin(), shard_cores.end(), c) == shard_cores.end() && c != kIoCore)
            CPU_SET(c, &set);
    if (CPU_COUNT(&set) == 0) {  // every candidate taken: fall back to the OS cores
        CPU_SET(0, &set);
        CPU_SET(1, &set);
    }
    return set;
}

// Pin the calling thread (and every thread it creates afterwards) to the
// background cores at normal priority.
void pinToBackground(const std::string& who, const cpu_set_t& set) {
    if (pthread_setaffinity_np(pthread_self(), sizeof(set), &set) != 0)
        std::cerr << "[" << who << "] Failed to pin to background CPUs\n";
}

// Threads created from inside the IO thread (e.g. Boost.Asio's resolver
// thread) inherit its CPU-2 pin and SCHED_RR priority. Move any such thread,
// other than the IO thread itself, to the background cores at normal priority.
void moveIoHelpersToBackground(pid_t io_tid, const cpu_set_t& bg) {
    DIR* dir = opendir("/proc/self/task");
    if (!dir) return;
    while (dirent* e = readdir(dir)) {
        const pid_t tid = static_cast<pid_t>(std::atoi(e->d_name));
        if (tid <= 0 || tid == io_tid) continue;
        cpu_set_t cur;
        if (sched_getaffinity(tid, sizeof(cur), &cur) != 0) continue;
        if (CPU_COUNT(&cur) == 1 && CPU_ISSET(kIoCore, &cur)) {
            sched_param sp{};
            sp.sched_priority = 0;
            sched_setscheduler(tid, SCHED_OTHER, &sp);
            sched_setaffinity(tid, sizeof(bg), &bg);
            std::cout << "[Main] Moved IO helper thread " << tid << " to background CPUs\n";
        }
    }
    closedir(dir);
}
#endif

// -----------------------------------------------------------------------------
// Symbol-specific configuration
// -----------------------------------------------------------------------------
struct SymbolConfig {
    size_t window_size;             // minimum price window per side (ticks)
    // The Validator only replays the few seconds between its REST snapshot and
    // its freeze point; these sizes keep hours of history for slack.
    size_t history_capacity;        // max Deltas retained (32 B each)
    size_t history_level_capacity;  // max price levels retained (16 B each, allocated up front)
    std::chrono::seconds validator_interval;
    size_t frame_pool_buffers;      // pre-allocated 32 KB frame buffers
};

SymbolConfig getConfigForSymbol(const std::string& symbol) {
    if (symbol == "BTCUSDT") {
        // Window: the snapshot window covers the depth-filter band, about
        // 0.5 x price in ticks per side (~5M ticks at $100k with a 0.01 tick),
        // so 10M leaves ~2.5M ticks of slack each side. A snapshot that needs
        // more grows the window automatically.
        return {
            10'000'000,      // window_size (~80 MB per side)
            65'536,          // history_capacity (2 MB; ~1.8 h at 10 msg/s)
            1'000'000,       // history_level_capacity (16 MB; ~75 min of BTC @100ms)
            std::chrono::seconds(40),  // validator_interval
            256,             // frame_pool_buffers (8 MB)
        };
    }
    if (symbol == "ETHUSDT") {
        // High-frequency, but ~$3k with a 0.01 tick: the depth band is ~150k
        // ticks per side, so 2M leaves ample slack (grows automatically).
        return {
            2'000'000,       // window_size
            65'536,          // history_capacity (2 MB; ~1.8 h at 10 msg/s)
            1'000'000,       // history_level_capacity (16 MB; ~75 min of BTC @100ms)
            std::chrono::seconds(40),  // validator_interval
            256,             // frame_pool_buffers (8 MB)
        };
    }
    // Lower-frequency symbols: a few levels per message.
    return {
        1'000'000,           // window_size
        65'536,              // history_capacity (2 MB)
        262'144,             // history_level_capacity (4 MB; ~2 h at ~40 levels/s)
        std::chrono::seconds(30),  // validator_interval
        64,                  // frame_pool_buffers (2 MB)
    };
}

// -----------------------------------------------------------------------------
// SymbolPipeline – all components of one symbol. No threads of its own: its
// engine is driven by a shard, its validator by the ValidatorService.
// -----------------------------------------------------------------------------
struct SymbolPipeline {
    std::string symbol;
    int shard = 0;

    std::unique_ptr<MetricsCollector> metrics;
    std::unique_ptr<OrderBook> book;
    std::unique_ptr<DiffHistoryBuffer> history;
    std::unique_ptr<LiveQueue> queue;
    std::unique_ptr<RestClient> rest;        // validator's blocking REST calls
    std::unique_ptr<WebSocketClient> ws;
    std::unique_ptr<WsFeed> feed;
    std::unique_ptr<SymbolEngine> engine;
    std::unique_ptr<Validator> validator;

    SymbolPipeline(const std::string& sym, int shard_id, const SymbolConfig& cfg,
                   boost::asio::io_context& ioc, SnapshotProvider& provider, bool stage_timing)
        : symbol(sym), shard(shard_id)
    {
        metrics = std::make_unique<MetricsCollector>(sym);
        book    = std::make_unique<OrderBook>(0, 0, cfg.window_size, "LIVE");
        history = std::make_unique<DiffHistoryBuffer>(cfg.history_capacity, cfg.history_level_capacity);
        queue   = std::make_unique<LiveQueue>();
        rest    = std::make_unique<RestClient>(ioc, "api.binance.com");
        ws      = std::make_unique<WebSocketClient>(ioc);
        feed    = std::make_unique<WsFeed>(*ws);  // installs open/close callbacks

        EngineConfig ecfg;
        ecfg.frame_pool_buffers = cfg.frame_pool_buffers;
        ecfg.stage_timing = stage_timing;
        engine = std::make_unique<SymbolEngine>(
            sym, *book, *queue, *history, *metrics, *feed, provider, ecfg);

        // Installed once, before any connection exists: the IO thread calls it.
        ws->setMessageCallback([e = engine.get()](std::string_view frame) { e->onFrame(frame); });

        validator = std::make_unique<Validator>(
            *history, *rest, *engine, *metrics, cfg.window_size, cfg.validator_interval);
    }
};

// -----------------------------------------------------------------------------
// Command line
// -----------------------------------------------------------------------------
struct Options {
    bool benchmark_mode = false;
    int benchmark_duration = 60;
    std::vector<std::vector<std::string>> shard_groups;  // shard id -> symbols
    std::vector<int> shard_cores = kDefaultShardCores;
    size_t max_msgs_per_turn = 8;
    int report_interval_s = 60;  // metrics print + CSV row period
    bool validator = true;       // --no-validator: measure without validation
    bool stage_timing = false;   // --stage-timing: split E2E into queue wait / processing
};

void printUsage(const char* prog) {
    std::cerr
        << "Usage: " << prog << " [SYMBOL ...] [options]\n"
        << "  --benchmark [SECONDS]      stop after SECONDS (default 60) and write results\n"
        << "  --shards SPEC              symbol-to-shard map: shards separated by ';', symbols by ','\n"
        << "                             e.g. --shards \"BTCUSDT;ETHUSDT,DOGEUSDT\"\n"
        << "                             default: BTCUSDT (or the first symbol) alone on shard 0,\n"
        << "                             every other symbol on shard 1\n"
        << "  --shard-cores LIST         CPU per shard, e.g. 4,6 (default)\n"
        << "  --max-msgs-per-turn N      messages per symbol per round-robin pass (default 8)\n"
        << "  --report-interval SECONDS  metrics snapshot + CSV row period (default 60)\n"
        << "  --no-validator             do not run the background validator\n"
        << "  --stage-timing             also record queue wait / processing (+1 clock read per message)\n";
}

bool isNumber(const std::string& s) {
    return !s.empty() && s.size() <= 6 &&  // bounded: no std::stoi overflow
           std::all_of(s.begin(), s.end(), [](unsigned char c) { return std::isdigit(c); });
}

std::vector<std::string> split(const std::string& s, char sep) {
    std::vector<std::string> out;
    std::stringstream ss(s);
    std::string item;
    while (std::getline(ss, item, sep))
        if (!item.empty()) out.push_back(item);
    return out;
}

// Returns false (after printing why) on any invalid input. Nothing has been
// started yet, so the caller can simply exit.
bool parseOptions(int argc, char* argv[], Options& opt) {
    std::vector<std::string> symbols;
    bool shards_given = false;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];
        auto next = [&](const char* name) -> const char* {
            if (i + 1 >= argc) { std::cerr << name << " needs a value\n"; return nullptr; }
            return argv[++i];
        };
        if (arg == "--benchmark") {
            opt.benchmark_mode = true;
            if (i + 1 < argc && isNumber(argv[i + 1]))
                opt.benchmark_duration = std::stoi(argv[++i]);
        } else if (arg == "--shards") {
            const char* v = next("--shards");
            if (!v) return false;
            shards_given = true;
            for (const auto& group : split(v, ';'))
                opt.shard_groups.push_back(split(group, ','));
        } else if (arg == "--shard-cores") {
            const char* v = next("--shard-cores");
            if (!v) return false;
            opt.shard_cores.clear();
            for (const auto& c : split(v, ',')) {
                if (!isNumber(c)) { std::cerr << "Invalid CPU '" << c << "'\n"; return false; }
                opt.shard_cores.push_back(std::stoi(c));
            }
        } else if (arg == "--max-msgs-per-turn") {
            const char* v = next("--max-msgs-per-turn");
            if (!v) return false;
            if (!isNumber(v) || std::stoul(v) == 0) { std::cerr << "Invalid --max-msgs-per-turn\n"; return false; }
            opt.max_msgs_per_turn = std::stoul(v);
        } else if (arg == "--report-interval") {
            const char* v = next("--report-interval");
            if (!v) return false;
            if (!isNumber(v) || std::stoi(v) == 0) { std::cerr << "Invalid --report-interval\n"; return false; }
            opt.report_interval_s = std::stoi(v);
        } else if (arg == "--no-validator") {
            opt.validator = false;
        } else if (arg == "--stage-timing") {
            opt.stage_timing = true;
        } else if (arg == "--help" || arg == "-h") {
            return false;
        } else if (arg.rfind("--", 0) == 0) {
            std::cerr << "Unknown option " << arg << "\n";
            return false;
        } else {
            symbols.push_back(arg);
        }
    }

    if (!shards_given) {
        if (symbols.empty())
            symbols = {"BTCUSDT", "ETHUSDT", "DOGEUSDT"};
        // BTCUSDT (or the first symbol) gets a shard to itself; the rest share one.
        auto hot = std::find(symbols.begin(), symbols.end(), "BTCUSDT");
        const std::string first = hot != symbols.end() ? *hot : symbols.front();
        opt.shard_groups.push_back({first});
        std::vector<std::string> rest;
        for (const auto& s : symbols)
            if (s != first) rest.push_back(s);
        if (!rest.empty())
            opt.shard_groups.push_back(rest);
    } else {
        // Positional symbols not named in --shards join the last shard.
        for (const auto& s : symbols) {
            bool listed = false;
            for (const auto& g : opt.shard_groups)
                listed |= std::find(g.begin(), g.end(), s) != g.end();
            if (!listed && !opt.shard_groups.empty())
                opt.shard_groups.back().push_back(s);
        }
    }

    std::set<std::string> seen;
    for (const auto& group : opt.shard_groups) {
        if (group.empty()) { std::cerr << "Empty shard in --shards\n"; return false; }
        for (const auto& s : group) {
            if (!std::all_of(s.begin(), s.end(), [](unsigned char c) { return std::isalnum(c); })) {
                std::cerr << "Invalid symbol '" << s << "'\n";
                return false;
            }
            if (!seen.insert(s).second) {
                std::cerr << "Symbol " << s << " is assigned to more than one shard\n";
                return false;
            }
        }
    }
    if (opt.shard_groups.empty()) { std::cerr << "No symbols\n"; return false; }
#if defined(__linux__)
    std::set<int> cores;
    for (int c : opt.shard_cores) {
        if (c == kIoCore || c >= CPU_SETSIZE || !cores.insert(c).second) {
            std::cerr << "Invalid --shard-cores: CPU " << c
                      << " is the IO core, out of range, or listed twice\n";
            return false;
        }
    }
    if (opt.shard_groups.size() > opt.shard_cores.size()) {
        std::cerr << opt.shard_groups.size() << " shards but only " << opt.shard_cores.size()
                  << " shard core(s); add cores with --shard-cores\n";
        return false;
    }
#endif
    return true;
}

} // namespace

int main(int argc, char* argv[]) {
    const auto start_time = std::chrono::steady_clock::now();

    Options opt;
    if (!parseOptions(argc, argv, opt)) {
        printUsage(argv[0]);
        return 1;
    }

    std::signal(SIGINT, signalHandler);

#if defined(__linux__)
    const cpu_set_t background = backgroundCpuSet(opt.shard_cores);
    // Main and every thread it spawns (bootstrap worker, validator service,
    // metrics) inherit the background cores; IO and shards re-pin themselves.
    pinToBackground("Main", background);
#endif

    std::cout << "=========================================\n";
    std::cout << " Binance Order Book Reconstructor\n";
    std::cout << "=========================================\n";

    // -------------------------------------------------------------------------
    // Shared IO context, bootstrap worker, per-symbol pipelines
    // -------------------------------------------------------------------------
    boost::asio::io_context ioc;
    auto work_guard = boost::asio::make_work_guard(ioc);

    RestSnapshotWorker bootstrap_worker(ioc);

    std::vector<std::unique_ptr<SymbolPipeline>> pipelines;
    for (size_t shard_id = 0; shard_id < opt.shard_groups.size(); ++shard_id)
        for (const auto& sym : opt.shard_groups[shard_id])
            pipelines.push_back(std::make_unique<SymbolPipeline>(
                sym, static_cast<int>(shard_id), getConfigForSymbol(sym), ioc, bootstrap_worker, opt.stage_timing));

    // -------------------------------------------------------------------------
    // Shards: a few pinned threads, each owning several symbols
    // -------------------------------------------------------------------------
    std::vector<std::unique_ptr<Shard>> shards;
    for (size_t shard_id = 0; shard_id < opt.shard_groups.size(); ++shard_id) {
        ShardConfig scfg;
        scfg.id = static_cast<int>(shard_id);
#if defined(__linux__)
        scfg.cpu = opt.shard_cores[shard_id];
#endif
        scfg.max_msgs_per_turn = opt.max_msgs_per_turn;
        auto shard = std::make_unique<Shard>(scfg);
        std::cout << "[Main] Shard " << shard_id << " (CPU " << scfg.cpu << "):";
        for (auto& p : pipelines) {
            if (p->shard == static_cast<int>(shard_id)) {
                shard->add(p->engine.get());
                std::cout << " " << p->symbol;
            }
        }
        std::cout << "\n";
        shards.push_back(std::move(shard));
    }

    // -------------------------------------------------------------------------
    // IO thread (single shared event loop for every WebSocket and REST call)
    // -------------------------------------------------------------------------
    std::atomic<long> io_tid{0};
    std::thread io_thread([&ioc, &io_tid]() {
        // Pin to CPU 2 (physical core 1, leave sibling CPU 3 idle).
        // Elevated priority — not SCHED_FIFO since I/O blocks anyway
        pinAndPrioritize("IO", kIoCore, SCHED_RR, 20);
#if defined(__linux__)
        io_tid.store(syscall(SYS_gettid), std::memory_order_release);
#endif
        try {
            auto thread_id = std::this_thread::get_id();
            std::cout << "[IO] Thread started on CPU " << kIoCore << ". ID: " << thread_id << "\n";
            ioc.run();
            std::cout << "[IO] Thread exited. ID: " << thread_id << "\n";
        } catch (const std::exception& e) {
            std::cerr << "[IO] Fatal exception: " << e.what() << '\n';
        }
    });

    // Validators use RestClient's blocking calls; tell it which thread runs ioc.
    for (auto& p : pipelines)
        p->rest->setRunnerThreadId(io_thread.get_id());

    bootstrap_worker.start();
    for (auto& s : shards)
        s->start();

    // -------------------------------------------------------------------------
    // Wait (bounded) for the books to go live. A slow symbol does not stop the
    // others: its engine keeps retrying, and validation starts once it is live.
    // -------------------------------------------------------------------------
    {
        const auto init_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
        for (auto& p : pipelines) {
            const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
                init_deadline - std::chrono::steady_clock::now());
            std::cout << "[Main] Waiting for " << p->symbol << " to initialize...\n";
            if (!p->engine->waitUntilInitialized(std::max(left, std::chrono::milliseconds(0))))
                std::cerr << "[Main] " << p->symbol << " not live yet; it keeps retrying in the background.\n";
            if (g_shutdown_requested.load(std::memory_order_acquire))
                break;
        }
    }

#if defined(__linux__)
    // Bootstrap has resolved hosts by now, so Asio's resolver thread exists.
    moveIoHelpersToBackground(static_cast<pid_t>(io_tid.load(std::memory_order_acquire)), background);
#endif

    // -------------------------------------------------------------------------
    // One validator thread for every symbol
    // -------------------------------------------------------------------------
    ValidatorService validator_service;
    if (opt.validator) {
        for (auto& p : pipelines)
            validator_service.add(p->validator.get());
        validator_service.start();
    } else {
        std::cout << "[Main] Validator disabled (--no-validator).\n";
    }

    // -------------------------------------------------------------------------
    // One metrics thread for every symbol
    // -------------------------------------------------------------------------
    // Latency warmup: 60 s, but never more than a quarter of a benchmark run,
    // so a short --benchmark still records samples.
    const auto warmup = opt.benchmark_mode
        ? std::min(std::chrono::seconds(60), std::chrono::seconds(opt.benchmark_duration / 4))
        : std::chrono::seconds(60);
    const auto report_every = std::chrono::seconds(opt.report_interval_s);
    std::thread metrics_thread([&pipelines, &shards, warmup, start_time, report_every]() {
        for (auto& p : pipelines)
            p->metrics->startBenchmark(warmup);

        // Per-minute CSV time series, one file per symbol (this thread only).
        std::vector<TimeseriesWriter> series(pipelines.size());
        for (size_t i = 0; i < pipelines.size(); ++i)
            series[i].open(pipelines[i]->symbol);

        // Dump every report interval, but poll shutdown often so join() does not stall.
        auto next_dump = std::chrono::steady_clock::now() + report_every;
        while (!g_shutdown_requested.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(200));
            if (std::chrono::steady_clock::now() < next_dump)
                continue;
            next_dump += report_every;

            for (size_t i = 0; i < pipelines.size(); ++i) {
                const auto& p = *pipelines[i];
                const auto& sh = *shards[static_cast<size_t>(p.shard)];
                series[i].row(p.symbol, p.shard, p.engine->isLive(), *p.metrics, sh.tid(), sh.cpu(), start_time);
            }

            for (auto& p : pipelines) {
                p->metrics->printSnapshot();
                std::ofstream out(p->symbol + "_metrics.txt");
                if (out)
                    p->metrics->printSnapshot(out);
                else
                    std::cerr << "[Metrics] Failed to open " << p->symbol << "_metrics.txt\n";
            }
        }
    });

    // -------------------------------------------------------------------------
    // Wait for shutdown signal (or the benchmark deadline)
    // -------------------------------------------------------------------------
    if (opt.benchmark_mode)
        std::cout << "Benchmark mode: running for " << opt.benchmark_duration << " seconds..." << std::endl;
    const auto benchmark_deadline = start_time + std::chrono::seconds(opt.benchmark_duration);

    while (!g_shutdown_requested.load(std::memory_order_acquire)) {
        if (opt.benchmark_mode && std::chrono::steady_clock::now() >= benchmark_deadline) {
            g_shutdown_requested.store(true, std::memory_order_release);
            break;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    std::cout << "\nShutdown requested...\n";

    // -------------------------------------------------------------------------
    // Cleanup, in dependency order
    // -------------------------------------------------------------------------
    // 1. Validators first, while the IO context still runs: a validator in the
    //    middle of a REST request needs ioc to finish (or time out) the call.
    validator_service.stop();
    validator_service.join();

    // 2. Shards never block, so they stop within one pass.
    for (auto& s : shards)
        s->stop();
    for (auto& s : shards)
        s->join();

    // 3. Engines: close their queues (later frames are dropped silently).
    for (auto& p : pipelines)
        p->engine->stop();

    // 4. Bootstrap worker. Late REST callbacks only touch the worker object,
    //    which lives until after the IO thread is joined.
    bootstrap_worker.stop();
    bootstrap_worker.join();

    // 5. Close WebSockets and stop the event loop.
    for (auto& p : pipelines)
        p->ws->disconnect();
    work_guard.reset();
    ioc.stop();
    if (io_thread.joinable())
        io_thread.join();

    // 6. Metrics thread (watches g_shutdown_requested).
    if (metrics_thread.joinable())
        metrics_thread.join();

    // -------------------------------------------------------------------------
    // Write final metrics
    // -------------------------------------------------------------------------
    for (auto& p : pipelines) {
        auto s = p->metrics->snapshot();
        double elapsed = std::chrono::duration<double>(
            std::chrono::steady_clock::now() - start_time).count();
        double throughput = s.delta_applied / elapsed;

        std::string filename = p->symbol + "_benchmark.txt";
        std::ofstream out(filename);
        if (out) {
            out << "Symbol: " << p->symbol << "\n"
                << "Shard: " << p->shard << "\n"
                << "Duration: " << elapsed << " seconds\n"
                << "Throughput: " << throughput << " deltas/sec\n"
                << p->metrics->formatSnapshot();
            out.close();
            std::cout << "[" << p->symbol << "] results written to " << filename << "\n";
        }
    }

    std::cout << "Shutdown complete.\n";
    return 0;
}

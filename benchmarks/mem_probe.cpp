// mem_probe: resident memory of a live-configured OrderBook.
//
// Builds the book exactly as orderbook_demo does (OrderBook(0, 0, window),
// then applySnapshot from a recorded REST snapshot), replays the recorded
// stream, and prints VmRSS at each step. No network.
//
//   mem_probe <data_dir> <prefix> <tick_decimals> <qty_decimals> <window>
//   e.g. mem_probe benchmarks/data btcusdt 2 5 10000000

#include "engine/apply_delta.hpp"
#include "engine/delta_parser.hpp"
#include "engine/snapshot_parser.hpp"
#include "orderbook/orderbook.hpp"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

namespace {

long rssKb()
{
    std::ifstream in("/proc/self/status");
    for (std::string line; std::getline(in, line);)
        if (line.rfind("VmRSS:", 0) == 0)
            return std::atol(line.c_str() + 6);
    return -1;
}

std::string readFile(const std::string& path)
{
    std::ifstream in(path, std::ios::binary);
    std::stringstream ss;
    ss << in.rdbuf();
    return ss.str();
}

} // namespace

int main(int argc, char** argv)
{
    if (argc < 6) {
        std::fprintf(stderr, "usage: %s <data_dir> <prefix> <tick_dec> <qty_dec> <window>\n", argv[0]);
        return 1;
    }
    const std::string dir = argv[1], prefix = argv[2];
    const int td = std::atoi(argv[3]), qd = std::atoi(argv[4]);
    const size_t window = std::strtoull(argv[5], nullptr, 10);

    const long rss0 = rssKb();
    OrderBook book(0, 0, window, "PROBE");
    const long rss_ctor = rssKb();

    uint64_t S = 0;
    std::vector<std::pair<int64_t, uint64_t>> bids, asks;
    std::string err;
    if (!parseDepthSnapshot(readFile(dir + "/" + prefix + "_snapshot.json"), td, qd, S, bids, asks, err)) {
        std::fprintf(stderr, "snapshot: %s\n", err.c_str());
        return 1;
    }
    auto t0 = std::chrono::steady_clock::now();
    book.applySnapshot(bids, asks);
    const double first_apply_us = std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - t0).count();
    const long rss_snap = rssKb();

    std::ifstream in(dir + "/" + prefix + "_depth_100ms.jsonl");
    Delta d;
    std::string buf;
    size_t applied = 0;
    for (std::string line; std::getline(in, line);) {
        if (line.empty()) continue;
        fillFrameBuffer(buf, line);
        parseDelta(buf, line.size(), td, qd, d);
        if (d.u <= S) continue;
        applyDelta(d, book);
        S = d.u;
        ++applied;
    }
    const long rss_replay = rssKb();

    // A second snapshot apply (a resync) must not grow memory.
    t0 = std::chrono::steady_clock::now();
    book.applySnapshot(bids, asks);
    const double resync_apply_us = std::chrono::duration<double, std::micro>(std::chrono::steady_clock::now() - t0).count();
    const long rss_resync = rssKb();

    std::printf("%s window=%zu  rss_kb: start=%ld after_ctor=%ld after_snapshot=%ld after_replay(%zu)=%ld after_resync=%ld  book_delta_mb=%.1f  apply_us first=%.0f resync=%.0f\n",
                prefix.c_str(), window, rss0, rss_ctor, rss_snap, applied, rss_replay, rss_resync,
                (rss_resync - rss0) / 1024.0, first_apply_us, resync_apply_us);
    return 0;
}

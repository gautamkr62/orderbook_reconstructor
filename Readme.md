# Order Book Reconstructor

A low-latency, self-validating L2 order-book engine for Binance spot markets,
written in C++17. It rebuilds the price-level book for several symbols from REST
snapshots and the WebSocket diff stream, checks the book against fresh exchange
snapshots while running, and recovers from gaps and outages on its own.

## Results

Measured on a laptop (Intel i5-12450H, Ubuntu, plugged in, performance profile)
over a 5G phone hotspot. Full report:
[docs/results/overnight-2026-12-04.md](docs/results/overnight-2026-12-04.md).

**Live frame-to-book latency**: from the I/O thread holding the decoded
WebSocket frame to the book being updated. TLS, kernel and network time are not
included. 4 symbols on 2 shards:

| Symbol | p50 | p99 | p99.9 | Updates |
|---|---|---|---|---|
| BTCUSDT | 4.2 µs | 21 µs | 36 µs | 84,765 |
| ETHUSDT | 2.6 µs | 12 µs | 20 µs | 84,723 |
| SOLUSDT | 1.2 µs | 3.9 µs | 6.6 µs | 81,266 |
| DOGEUSDT | 1.2 µs | 4.0 µs | 6.1 µs | 71,029 |

BTC is slowest because its messages carry about 6× as many price levels (22 per
message on average in the recorded data, against 3.7 for DOGE).

| | |
|---|---|
| **Correctness** | 945 / 945 live validations against exchange snapshots passed, 0 mismatches |
| **Memory** | 154 MB for 4 symbols, flat over the run. BTC alone: 223 → 90 MB vs the previous design, same p50/p99 |
| **Throughput** | ~1M messages/s per shard on replayed data (engine only, no network) |
| **Thread safety** | 45-minute live ThreadSanitizer run: 0 data races |
| **Threads** | 8 for 4 symbols (previous design: 3 per symbol) |

The hotspot dropped out for part of the run, so the main run has 2.3 hours of
live data. Latency figures only cover time when the books were live.

## How it works

Binance publishes a book as a **REST snapshot** (the whole book at one instant,
with an id) plus a **WebSocket diff stream** (updates with first id `U` and last
id `u`) that starts flowing before the snapshot arrives. The engine joins the two
exactly, keeps applying diffs without missing one, and notices at once if it does.

```
                    Binance WebSocket (one connection per symbol)
                                     │
 ┌───────────────────────────────────▼─────────────────────────────────┐
 │ I/O thread (CPU 2): stamps arrival time, copies the frame into a    │
 │ pooled buffer, pushes it on that symbol's lock-free queue           │
 └───────────────┬──────────────────────────────┬──────────────────────┘
                 │ SPSC queue                   │ SPSC queue
 ┌───────────────▼───────────┐   ┌──────────────▼──────────────────────┐
 │ Shard 0 (CPU 4): BTCUSDT  │   │ Shard 1 (CPU 6): ETH, SOL, DOGE     │
 │ parse → check sequence →  │   │ (polled round-robin)                │
 │ update book → store diff  │   │                                     │
 └───────────────▲───────────┘   └──────────────▲──────────────────────┘
                 │ snapshots via SPSC inbox     │
 ┌───────────────┴──────────────────────────────┴──────────────────────┐
 │ Background threads, CPUs 8–11: REST snapshot worker, validator,     │
 │ metrics, main                                                       │
 └─────────────────────────────────────────────────────────────────────┘
```

**One message:** the I/O thread copies the frame into one of 256 reusable
buffers and pushes a small handle onto a single-producer/single-consumer ring (no
lock, no allocation). The pinned shard thread busy-polls its rings, parses the
frame in place with simdjson (prices become integer ticks), checks that the diff
continues exactly from the previous one (`U == previous u + 1`), and updates the
book: a flat array per side, indexed by price tick, with a two-level bitmap for
best-price search. Only the owning shard writes the book.

**Starting and recovering:** each symbol runs a non-blocking state machine. The
WebSocket connects first and its frames are buffered while the REST snapshot
downloads on the snapshot worker. Frames at or before the snapshot id are
skipped, the first applied frame must bridge it (`U ≤ S+1 ≤ u`), and every later
one must continue exactly. A gap, a dropped frame, 15 s without data, a closed
connection or a validator mismatch triggers a fresh rebuild, retried every 2 s
until it succeeds.

**Validation:** every 30–40 s per symbol, the validator fetches a fresh snapshot,
takes a copy of the live book from its shard, replays the stored diffs onto a
shadow book up to the same sequence number, and compares the two price by price.

Design decisions, trade-offs and known limitations: [architecture.md](architecture.md).

## Setup and run

Tested on Ubuntu (x86-64) with GCC 15. The build also supports macOS; CPU pinning
is Linux-only.

```bash
# 1. Prerequisites: C++17 compiler (GCC 9+ / Clang 10+), CMake 3.15+, Boost headers, OpenSSL
sudo apt update
sudo apt install -y build-essential cmake git libboost-dev libssl-dev

# 2. Get the code (simdjson and GoogleTest are downloaded by CMake on first configure)
git clone https://github.com/gautamkr62/orderbook_reconstructor.git
cd orderbook_reconstructor

# 3. Build
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"

# 4. Test (no network needed): expect "10 tests PASSED"
./build/test_shard

# 5. Run
./build/orderbook_demo                                   # BTCUSDT, ETHUSDT, DOGEUSDT
./build/orderbook_demo BTCUSDT ETHUSDT SOLUSDT           # choose symbols
./build/orderbook_demo --shards "BTCUSDT;ETHUSDT,SOLUSDT,DOGEUSDT"   # ';' separates shards
./build/orderbook_demo --benchmark 3600 --shards "BTCUSDT;ETHUSDT,SOLUSDT,DOGEUSDT"
```

It prints a metrics snapshot per symbol every 60 s. Press **Ctrl+C** to stop; it
shuts down cleanly and writes `<SYMBOL>_metrics.txt`, `<SYMBOL>_timeseries.csv`
(one row per interval) and, with `--benchmark`, `<SYMBOL>_benchmark.txt` (whole-run
summary) to the current directory. A healthy start logs `WebSocket connected`
then `success. final lastAppliedSeq=...` for each symbol, after which validation
counts start to rise.

**CPU layout.** Threads are pinned for a 12-thread Intel hybrid CPU: I/O on CPU 2,
shards on 4 and 6 (hyperthread siblings 3, 5, 7 left idle), background work on
8–11. On another machine run `lscpu -e` and pass one CPU per physical core with
`--shard-cores` (the I/O and background CPUs are constants at the top of
[src/main.cpp](src/main.cpp)). If pinning or real-time priority fails, the engine
prints `Failed to ...` and keeps running with less stable latency; real-time
scheduling needs `CAP_SYS_NICE`, root, or an `rtprio` limit.

| Option | Meaning |
|---|---|
| `--shards "A;B,C"` | Symbol-to-shard assignment |
| `--shard-cores 4,6` | CPU for each shard |
| `--max-msgs-per-turn N` | Frames per symbol per shard pass (default 8) |
| `--benchmark [SECONDS]` | Stop after SECONDS (default 60), write results |
| `--report-interval SECONDS` | Metrics and CSV period (default 60) |
| `--no-validator` | Run without the background validator |
| `--stage-timing` | Also record queue wait and processing time (off by default) |

If a symbol stays "not live" and logs `Retrying in 2000 ms`, there is no route to
Binance (some regions block it) or the connection is unstable; the engine goes
live once the network recovers.

## Benchmarks

```bash
./build/bench_latency benchmarks/data 50                 # replay latency per stage
./build/bench_throughput benchmarks/data 15              # messages/s per shard
./build/mem_probe benchmarks/data btcusdt 2 5 10000000   # book memory per step
scripts/overnight_benchmark.sh [BASELINE_BINARY] [MAIN_HOURS]   # the full run behind the results above
```

`benchmarks/data` holds recorded BTCUSDT and DOGEUSDT streams and snapshots. The
overnight script runs the offline benchmarks, a live A/B against an older build,
a long multi-symbol run and a ThreadSanitizer run (build with
`-DCMAKE_BUILD_TYPE=TSan` into `build-tsan/`), then writes `results.md` into
`runs/`. Use a stable connection: USB tethering or Ethernet beats a phone hotspot.

## Limitations

- L2 only (price → quantity), not individual orders.
- The validator can only check levels within the 5,000-level REST snapshot.
- Latency is frame-to-book; TLS and network time are not included.
- The history buffer still takes a mutex shared by the shard and the validator, so
  there is no lock on the book, but the whole path is not lock-free.
- The older unit tests in `tests/` predate the current book code and are not
  built; `test_shard` is the maintained suite.

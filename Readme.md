# Order Book Reconstructor

A low-latency, self-validating L2 order-book engine for Binance spot markets,
written in C++20. It rebuilds the full price-level book for several symbols from
REST snapshots and the WebSocket diff stream, proves the book correct against
fresh exchange snapshots while running, and recovers from gaps and outages on
its own.

- [Results](#results)
- [How it works (high level)](#how-it-works-high-level)
- [Setup and run, step by step](#setup-and-run-step-by-step)
- [Command-line options](#command-line-options)
- [Output files](#output-files)
- [Tests and benchmarks](#tests-and-benchmarks)
- [Reproduce the benchmark results](#reproduce-the-benchmark-results)
- [Troubleshooting](#troubleshooting)
- [Limitations](#limitations)

## Results

Measured over one night on a laptop (Intel i5-12450H, Ubuntu, performance power
profile, plugged in) connected to Binance through a 5G phone hotspot. Full report:
[docs/results/overnight-2026-12-04.md](docs/results/overnight-2026-12-04.md).

**Live frame-to-book latency** (from the I/O thread holding the decoded
WebSocket frame to the book being updated on the shard; TLS, kernel and network
time are not included), 4 symbols on 2 shards:

| Symbol | p50 | p99 | p99.9 | Updates |
|---|---|---|---|---|
| BTCUSDT | 4.2 µs | 21 µs | 36 µs | 84,765 |
| ETHUSDT | 2.6 µs | 12 µs | 20 µs | 84,723 |
| SOLUSDT | 1.2 µs | 3.9 µs | 6.6 µs | 81,266 |
| DOGEUSDT | 1.2 µs | 4.0 µs | 6.1 µs | 71,029 |

BTC is the slowest because its messages carry about 6× as many price levels
(22 per message on average in the recorded data, against 3.7 for DOGE).

| | |
|---|---|
| **Correctness** | 945 / 945 live validations against exchange snapshots passed, 0 mismatches |
| **Recovery** | Detected a long network outage and went live again automatically, no restart |
| **Thread safety** | 45-minute live ThreadSanitizer run: 0 data races |
| **Memory** | 154 MB for 4 symbols, flat over the run. BTC alone: 223 → 90 MB vs the previous design, with the same p50/p99 |
| **Throughput** | ~1M messages/s per shard on replayed data (engine only, no network) |
| **Threads** | 8 for 4 symbols (previous design: 3 per symbol) |

The hotspot dropped out for part of the night, so the main run has 2.3 hours of
live data rather than 6. The latency figures come only from time when the books
were live.

## How it works (high level)

### The problem

Binance publishes an order book as two separate things:

- a **REST snapshot**: the whole book at one instant, tagged with an id
  (`lastUpdateId`);
- a **WebSocket diff stream**: small updates (`U` = first id, `u` = last id)
  that start flowing *before* you have the snapshot.

The engine has to splice the two together exactly, keep applying diffs without
missing one, and notice immediately if it does.

### The pipeline

```
                    Binance WebSocket (one connection per symbol)
                                     │
                                     ▼
 ┌─────────────────────────────────────────────────────────────────────┐
 │ I/O thread (CPU 2): Boost.Asio / Beast                              │
 │   stamps the arrival time, copies the frame into a pooled buffer,   │
 │   pushes it on that symbol's lock-free queue                        │
 └───────────────┬──────────────────────────────┬──────────────────────┘
                 │ SPSC queue                   │ SPSC queue
                 ▼                              ▼
 ┌───────────────────────────┐   ┌─────────────────────────────────────┐
 │ Shard 0 (CPU 4)           │   │ Shard 1 (CPU 6)                     │
 │   BTCUSDT                 │   │   ETHUSDT, SOLUSDT, DOGEUSDT       │
 │ parse → check sequence →  │   │   (polled round-robin)              │
 │ update book → store diff  │   │                                     │
 └─────────────▲─────────────┘   └───────────────▲─────────────────────┘
               │ results via SPSC inbox          │
 ┌─────────────┴─────────────────────────────────┴─────────────────────┐
 │ Background threads on CPUs 8–11 (normal priority)                   │
 │   REST snapshot worker   fetches + parses snapshots for all symbols │
 │   Validator service      checks books against fresh snapshots       │
 │   Metrics, main          counters, CSV files, startup and shutdown  │
 └─────────────────────────────────────────────────────────────────────┘
```

### What happens to one message

1. **Arrive.** Beast decrypts the frame and hands it to the I/O thread, which
   records the arrival time.
2. **Hand off.** The frame is copied into one of 256 reusable 32 KB buffers and
   a small 48-byte handle is pushed on a lock-free single-producer /
   single-consumer ring. The shard returns empty buffers through a second ring,
   so no memory is allocated per message.
3. **Pick up.** The pinned shard thread busy-polls its symbols' rings and takes
   at most 8 messages per symbol per pass, so one busy symbol cannot starve
   another.
4. **Parse.** simdjson reads the frame in place; prices and quantities become
   integer ticks (fixed point, no floating point).
5. **Check the sequence.** The diff must continue exactly from the previous one
   (`U == previous u + 1`). Any gap or lost frame triggers a rebuild.
6. **Update the book.** Each side is a flat array indexed by price tick. A
   two-level bitmap finds the best price with a couple of bit instructions. Only
   the owning shard ever writes the book.
7. **Record.** The diff goes into a history ring (used by the validator) and the
   latency from step 1 to step 6 goes into a histogram.

### Starting up and recovering

Every symbol runs a small state machine; the shard thread never blocks on the
network:

```
Init → FetchInfo → Connecting → AwaitSnapshot → Draining → Live
                                                            │ gap, dropped frame, 15 s without
                       Backoff ◄── any failure ◄────────────┘ data, connection closed, bad frame,
                          │                                    or a validator mismatch
                          └──► reconnect and start again
```

- The WebSocket connects first and its frames are buffered while the REST
  snapshot downloads on the snapshot worker thread.
- Frames at or before the snapshot id are skipped, the first applied frame must
  bridge it (`U ≤ S+1 ≤ u`), and every later frame must continue exactly.
- Each attempt carries an epoch number, so a late reply from an earlier attempt
  is discarded instead of being applied to the new book.
- After a failure the engine waits 2 s and tries again, for as long as it takes.

### Proving the book is right

The validator thread regularly (every 30–40 s per symbol) does this:

1. Fetch a fresh REST snapshot (5,000 levels).
2. Ask the owning shard for a copy of the live book (taken between two messages,
   about 100–200 µs for BTC).
3. Replay the stored diffs from the snapshot to the copy's sequence number on a
   separate shadow book.
4. Compare the two books price by price.

A real difference triggers a resync; if the check cannot be completed (for
example the REST call fails) it is counted as *aborted*, not as a mismatch.

### Why it is built this way

| Decision | Reason |
|---|---|
| A few pinned, busy-polling shard threads instead of one thread per symbol | Thread count and context switches stay fixed as symbols are added; each hot thread has a physical core and a warm cache |
| Lock-free SPSC rings and a buffer pool | No lock, no allocation and no waiting between the I/O thread and a shard |
| Flat tick-indexed array plus bitmaps instead of `std::map` | An update is an array write; no tree walking or pointer chasing |
| Lazily mapped book memory, pre-faulted around the price | Memory stays small (BTC book 156 → 72 MB) without a page fault landing on the hot path |
| Everything slow (REST, validation, metrics) on separate cores | It can never delay or share a core with a shard |

More detail, trade-offs and known limitations: [architecture.md](architecture.md).

## Setup and run, step by step

Tested on Ubuntu Linux (x86-64) with GCC 15. The build also supports macOS; the
CPU pinning described below is Linux-only.

### 1. Install the prerequisites

```bash
sudo apt update
sudo apt install -y build-essential cmake git libboost-dev libssl-dev
```

You need: a C++20 compiler (GCC 11+ or Clang 14+), CMake 3.15+, the Boost
headers (Asio and Beast) and OpenSSL with its development headers. simdjson and
GoogleTest are downloaded by CMake during the build, so the first configure
needs internet access.

### 2. Get the code

```bash
git clone https://github.com/gautamkr62/orderbook_reconstructor.git
cd orderbook_reconstructor
git checkout symbol-sharding   # until the sharded version is merged into main
```

### 3. Build

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"
```

This produces, in `build/`: `orderbook_demo` (the engine), `test_shard` (tests),
`bench_latency`, `bench_throughput`, `mem_probe` and `capture_depth`.

### 4. Run the tests (no network needed)

```bash
./build/test_shard
```

Expect `[  PASSED  ] 10 tests.`

### 5. Run the engine

```bash
# Default symbols (BTCUSDT, ETHUSDT, DOGEUSDT): BTC on its own shard, the others on a second
./build/orderbook_demo

# Choose symbols
./build/orderbook_demo BTCUSDT ETHUSDT SOLUSDT

# Choose exactly which symbols share a shard (';' separates shards)
./build/orderbook_demo --shards "BTCUSDT;ETHUSDT,SOLUSDT,DOGEUSDT"

# A timed run: stops after 3600 s and writes final results
./build/orderbook_demo --benchmark 3600 --shards "BTCUSDT;ETHUSDT,SOLUSDT,DOGEUSDT"
```

It prints a metrics snapshot per symbol every 60 s. Press **Ctrl+C** to stop; it
shuts down cleanly (validator, shards, engines, REST worker, WebSocket
connections, I/O, metrics) and writes the final files.

A healthy start looks like: each symbol logs `WebSocket connected`, then
`success. final lastAppliedSeq=...`, and then `Validation passed` counts start
to rise in the periodic snapshot.

### 6. Match the CPU layout to your machine

The code pins threads for a 12-thread Intel hybrid CPU (i5-12450H): the I/O
thread on CPU 2, shards on CPUs 4 and 6 (their hyperthread siblings 3, 5 and 7
are left idle), and background work on CPUs 8–11. On a different CPU:

```bash
lscpu -e                                   # list CPUs, cores and hyperthread siblings
./build/orderbook_demo --shard-cores 2,4   # pick one CPU per shard
```

Pick one CPU per physical core and leave its hyperthread sibling idle. The I/O
core (CPU 2) and background cores (8–11) are constants at the top of
[src/main.cpp](src/main.cpp). If pinning or real-time priority fails, the program
prints `Failed to ...` and keeps running, with less stable latency (see
Troubleshooting).

For the cleanest numbers, run plugged in with the performance power profile
(`powerprofilesctl set performance`) and close other heavy programs.

## Command-line options

| Option | Meaning |
|---|---|
| `SYMBOL ...` | Symbols to follow (default: BTCUSDT ETHUSDT DOGEUSDT) |
| `--shards "A;B,C"` | Symbol-to-shard assignment (`;` separates shards, `,` separates symbols) |
| `--shard-cores 4,6` | CPU for each shard |
| `--max-msgs-per-turn N` | Frames handled per symbol before the shard moves on (default 8) |
| `--benchmark [SECONDS]` | Stop after SECONDS (default 60) and write results; skips latency samples during a warm-up |
| `--report-interval SECONDS` | Metrics snapshot and CSV row period (default 60) |
| `--no-validator` | Run without the background validator |
| `--stage-timing` | Also record queue wait and processing time (one extra clock read per message; off by default) |

## Output files

Written to the directory you run the program from:

| File | Contents |
|---|---|
| `<SYMBOL>_metrics.txt` | Latest metrics snapshot, rewritten every report interval |
| `<SYMBOL>_timeseries.csv` | One row per interval: latency percentiles, counters, memory, resyncs, validations |
| `<SYMBOL>_benchmark.txt` | Final whole-run summary, written at shutdown |

The latency percentiles in these files are frame-to-book; counters cover
validation outcomes (passed / mismatch / aborted / skipped), resyncs by reason,
bootstrap failures, dropped frames and pool fallbacks.

## Tests and benchmarks

```bash
./build/test_shard                                   # 10 engine/shard tests, no network
./build/bench_latency benchmarks/data 50             # replay latency per stage, recorded data
./build/bench_throughput benchmarks/data 15          # messages/s per shard, 1-8 symbols
./build/mem_probe benchmarks/data btcusdt 2 5 10000000   # book memory at each step
```

`benchmarks/data` holds recorded BTCUSDT and DOGEUSDT streams and snapshots. To
record your own:

```bash
./build/capture_depth BTCUSDT 60 benchmarks/data
curl -s "https://api.binance.com/api/v3/depth?symbol=BTCUSDT&limit=5000" > benchmarks/data/btcusdt_snapshot.json
```

(fetch the snapshot while the capture is running, so its id falls inside the
captured stream).

A ThreadSanitizer build:

```bash
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=TSan
cmake --build build-tsan -j"$(nproc)"
TSAN_OPTIONS="halt_on_error=0" ./build-tsan/orderbook_demo --benchmark 600
```

## Reproduce the benchmark results

```bash
scripts/overnight_benchmark.sh [BASELINE_BINARY] [MAIN_HOURS]
```

Runs, in order: the unit tests, offline replay latency, throughput and memory
benchmarks; a live A/B against `BASELINE_BINARY` (an older build, optional);
validator-off and stage-timing runs; a long multi-symbol run (default 6 h); and a
45-minute ThreadSanitizer run. A network probe runs throughout so outages can be
told apart from engine behaviour, and `scripts/make_results.py` turns the output
directory (`runs/overnight-…`) into `results.md`. Shorten the phases with
`AB_SECS`, `EXTRA_SECS`, `MAIN_SECS` and `TSAN_SECS` for a quick trial. Use a
stable connection (USB tethering or Ethernet beats Wi-Fi or a phone hotspot).

## Troubleshooting

| Symptom | Likely cause and fix |
|---|---|
| CMake cannot find Boost or OpenSSL | Install `libboost-dev` and `libssl-dev` (step 1) |
| First configure fails while fetching simdjson or GoogleTest | It needs internet access once; check your connection and retry |
| `Failed to pin to CPU N` | That CPU does not exist on your machine. Pass valid CPUs with `--shard-cores` (and adjust the I/O and background CPUs in `src/main.cpp`) |
| `Failed to set real-time priority` | Real-time scheduling needs `CAP_SYS_NICE`, root, or an `rtprio` limit in `/etc/security/limits.conf`. The engine still runs without it, but with less stable latency |
| A symbol stays "not live" and logs `Retrying in 2000 ms` | No route to Binance (some regions block `api.binance.com` / `stream.binance.com:9443`) or an unstable connection; the engine keeps retrying and goes live when the network recovers |
| Latency numbers are higher or noisier than the table above | Battery or power-saving profile, other heavy programs, a different CPU, or unpinned threads |

## Limitations

- L2 only (price → quantity), not individual orders.
- The validator can only check levels within the 5,000-level REST snapshot.
- Latency is frame-to-book: TLS and network time are not included.
- The history buffer still takes a mutex shared between the shard and the
  validator, so "no lock on the book" is accurate but "fully lock-free" is not.
- The older unit tests in `tests/` predate the current book code and are not
  built; `test_shard` is the maintained suite.

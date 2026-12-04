# Order Book Reconstructor

A low-latency, self-validating L2 order-book engine for Binance spot markets,
written in C++20. It rebuilds the full price-level book for several symbols from
REST snapshots and the WebSocket diff stream, proves it correct against fresh
exchange snapshots while running, and recovers from gaps and outages on its own.

## Results

Measured over one night on a laptop (Intel i5-12450H, Ubuntu, performance power
profile, plugged in) connected to Binance through a 5G phone hotspot. Full report:
[docs/results/overnight-2026-12-04.md](docs/results/overnight-2026-12-04.md).

**Live receive-to-book latency** (frame received by the IO thread → book
updated; network excluded), 4 symbols on 2 shards:

| Symbol | p50 | p99 | p99.9 | Updates |
|---|---|---|---|---|
| BTCUSDT | 4.2 µs | 21 µs | 36 µs | 84,765 |
| ETHUSDT | 2.6 µs | 12 µs | 20 µs | 84,723 |
| SOLUSDT | 1.2 µs | 3.9 µs | 6.6 µs | 81,266 |
| DOGEUSDT | 1.2 µs | 4.0 µs | 6.1 µs | 71,029 |

| | |
|---|---|
| **Correctness** | 945 / 945 live validations against exchange snapshots passed, 0 mismatches |
| **Recovery** | Survived a 3 h 38 min network outage and went live again automatically, no restart |
| **Thread safety** | 45-minute live ThreadSanitizer run: 0 data races |
| **Memory** | 154 MB for 4 symbols, flat over the run. BTC alone: 223 → 90 MB vs the previous design, same latency |
| **Worst case** | BTC max 75 µs in the A/B, vs 7.3 ms for the previous design |
| **Throughput** | ~1M messages/s per shard on replayed data (engine only, no network) |
| **Threads** | 8 for 4 symbols (previous design: 3 per symbol) |

The hotspot dropped out for part of the night, so the main run has 2.3 hours of
live data rather than 6. The latency figures come only from time when the books
were live.

## How it works

```
Binance WS ─► IO thread (CPU 2) ─► SPSC queue per symbol ─► Shard 0 (CPU 4): BTCUSDT
                                                       └──► Shard 1 (CPU 6): ETHUSDT, SOLUSDT, DOGEUSDT
Binance REST ─► snapshot worker ─► SPSC inbox ──────────────┘
Validator service: freeze live book → fresh snapshot → replay history → compare
```

- **Sharded engine.** A few pinned, busy-polling shard threads each own one or
  more symbols. Heavy symbols can be isolated (`--shards`); thread count does not
  grow with symbols.
- **Allocation-free hot path.** Frames travel in reused 32 KB pool buffers
  through lock-free single-producer/single-consumer queues and are parsed in
  place with simdjson and fixed-point price parsing.
- **Tick-indexed book.** Each side is a contiguous array indexed by price tick,
  with a two-level bitmap for best-price search. Memory is mapped lazily and the
  pages around the best price are pre-faulted when a snapshot is applied.
- **Nonblocking bootstrap.** Each symbol runs a state machine; REST work happens
  on a separate worker, so a slow snapshot never stalls a shard. Binance's
  `U`/`u` sequence rules decide when the book goes live; any gap, dropped frame
  or 15 s stall triggers a resync.
- **Validator.** Regularly freezes a copy of the live book, rebuilds it
  independently from a fresh REST snapshot plus recorded deltas, and compares
  them by price.

Design decisions, trade-offs and known limitations are in
[architecture.md](architecture.md).

## Build

Requires a C++20 compiler (GCC 11+ or Clang 14+), CMake 3.15+, Boost (Asio,
Beast) and OpenSSL. simdjson and GoogleTest are fetched by CMake.

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j"$(nproc)"

# ThreadSanitizer build (optional)
cmake -S . -B build-tsan -DCMAKE_BUILD_TYPE=TSan
cmake --build build-tsan -j"$(nproc)"
```

## Run

```bash
# One symbol
./build/orderbook_demo BTCUSDT

# Several symbols on two shards: BTC alone, the rest together
./build/orderbook_demo --shards "BTCUSDT;ETHUSDT,SOLUSDT,DOGEUSDT"

# Timed benchmark run (seconds); writes <SYMBOL>_benchmark.txt and per-minute CSVs
./build/orderbook_demo --benchmark 3600 --shards "BTCUSDT;ETHUSDT,SOLUSDT,DOGEUSDT"
```

| Option | Meaning |
|---|---|
| `--shards "A;B,C"` | Symbol-to-shard assignment (`;` separates shards) |
| `--shard-cores 4,6` | CPU for each shard |
| `--max-msgs-per-turn N` | Frames handled per symbol before the shard moves on (default 8) |
| `--benchmark SECONDS` | Run for a fixed time, then write results |
| `--report-interval SECONDS` | How often metrics are printed and written to CSV |
| `--no-validator` | Disable the validator |
| `--stage-timing` | Also record queue-wait and processing time separately |

Ctrl+C shuts down cleanly in order: validator, shards, engines, REST worker,
WebSocket connections, IO, metrics.

CPU placement in `src/main.cpp` assumes a 12-thread Intel hybrid CPU (IO on
CPU 2, shards on 4 and 6, background work on 8–11). Adjust `--shard-cores` and
the IO core for other machines.

## Tests and benchmarks

```bash
./build/test_shard                                   # 10 engine/shard tests, no network
./build/bench_latency benchmarks/data 50             # replay latency per stage
./build/bench_throughput benchmarks/data 15          # messages/s per shard
./build/mem_probe benchmarks/data btcusdt 2 5 10000000
```

Reproduce the full overnight benchmark (offline benchmarks, live A/B against a
baseline binary, validator cost, a long multi-symbol run and a ThreadSanitizer
run; results written to `runs/…/results.md`):

```bash
scripts/overnight_benchmark.sh [BASELINE_BINARY] [MAIN_HOURS]
```

## Limitations

- L2 only (price → quantity), not individual orders.
- The validator can only check levels within the 5,000-level REST snapshot.
- Latency is receive-to-book: TLS and network time are not included.
- The older unit tests in `tests/` predate the current book code and are not
  built; `test_shard` is the maintained suite.

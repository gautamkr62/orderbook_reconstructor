# Architecture and design decisions

This document describes how the order-book reconstructor is built today (branch
`symbol-sharding`) and why each design choice was made. Measured numbers come
from the overnight run in
[docs/results/overnight-2026-12-04.md](docs/results/overnight-2026-12-04.md)
(i5-12450H laptop, Ubuntu, Binance over a 5G phone hotspot).

---

## 1. Goal and constraints

Maintain a correct L2 (price → quantity) book for several Binance spot symbols
from a REST snapshot plus the `@depth@100ms` WebSocket diff stream, with:

- **Low and predictable latency** from receiving a frame to the book being
  updated (receive-to-book), at p99 and p99.9, not just p50.
- **Provable correctness**: the live book is regularly compared against an
  independent reconstruction from a fresh exchange snapshot.
- **Unattended recovery** from gaps, dropped frames, stalls and network
  outages, without restarting the process.
- **Isolation**: a slow or resyncing symbol must not delay another.

---

## 2. Threads and CPU placement

```
                        Binance WebSocket (one TLS connection per symbol)
                                         │
                                         ▼
 CPU 2   ┌──────────────── IO thread (Boost.Asio, SCHED_RR 20) ────────────────┐
         │  per frame: stamp rx_time, copy into a pool buffer, push to the      │
         │  owning symbol's LiveQueue. Never touches a book.                    │
         └───────┬──────────────────────┬──────────────────────┬───────────────┘
                 │ SPSC LiveQueue       │                      │
                 ▼                      ▼                      ▼
 CPU 4   ┌── Shard 0 (SCHED_FIFO) ──┐   CPU 6   ┌── Shard 1 (SCHED_FIFO) ──────────┐
         │  SymbolEngine BTCUSDT    │           │  SymbolEngine ETHUSDT, SOLUSDT,  │
         │  (book, history, state)  │           │  DOGEUSDT, polled round-robin    │
         └──────────────────────────┘           └──────────────────────────────────┘
                 ▲   ▲ SPSC inbox (bootstrap results)      ▲
 CPUs 8-11       │   └──────── REST snapshot worker ───────┘   (one thread, async REST + parse)
 (normal prio)   └──────────── Validator service ─────────────  (one thread, all symbols)
                               Metrics thread (CSV, once per interval), main thread
```

| Thread | CPU | Priority | Job |
|---|---|---|---|
| IO | 2 | `SCHED_RR` 20 | All WebSocket connections; copies frames into queues |
| Shard *n* | 4, 6 (`--shard-cores`) | `SCHED_FIFO` | Owns its symbols' books; parse, sequence check, apply, history |
| REST snapshot worker | 8–11 | normal | exchangeInfo and depth snapshots for every symbol, parsed off the shards |
| Validator service | 8–11 | normal | One validation cycle at a time, per symbol on its own interval |
| Metrics | 8–11 | normal | Reads counters and histograms, writes CSV and summaries |
| Main | 8–11 | normal | Startup, signals, ordered shutdown |

The process runs **8 threads for 4 symbols**. The previous design used three
threads per symbol (engine, validator, metrics), so 12 for 4 and growing.

**Why this placement.** The i5-12450H has P-cores as hyperthread pairs
(0,1)(2,3)(4,5)(6,7) and E-cores 8–11. The IO thread and each shard get a
physical P-core to themselves: their hyperthread siblings (3, 5, 7) are left
empty so nothing shares their L1/L2 cache or execution units. CPUs 0–1 are left
to the OS, desktop and interrupts. Everything that is not on the latency path
is restricted to the E-cores at normal priority, so it can never preempt or
share a core with a shard.

---

## 3. Symbol sharding

**Decision:** a fixed number of pinned shard threads, each owning one or more
symbols, instead of one engine thread per symbol.

- A `Shard` ([shard.hpp](include/engine/shard.hpp)) busy-polls its
  `SymbolEngine`s round-robin, handling at most `--max-msgs-per-turn` (8)
  frames per engine per turn so a burst on one symbol cannot starve another.
  Every 4,096 passes it calls each engine's `onTick()` for time-based work
  (stall detection, timeouts, backoff).
- Assignment is configurable: `--shards "BTCUSDT;ETHUSDT,SOLUSDT,DOGEUSDT"`
  (`;` separates shards). BTC carries the most levels per message, so it gets a
  shard of its own; the lighter symbols share one.
- Exceptions are caught per engine, so a bad symbol resyncs instead of taking
  down its shard.

**Why.** Thread count and context switches no longer grow with symbols; each
hot thread has a whole core and a warm cache; a heavy symbol can be isolated by
configuration. Busy polling costs one core per shard but removes wake-up
latency, which for 10 messages per second per symbol would otherwise dominate.

**Trade-off.** Symbols on one shard share its time. A slow neighbour can delay a
frame by at most one turn (≤ 8 messages); this was tested by stalling one
engine on purpose and checking that the others kept going.

---

## 4. Frame path: from socket to book without allocation

```
TLS decrypt ─► beast::flat_buffer ──memcpy──► pool buffer ─► LiveQueue ─► shard: parse in place, apply
              (per connection)               (32 KB, reused)  (SPSC)            │
                                ◄── FreeBufferQueue (SPSC, shard → IO) ◄────────┘ buffer returned
```

| Piece | Where | Notes |
|---|---|---|
| Frame copy and `rx_time` stamp | `SymbolEngine::onFrame` in [symbol_engine.cpp](src/engine/symbol_engine.cpp) | Runs on the IO thread; the latency clock starts here |
| `LiveQueue` | `SpscRingQueue<QueuedDelta, 8192>` in [symbol_engine.hpp](include/engine/symbol_engine.hpp) | A slot is a 48-byte handle (buffer, length, timestamp), not the frame |
| Frame pool | `FreeBufferQueue`, 256 × 32 KB for BTC/ETH, 64 for smaller symbols | Buffers circulate between the two queues forever |
| Parse | [delta_parser.cpp](src/engine/delta_parser.cpp) | simdjson on the padded pool buffer, fixed-point price/qty parsing into ticks |
| Queue implementation | [spscringqueue.hpp](include/engine/spscringqueue.hpp) | Power-of-two ring, release/acquire hand-off, producer and consumer counters on separate cache lines, cached copies of the other side's counter |

**Why SPSC queues and a pool.** Each queue has exactly one producer and one
consumer, so a release store and an acquire load are enough: no lock, no CAS,
no waiting in either direction. Returning buffers through a second SPSC queue
keeps both directions lock-free. Without the pool, every frame would be a
`malloc` on the IO thread and a `free` on a shard, which is the allocator's
cross-thread slow path and a source of page faults in p99.

**Edge cases.**
- *Pool empty* (e.g. a long snapshot wait): the IO thread allocates a fresh
  buffer, counted as a *pool fallback*; it joins the pool when returned.
- *Queue full*: `tryPushOrKeep` fails without consuming the buffer, the frame
  is counted as dropped, and the engine resyncs. One lost delta makes the book
  wrong, so a rebuild is the only correct recovery.
- *Resync*: queued frames are drained and their buffers recycled, never freed.

---

## 5. Bootstrap and resync: a nonblocking state machine

Each `SymbolEngine` moves through:

```
Init ─► FetchInfo ─► Connecting ─► AwaitSnapshot ─► Draining ─► Live
          │  ▲          │               │              │         │
          ▼  │          ▼               ▼              ▼         ▼  gap / dropped frames /
       InfoBackoff    Closing ◄──── (any failure) ◄────┘     stall / close / validator / bad frame
                        │
                        ▼
                     Backoff ─► Connecting
```

- **The shard never blocks.** REST requests (exchangeInfo, depth snapshot) are
  submitted to the REST snapshot worker, which fetches and parses them and
  posts the result into the engine's SPSC inbox. The shard picks it up on a
  later pass. A symbol waiting 70 s for a snapshot costs its shard neighbours
  nothing.
- **Epoch tags.** Every bootstrap attempt has an epoch number; results from an
  older attempt are discarded. The inbox is drained in every state, so stale
  results cannot fill it.
- **Binance sequencing.** Frames are buffered while the snapshot (with
  `lastUpdateId` *S*) is fetched. Then frames with `u ≤ S` are skipped, the
  first applied frame must bridge (`U ≤ S+1 ≤ u`), and every later frame must
  continue exactly (`U == previous u + 1`). Anything else is a gap and starts a
  resync.
- **Stall detection.** No frame for 15 s while live → resync. This is what
  caught the overnight outage.
- **Timeouts.** Connect 5 s, REST 70 s, drain 5 s, graceful close 5 s then a
  forced close; after a failure, retry after 2 s.

**Measured.** During the overnight run the hotspot was down for 3 h 38 min.
Each engine detected the stall, retried bootstrap about 6,540 times, and went
live within a minute of the network returning, without a restart and with no
validation mismatch afterwards.

**Known limitation.** The retry delay is a constant 2 s. Capped exponential
backoff with jitter would be gentler on the exchange during long outages.

---

## 6. The book: tick-indexed window with bitmaps

[side_book.hpp](include/orderbook/side_book.hpp),
[orderbook.cpp](src/orderbook/orderbook.cpp)

- **Prices become integer ticks** (fixed-point parsing, no floating point). Each
  side is a contiguous vector of levels indexed by `tick − base`, so an update
  is an array write: no tree, no hashing, no pointer chasing.
- **Two-level bitmap.** One bit per tick marks active levels, and a summary bit
  per 64-bit word marks non-empty words. Finding the next best price after a
  level empties is a couple of `ctz`/`clz` instructions, even across large
  empty ranges.
- **Window sizes:** BTC 10M ticks, ETH 2M, others 1M.
- **Depth band.** Only levels within 50% of the best price are tracked
  (`MAX_DEPTH_RATIO`). Updates outside the band are ignored, but only for
  levels the book does not already hold: an existing level is always updated or
  removed, so a level never gets stuck after the price moves. (A version that
  filtered existing levels too caused real validation mismatches on DOGE and
  SOL; this rule fixed them.)
- **Window placement.** On a snapshot the window is centred over the whole depth
  band with slack on both sides, so normal price movement never forces a
  recentre. An earlier version recentred during live updates and caused an
  11 ms stall.

### Memory: lazily mapped pages, pre-faulted where they are used

- Windows of 1 MB or more are allocated with `mmap` through
  [zeroed_allocator.hpp](include/orderbook/zeroed_allocator.hpp): the kernel
  provides zero pages lazily, so only the pages that hold levels use RAM.
  `MADV_HUGEPAGE` is requested for them.
- **Pre-faulting.** A first touch of a huge page costs about 170 µs, which
  showed up as a p99 spike in the first seconds after a snapshot. The pages
  covering the depth band are therefore touched once while the snapshot is
  applied, outside the measured path.
- **Result.** BTC's book went from 156 MB to about 72 MB, and process memory for
  BTC alone from 223 MB to 90 MB in the live A/B, with no p99 regression. All
  four symbols run in 154 MB, flat over the run.

---

## 7. Correctness: the validator

[validator.cpp](src/engine/validator.cpp), [shadow_book.cpp](src/engine/shadow_book.cpp)

One validation cycle:

1. **Freeze.** Ask the owning shard for a copy of the live book's active levels.
   The shard checks an atomic flag between messages and serves the request in
   about 100–200 µs; the book itself is never locked.
2. **Fetch** a fresh REST depth snapshot (5,000 levels).
3. **Replay.** Build a shadow book from the snapshot and replay the deltas from
   the history buffer up to the freeze point.
4. **Compare** shadow and frozen live book by price, within the overlap of the
   snapshot's depth and the depth band.

Every cycle has exactly one outcome: **passed**, **mismatch** (a real
difference, which triggers a resync), **aborted** (REST, freeze or history
unavailable; an infrastructure problem, not a correctness one) or **skipped**
(engine not live). Intervals: 40 s for BTC/ETH, 30 s for the others.

**Why one validator thread for all symbols.** Validation is rare and slow
(network bound). One thread on the E-cores, one cycle at a time, keeps REST
usage within Binance's rate limits and keeps cache pressure away from the
shards.

**Measured.** 945 of 945 completed comparisons passed, 0 mismatches, over
2.3 live hours across four symbols.

**Limitation.** Only levels inside the 5,000-level snapshot can be checked;
deeper levels are outside what REST can prove.

---

## 8. History buffer

[diff_history_buffer.cpp](src/engine/diff_history_buffer.cpp) keeps parsed
deltas (not raw JSON) in a bounded ring for replay: no re-parsing, fixed memory.
If a cycle needs history that has been overwritten, it is aborted rather than
reported as a mismatch.

**Known limitation.** The buffer is guarded by a mutex shared by the shard's
`push` and the validator's `getRange`. `getRange` copies from the newest end to
keep the lock short, and the measured p99 shows no spike at validation time,
but the hot path is "no lock on the book", not fully lock-free. A seqlock would
remove it.

---

## 9. Measurement

[metrics.hpp](include/utils/metrics.hpp)

- **What is timed:** receive-to-book only, from `rx_time` (the IO thread has the
  decoded frame) to the book being updated on the shard. TLS, kernel and the
  network are outside the measurement by design.
- **Log-linear histogram** for the whole run in fixed memory (about 3% bucket
  error), so p99.9 and max are exact enough over hours, not just over a recent
  window.
- **Excluded samples:** the warmup at start, and a 5 s settle window after every
  (re)connect so bootstrap backlog does not count as live latency. Excluded
  samples are counted, not hidden.
- **Cost on the hot path:** two `steady_clock` reads (vDSO, about 20 ns each)
  and a histogram increment by the shard, its single writer. All formatting and
  file writes happen on the metrics thread. Per-stage timing
  (`--stage-timing`) is off by default.

---

## 10. Testing

- `test_shard` (GoogleTest, 10 tests): book matches a reference replay, two
  symbols share a shard without interference, a slow snapshot does not stall a
  neighbour, forced resync and sequence gaps recover without touching the
  neighbour, queue overflow forces a resync, freeze is declined quickly when not
  live, failed snapshots are retried, shutdown is prompt, and no per-message
  stall. Uses fake feeds and snapshot providers, no network. Clean under
  ThreadSanitizer.
- A 45-minute live run of a ThreadSanitizer build: 0 data-race reports.
- Benchmarks on recorded data: `bench_latency` (per-stage replay latency),
  `bench_throughput` (messages per second per shard), `mem_probe` (book memory).
- The older unit tests in `tests/` predate the current book code and are not
  built.

---

## 11. Results summary

| | Result |
|---|---|
| Receive-to-book p50 / p99 / p99.9 (live) | BTC 4.2 / 21 / 36 µs; ETH 2.6 / 12 / 20 µs; SOL and DOGE 1.2 / 4 / 6–7 µs |
| A/B vs previous design (BTC alone) | same latency (4.0 / 20 vs 4.2 / 20 µs p50 / p99), memory 223 → 90 MB, worst spike 7.3 ms → 75 µs |
| Throughput (replayed data) | about 1M messages/s per shard |
| Correctness | 945 / 945 validations passed, 0 mismatches |
| Recovery | 3 h 38 min outage, recovered automatically |
| Threads | 8 for 4 symbols |

Reproduce with `scripts/overnight_benchmark.sh` (see the README).

---

## 12. What I would do next

- Capped exponential backoff with jitter for bootstrap retries.
- Seqlock for the history buffer, making the whole hot path lock-free.
- A LIFO frame pool, so the IO thread reuses a buffer that is still in cache.
- Tests for connection drops while live, forced-close escalation and late REST
  results; port the older unit tests to the current book.
- Investigate why `--stage-timing` adds far more than its clock read costs.

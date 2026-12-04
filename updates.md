# Pending updates

> **Status (2026-12-04, branch `symbol-sharding`):**
> 1. **Done.** Main, the REST worker, validator service and metrics are restricted to CPUs 8–11 at normal priority (`pinToBackground` in `src/main.cpp`); IO on CPU 2, shards on 4 and 6, siblings 3/5/7 empty.
> 2. **Done.** `SpscRingQueue::tryPushOrKeep` keeps the buffer when the queue is full, and `SymbolEngine::flushQueue` recycles every drained buffer.
> 3. **Partly done.** `getRange` now copies from the newest end to shorten the lock; overnight per-minute BTC p99 stayed flat (~19–21 µs) with validation running. The mutex remains; a seqlock is listed under "What I would do next" in `architecture.md`.
>
> The sections below are the original notes, kept for reference.

Changes to make on the Linux machine (target: Intel i5-12450H).

---

## 1. Keep non-critical threads off the hot cores

### Problem

Only two kinds of thread are pinned today ([src/main.cpp](src/main.cpp)):

| Thread | Where | Core / priority |
|---|---|---|
| IO | `main.cpp:214` | CPU 2, `SCHED_RR` 20 |
| Engine (per symbol) | `main.cpp:254` | CPU 4 / 6 / 8, `SCHED_FIFO` 80 |
| Validator (per symbol) | `main.cpp:295` | **not pinned**, normal priority |
| Metrics (per symbol) | `main.cpp:316` | **not pinned**, normal priority |
| Main | — | **not pinned** |

The validator and metrics threads inherit main's default affinity, which is all 12
CPUs. The kernel can therefore place them on the hyperthread sibling of a hot
core (CPU 3, 5 or 7). That sibling shares the physical core, its L1/L2 cache and
its execution units with the IO or engine thread.

The validator is the main concern. It parses a 10,000-level REST snapshot and
sorts and compares it, which can evict the engine's book data from cache and
raise engine p99.

The engine itself is not preempted, because it runs at `SCHED_FIFO` 80 and the
others are normal priority. The harm comes from sharing the core, not from being
scheduled out.

### Fix

Restrict main, validator and metrics (and the future background REST bootstrap
thread) to a **set** of non-hot CPUs: P-core 0 plus the E-cores. Keep them at
normal priority (`SCHED_OTHER`).

Add a helper next to `pinAndPrioritize` in `src/main.cpp`:

```cpp
// Restrict the calling thread to the "background" CPUs: never the IO/engine
// cores or their hyperthread siblings. Normal priority (SCHED_OTHER).
void pinToBackgroundCores(const std::string& who) {
#if defined(__linux__)
    static constexpr int kBackgroundCpus[] = {0, 1, 8, 9, 10, 11};
    cpu_set_t set;
    CPU_ZERO(&set);
    for (int c : kBackgroundCpus) CPU_SET(c, &set);
    if (pthread_setaffinity_np(pthread_self(), sizeof(set), &set) != 0)
        std::cerr << "[" << who << "] Failed to set background affinity\n";
#elif defined(__APPLE__)
    // No affinity API; ask for a low QoS class so macOS prefers E-cores.
    pthread_set_qos_class_self_np(QOS_CLASS_UTILITY, 0);
#else
    (void)who;
#endif
}
```

Call it:

- at the top of the validator thread lambda (`main.cpp:295`):
  `pinToBackgroundCores("Validator " + p->symbol);`
- at the top of the metrics thread lambda (`main.cpp:316`):
  `pinToBackgroundCores("Metrics " + p->symbol);`
- in `main()` **after** the IO and engine threads have been started, for main
  itself. If you call it earlier, threads created afterwards inherit main's mask.
  That is harmless for the self-pinning threads, but keep the order explicit
  anyway.

### Steps on the Linux machine

1. **Check the CPU numbering first.** The CPU lists above assume the usual
   12450H layout. Check it with:
   ```bash
   lscpu -e=CPU,CORE,MAXMHZ
   ```
   Expected:
   - CPUs 0–7 are P-cores, in sibling pairs (0/1, 2/3, 4/5, 6/7), max ~4400 MHz.
   - CPUs 8–11 are E-cores, one per core, max ~3300 MHz.

   If the layout differs, adjust `kBackgroundCpus`, the IO core and `engine_cores[]`.
2. **Change `engine_cores[]` from `{4, 6, 8}` to `{4, 6}`.** CPU 8 is an E-core,
   so a third symbol's engine would run slower. Until sharding exists, this limits
   the program to 2 symbols on this machine.
3. **Check where each thread runs:**
   ```bash
   ps -L -o tid,psr,cls,rtprio,comm -p <PID>     # PSR = CPU the thread is on
   taskset -cp <TID>                             # affinity mask of one thread
   ```
   Expected:
   - IO on CPU 2.
   - Engines on CPUs 4 and 6.
   - Validator, metrics and main only ever on CPUs 0, 1 and 8–11.

   Name the threads with `pthread_setname_np` so they are easy to identify.
4. **Measure the effect:**
   - Run before and after the change with the same symbol and duration.
   - Compare engine **p99 / p99.9** E2E. The p50 is unlikely to move.
   - Expect any gain to show up as fewer and smaller p99 spikes around validator
     runs.

### Layout after the change (i5-12450H)

| CPUs | Threads |
|---|---|
| 0–1 (P-core 0) | OS, interrupts, main, plus the background set |
| 2 (P-core 1) | IO, pinned; CPU 3 left idle |
| 4 (P-core 2) | Engine #1 (BTC); CPU 5 left idle |
| 6 (P-core 3) | Engine #2; CPU 7 left idle |
| 8–11 (E-cores) | Validator, metrics, future REST-bootstrap thread, floating within this set |

### Optional, production-style

Also keep the kernel's own work off the hot cores:

- **Kernel boot parameters:** `isolcpus=2-7 nohz_full=2-7 rcu_nocbs=2-7`. The OS
  then stops scheduling anything else on CPUs 2–7.
- **Network interrupts:** steer the NIC IRQs onto CPUs 0–1:
  - set `/proc/irq/<n>/smp_affinity_list`;
  - stop `irqbalance`.

---

## 2. Stop losing pool buffers (FreeBuffers leak)

### Problem

256 frame buffers (32 KB each) are created once at engine start
(`reconciler.cpp:170`). They circulate:

```
IO --LiveQueue--> engine --FreeBuffers--> IO
```

In two cases a buffer is **destroyed instead of returned**, so the pool slowly
shrinks. The IO thread then falls back to allocating a new 32 KB buffer per
frame (`fillFrameBuffer`), which is exactly the hot-path allocation the pool
exists to avoid.

| Case | Where | Why the buffer is lost |
|---|---|---|
| LiveQueue full | IO callback, `reconciler.cpp:218` | `tryPush(T value)` takes the item **by value**. On failure the item is destroyed when the function returns, freeing the buffer |
| Bootstrap drain fails | `reconciler.cpp:512`, `queue_.clear()` | `clear()` pops every queued frame into a temporary and destroys it, instead of recycling the buffers |

Both cases happen exactly when the system is already under stress (overload,
resync), so the pool shrinks when it is needed most.

### Fix

1. **Queue-full case (IO thread).** The IO thread cannot push into
   `free_buffers_`: that queue is SPSC and the engine is its only producer.
   Instead:
   - Add a reference overload to `SpscRingQueue` that moves only on success:
     ```cpp
     bool tryPush(T& value) noexcept;   // on failure `value` is left untouched
     ```
   - In the IO callback, on failure keep the buffer in an IO-thread-only spare:
     ```cpp
     std::string io_spare_buf_;   // IO thread only

     // in the callback:
     if (!io_spare_buf_.empty() || io_spare_buf_.capacity()) item.buf = std::move(io_spare_buf_);
     else free_buffers_.tryPop(item.buf);
     ...
     if (!queue_.tryPush(item)) {              // reference overload
         io_spare_buf_ = std::move(item.buf);  // reuse for the next frame
         ...
     }
     ```
2. **Drain-failure case (engine thread).** Replace `queue_.clear()` with a loop
   that recycles:
   ```cpp
   QueuedDelta m;
   while (queue_.tryPop(m)) recycleBuffer(m);
   ```
   This is safe while the IO thread is still pushing: popping is the consumer
   side, which is the engine's role anyway.

### Verify

- Add a counter for "IO thread had to allocate a buffer" (pool empty in the
  callback) and print it with the metrics.
- Run the stress test (MEASUREMENT_GUIDE E5) past the point where the queue
  fills, then let the load drop:
  - Before the fix, the allocation counter keeps rising afterwards.
  - After the fix, it stays flat once the burst is over.

---

## 3. DiffHistoryBuffer takes a mutex on every message

### Problem

`DiffHistoryBuffer::push` (`diff_history_buffer.cpp:54`) runs on the engine
thread for every applied message and does `std::lock_guard<std::mutex>`. The
validator thread takes the same mutex in `getRange()` while it copies a range
out.

- Usually uncontended: about 20 ns per message.
- During a validation, `getRange` holds the lock while it copies up to
  thousands of deltas. The engine's next `push` waits behind it. That is a
  latency spike on the hot path every 30–40 s.

The live **book** is lock-free (single writer plus freeze handshake), but the
hot path as a whole is not. The resume should say "no lock on the live book",
**not** "lock-free hot path", until this is fixed.

### Options (in order of effort)

1. **Measure first.**
   - Time `history_.push` separately (two `steady_clock::now()` calls) and
     record its p99 / max.
   - If p99/max stay flat during validation cycles, the lock is harmless.
     Document it and move on.
2. **Shorten the critical section.**
   - Under the lock, `getRange` should only read the entry indices and level
     offsets.
   - Copy the levels **after** releasing it, then re-check under the lock that
     the oldest retained entry has not moved past the range. If it has, retry
     or skip that validation.
3. **Make it lock-free with a seqlock.**
   - Single writer (engine), single reader (validator).
   - The engine bumps a version counter before and after each push.
   - The validator copies without locking and retries if the version changed,
     or if the range was overwritten while copying.
   - The engine never waits.

### Verify

Compare engine E2E p99 / max during validation cycles before and after. Look at
the latency printed right after a `[Validator] ... validation cycle` log line.


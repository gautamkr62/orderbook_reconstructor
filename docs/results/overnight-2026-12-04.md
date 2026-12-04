# Overnight benchmark results

> **Notes added when this file was published (not generated):**
> - Code under test: commit `fb79a57`. The "uncommitted changes" in the header were untracked files (notes, perf data), not source edits.
> - The phone hotspot was down 03:41–07:19, so the 6 h main run has 2.33 h of live data; the outage shows up as one `stall` resync per symbol.
> - The A/B latency difference (old 4.22 / 20.2 µs vs new 4.02 / 20.0 µs p50 / p99) is within noise: the sharded design matches the old latency at 60% less memory, it does not beat it. The generated "Cut receive-to-book latency" line below should not be used, and the "3-thread system" line describes the pre-sharding design.
> - `--stage-timing` adds a second clock read and two extra histograms per message; BTC p50 rose from ~3.5 to 7.1 µs with it on, which is not yet explained. The stage split is shown for completeness only.
> - Network-probe outage counts include the 30 s probe's own timeouts; latency excludes the network by construction.

Every number below is read from the files in this directory by `scripts/make_results.py`.

## Machine and settings
```
date: Fri 04 Dec 2026 12:19:59 AM IST
commit: fb79a578095b327ea3237a0232fb249f7dae5555 9 uncommitted changes
Linux <host> 7.0.0-30-generic #30-Ubuntu SMP PREEMPT_DYNAMIC Fri Jul 31 18:22:54 UTC 2026 x86_64 GNU/Linux
CPU(s):                                  12
Model name:                              12th Gen Intel(R) Core(TM) i5-12450H
CPU(s) scaling MHz:                      48%
CPU max MHz:                             4400.0000
CPU min MHz:                             400.0000
CPU CORE    MAXMHZ
  0    0 4400.0000
  1    0 4400.0000
  2    1 4400.0000
  3    1 4400.0000
  4    2 4400.0000
  5    2 4400.0000
  6    3 4400.0000
  7    3 4400.0000
  8    4 3300.0000
  9    5 3300.0000
 10    6 3300.0000
 11    7 3300.0000
governor: powersave
epp: performance
power profile: performance
battery: Full
thp: always [madvise] never
               total        used        free      shared  buff/cache   available
Mem:            14Gi       4.0Gi       8.0Gi       490Mi       3.8Gi        10Gi
Swap:          7.7Gi       1.3Gi       6.4Gi
```

**Network:** 981 probes (every 30 s), 457 failed (46.6%), 20 outage episodes  
(latency is receive-to-book and excludes the network; outages show up as resyncs/aborted validations)

## Offline (recorded data, no network)

- Unit tests (`test_shard`): PASSED
- Book memory (`mem_probe`):
```
btcusdt window=10000000  rss_kb: start=3832 after_ctor=3868 after_snapshot=77916 after_replay(558)=77936 after_resync=77936  book_delta_mb=72.4  apply_us first=7081 resync=364
dogeusdt window=1000000  rss_kb: start=3828 after_ctor=3964 after_snapshot=7284 after_replay(361)=7284 after_resync=7284  book_delta_mb=3.4  apply_us first=250 resync=31
```
- Throughput, one shard (`bench_throughput`):
```
bench_throughput: BTCUSDT @depth@100ms, 538 frames/symbol (22 levels/msg avg), 15 reps, one shard
  symbols | shard msgs/s (median) | feeder msgs/s | processing p50/p99/p99.9/max us | E2E p50/p99/p99.9/max us (saturated: includes queue backlog)
        1 |               1031139 |       2305569 |   0.58 /   4.93 /  12.93 /   15.97 |   239.6 /   299.0 /   299.0 /   302.6
        2 |               1084384 |       2791354 |   0.57 /   5.95 /  12.93 /   16.12 |   495.6 /   614.4 /   614.4 /   613.3
        4 |               1004291 |       2827245 |   0.63 /   6.08 /  18.18 /   26.61 |  1196.0 /  1556.5 /  1589.2 /  1596.2
        8 |                952144 |       2495903 |   0.68 /   5.70 /  18.18 /   24.89 |  2588.7 /  3506.2 /  3506.2 /  3565.9
```
- Replay latency (`bench_latency`, median of 3, fresh book):
```
BTCUSDT @depth@100ms   apply  warm p50/p99/p99.9/max=161/1939/5582/9591 ns  cold p50/p99/p99.9/max=1142/6300/11306/11306 ns
BTCUSDT @depth@100ms   TOTAL  warm p50/p99/p99.9/max=517/4556/12725/17696 ns  cold p50/p99/p99.9/max=3946/11206/23260/23260 ns
BTCUSDT @depth         apply  warm p50/p99/p99.9/max=1011/6041/7982/8408 ns  cold p50/p99/p99.9/max=3727/14360/14360/14360 ns
BTCUSDT @depth         TOTAL  warm p50/p99/p99.9/max=2805/16621/19375/20513 ns  cold p50/p99/p99.9/max=8624/30356/30356/30356 ns
DOGEUSDT @depth@100ms  apply  warm p50/p99/p99.9/max=24/127/186/894 ns  cold p50/p99/p99.9/max=531/1213/1387/1387 ns
DOGEUSDT @depth@100ms  TOTAL  warm p50/p99/p99.9/max=173/768/1074/2986 ns  cold p50/p99/p99.9/max=2522/4526/8219/8219 ns
DOGEUSDT @depth        apply  warm p50/p99/p99.9/max=42/228/288/405 ns  cold p50/p99/p99.9/max=747/1930/1930/1930 ns
DOGEUSDT @depth        TOTAL  warm p50/p99/p99.9/max=276/1355/1985/4038 ns  cold p50/p99/p99.9/max=3184/6076/6076/6076 ns
```
- Replay latency (`bench_latency`, median of 3, warmed book):
```
BTCUSDT @depth@100ms   apply  warm p50/p99/p99.9/max=156/1840/5319/14658 ns  cold p50/p99/p99.9/max=1187/6409/11991/11991 ns
BTCUSDT @depth@100ms   TOTAL  warm p50/p99/p99.9/max=505/4372/12330/15915 ns  cold p50/p99/p99.9/max=3953/12107/24859/24859 ns
BTCUSDT @depth         apply  warm p50/p99/p99.9/max=1009/5969/7369/8078 ns  cold p50/p99/p99.9/max=3524/13825/13825/13825 ns
BTCUSDT @depth         TOTAL  warm p50/p99/p99.9/max=2806/16766/18463/21381 ns  cold p50/p99/p99.9/max=8520/29129/29129/29129 ns
DOGEUSDT @depth@100ms  apply  warm p50/p99/p99.9/max=24/124/168/1156 ns  cold p50/p99/p99.9/max=471/1190/1612/1612 ns
DOGEUSDT @depth@100ms  TOTAL  warm p50/p99/p99.9/max=172/766/1070/4175 ns  cold p50/p99/p99.9/max=2545/4463/5065/5065 ns
DOGEUSDT @depth        apply  warm p50/p99/p99.9/max=45/243/362/432 ns  cold p50/p99/p99.9/max=648/1535/1535/1535 ns
DOGEUSDT @depth        TOTAL  warm p50/p99/p99.9/max=288/1456/2034/3716 ns  cold p50/p99/p99.9/max=3222/5343/5343/5343 ns
```

## Live A/B: BTCUSDT alone, old vs new (interleaved, 15 min each)

| Run | Code | E2E p50 / p99 / p99.9 / max | Deltas | Peak RSS |
|---|---|---|---|---|
| ab1_old | old | 4.29 / 20.22 / 30.46 / 134.8 µs (n=8,340) | 8940 | 223 MB |
| ab2_new | new | 4.54 / 20.74 / 35.33 / 75.0 µs (n=8,378) | 8978 | 90 MB |
| ab3_old | old | 4.16 / 20.22 / 32.00 / 7315.8 µs (n=8,337) | 8937 | 223 MB |
| ab4_new | new | 3.49 / 19.20 / 31.49 / 64.9 µs (n=8,384) | 8984 | 91 MB |

**Median of the two runs each:** old 4.22 / 20.22 / 31.23 µs, new 4.02 / 19.97 / 33.41 µs (p50 / p99 / p99.9)

## Validator cost and stage split (new code, BTCUSDT alone, 15 min each)

- Validator off: E2E 3.49 / 19.71 / 28.42 / 81.0 µs (n=8,379)
- Validator on (A/B new median): E2E 4.02 / 19.97 / 33.41 / 70.0 µs
- With stage timing: E2E 7.10 / 25.86 / 41.47 / 291.6 µs (n=8,380)
  - queue wait 0.73 / 5.31 / 13.18 / 45.8 µs (n=8,380)
  - processing 6.21 / 23.81 / 36.35 / 290.5 µs (n=8,380)

## Main run: BTCUSDT (shard 0) + ETHUSDT, SOLUSDT, DOGEUSDT (shard 1)

| Symbol | Live hours (of run) | Deltas | E2E p50 / p99 / p99.9 / max | Validations passed / mismatch / aborted / skipped | Success rate | Resyncs (reasons) | Dropped frames | Pool fallbacks |
|---|---|---|---|---|---|---|---|---|
| BTCUSDT | 2.33 (of 6.00) | 84,765 | 4.16 / 21.25 / 36.35 / 280.2 µs (n=84,116) | 203 / 0 / 1 / 0 | 100.0% | 1 (gap=0, dropped=0, stall=1, closed=0, validator=0, bad_frame=0) | 0 | 0 |
| ETHUSDT | 2.33 (of 6.00) | 84,723 | 2.59 / 12.42 / 19.71 / 52.3 µs (n=84,071) | 203 / 0 / 0 / 0 | 100.0% | 1 (gap=0, dropped=0, stall=1, closed=0, validator=0, bad_frame=0) | 0 | 0 |
| SOLUSDT | 2.33 (of 6.00) | 81,266 | 1.20 / 3.94 / 6.59 / 42.1 µs (n=80,623) | 270 / 0 / 0 / 0 | 100.0% | 1 (gap=0, dropped=0, stall=1, closed=0, validator=0, bad_frame=0) | 0 | 0 |
| DOGEUSDT | 2.33 (of 6.00) | 71,029 | 1.20 / 4.00 / 6.08 / 91.8 µs (n=70,454) | 269 / 0 / 1 / 0 | 100.0% | 1 (gap=0, dropped=0, stall=1, closed=0, validator=0, bad_frame=0) | 0 | 14 |
- BTCUSDT offline (not live) during 03:41-07:19; 6540 bootstrap attempts failed, recovered automatically without restart
- ETHUSDT offline (not live) during 03:41-07:19; 6541 bootstrap attempts failed, recovered automatically without restart
- SOLUSDT offline (not live) during 03:41-07:19; 6541 bootstrap attempts failed, recovered automatically without restart
- DOGEUSDT offline (not live) during 03:41-07:19; 6540 bootstrap attempts failed, recovered automatically without restart

**Memory (process RSS):** after 10 min 150 MB, end 154 MB, peak 154 MB; threads 8
**BTCUSDT per-minute p99:** median 19.20 µs over 140 minutes; clean minutes (no resync) 139: median 19.20 µs
**Shard 0 minor page faults:** 478 at first row, 625 at end (+147 over the run; lazily mapped book pages)

**Network during the run:** 981 probes (every 30 s), 457 failed (46.6%), 20 outage episodes

## ThreadSanitizer (live, 45 min)
- Data-race warnings: 0
- Clean shutdown: yes

## Resume lines (filled from the numbers above; rounded conservatively)

```latex
\item Engineered a 3-thread system (I/O, reconciliation, validation) reconstructing L2 OB from Binance REST snapshots \& WS diff streams
\item Ensured correctness via U/u-sequenced snapshot bootstrap, gap-triggered resync \& a freeze-replay-compare shadow book validator
\item Cut receive-to-book latency 4.2/20$\rightarrow$4.0/20\,$\mu$s (p50/p99) via allocation-free hot path, fixed-point parsing \& O(active) bitmap
\item Sustained a 2.3-hour live run with 945 validations (100.0\% passed), 4 auto-recoveries; BTC p99.9 36\,$\mu$s
```

Check each line against the tables before using it; the generator does not judge whether a number is good.

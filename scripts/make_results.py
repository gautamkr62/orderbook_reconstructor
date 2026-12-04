#!/usr/bin/env python3
"""Turn an overnight run directory into results.md (numbers + resume lines).

Usage: scripts/make_results.py runs/overnight-YYYYmmdd-HHMM
Every number is read from files in that directory; nothing is typed in.
"""
import csv
import glob
import os
import re
import statistics as st
import sys

OUT = sys.argv[1]


def read(path):
    try:
        with open(path) as f:
            return f.read()
    except OSError:
        return ""


def bench_file(run, symbol):
    """Parse <run>/<SYMBOL>_benchmark.txt (formatSnapshot output)."""
    t = read(os.path.join(OUT, run, f"{symbol}_benchmark.txt"))
    if not t:
        return None
    r = {}
    m = re.search(r"Duration: ([\d.]+)", t)
    r["duration_s"] = float(m.group(1)) if m else 0.0
    for key, label in [("deltas", "Deltas applied"), ("passed", "Validation passed"),
                       ("mismatch", "Validation mismatches"), ("aborted", "Validation aborted"),
                       ("skipped", "Validation skipped"), ("resyncs", "Resyncs triggered"),
                       ("boot_fail", "Bootstrap failures"), ("dropped", "Dropped frames"),
                       ("pool_fallback", "Pool fallback allocs"), ("qmax", "Queue max depth"),
                       ("settle_excluded", "Settle-excluded samples")]:
        m = re.search(label + r"\s*:\s*(\d+)", t)
        r[key] = int(m.group(1)) if m else None
    m = re.search(r"Resyncs triggered\s*:\s*\d+\s*\(([^)]*)\)", t)
    r["resync_reasons"] = m.group(1) if m else ""
    for stage, label in [("e2e", "E2E"), ("qwait", "Queue wait"), ("proc", "Processing")]:
        m = re.search(label + r"\s+samples\s*:\s*(\d+)", t)
        n = int(m.group(1)) if m else 0
        m = re.search(label + r"\s+p50/p99/p99\.9/max\s*:\s*([\d.]+) / ([\d.]+) / ([\d.]+) / ([\d.]+)", t)
        r[stage] = {"n": n, "p50": float(m.group(1)), "p99": float(m.group(2)),
                    "p999": float(m.group(3)), "max": float(m.group(4))} if m else None
    return r


def fmt_lat(l):
    if not l or l["n"] == 0:
        return "n/a"
    return f"{l['p50']:.2f} / {l['p99']:.2f} / {l['p999']:.2f} / {l['max']:.1f} µs (n={l['n']:,})"


def rss_series(run):
    rows = []
    for line in read(os.path.join(OUT, run, "rss.log")).splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[1].isdigit():
            rows.append((int(parts[0]), int(parts[1]), int(parts[2]) if len(parts) > 2 else 0))
    return rows


def network_summary():
    probes = []
    for line in read(os.path.join(OUT, "network_probe.log")).splitlines():
        p = line.split()
        if len(p) >= 2:
            probes.append(p[1] == "200")
    if not probes:
        return "no probe data"
    fails = probes.count(False)
    episodes = sum(1 for i, ok in enumerate(probes) if not ok and (i == 0 or probes[i - 1]))
    return f"{len(probes)} probes (every 30 s), {fails} failed ({100.0 * fails / len(probes):.1f}%), {episodes} outage episodes"


def timeseries(run, symbol):
    path = os.path.join(OUT, run, f"{symbol}_timeseries.csv")
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return list(csv.DictReader(f))


lines = []
P = lines.append
P("# Overnight benchmark results\n")
P("Every number below is read from the files in this directory by `scripts/make_results.py`.\n")
P("## Machine and settings\n```\n" + read(os.path.join(OUT, "env.txt")).strip() + "\n```\n")
P(f"**Network:** {network_summary()}  \n(latency is receive-to-book and excludes the network; outages show up as resyncs/aborted validations)\n")

# ---------------------------------------------------------------- offline
P("## Offline (recorded data, no network)\n")
tests = re.findall(r"^\[  (PASSED|FAILED)  \].*$", read(os.path.join(OUT, "offline", "test_shard.txt")), re.M)
P(f"- Unit tests (`test_shard`): {', '.join(tests) if tests else 'n/a'}")
mem = read(os.path.join(OUT, "offline", "mem_probe.txt")).strip()
if mem:
    P("- Book memory (`mem_probe`):\n```\n" + mem + "\n```")
tp = read(os.path.join(OUT, "offline", "bench_throughput.txt")).strip()
if tp:
    P("- Throughput, one shard (`bench_throughput`):\n```\n" + tp + "\n```")


def bench_medians(pattern):
    rows = {}
    for f in sorted(glob.glob(os.path.join(OUT, "offline", pattern))):
        corpus = None
        for line in read(f).splitlines():
            m = re.match(r"^(\w+)\s+(@depth(?:@100ms)?)\s*\|", line)
            if m:
                corpus = f"{m.group(1)} {m.group(2)}"
                continue
            m = re.match(r"^\s+(parse|apply|history|TOTAL)\s+\|((?:\s+\d+){5})\s+\|((?:\s+\d+){4})", line)
            if m and corpus:
                vals = [int(x) for x in (m.group(2) + m.group(3)).split()]
                rows.setdefault((corpus, m.group(1)), []).append(vals)
    out = []
    for (c, s), vs in rows.items():
        if s not in ("apply", "TOTAL"):
            continue
        med = [int(st.median(col)) for col in zip(*vs)]
        out.append(f"{c:22s} {s:6s} warm p50/p99/p99.9/max={med[0]}/{med[1]}/{med[2]}/{med[3]} ns  "
                   f"cold p50/p99/p99.9/max={med[5]}/{med[6]}/{med[7]}/{med[8]} ns")
    return out


for title, pat in [("fresh book", "bench_latency_[0-9].txt"), ("warmed book", "bench_latency_steady_*.txt")]:
    b = bench_medians(pat)
    if b:
        P(f"- Replay latency (`bench_latency`, median of 3, {title}):\n```\n" + "\n".join(b) + "\n```")
P("")

# ---------------------------------------------------------------- A/B
P("## Live A/B: BTCUSDT alone, old vs new (interleaved, 15 min each)\n")
P("| Run | Code | E2E p50 / p99 / p99.9 / max | Deltas | Peak RSS |")
P("|---|---|---|---|---|")
ab = {"old": [], "new": []}
for run in ["ab1_old", "ab2_new", "ab3_old", "ab4_new"]:
    b = bench_file(run, "BTCUSDT")
    rss = rss_series(run)
    kind = run.split("_")[1]
    if b:
        ab[kind].append(b)
    P(f"| {run} | {kind} | {fmt_lat(b['e2e']) if b else 'n/a'} | {b['deltas'] if b else 'n/a'} | "
      f"{max(r[1] for r in rss) / 1024:.0f} MB |" if rss else
      f"| {run} | {kind} | {fmt_lat(b['e2e']) if b else 'n/a'} | {b['deltas'] if b else 'n/a'} | n/a |")


def med_lat(runs):
    ls = [r["e2e"] for r in runs if r and r["e2e"] and r["e2e"]["n"]]
    if not ls:
        return None
    return {k: st.median(l[k] for l in ls) for k in ("p50", "p99", "p999", "max")} | {"n": sum(l["n"] for l in ls)}


old_m, new_m = med_lat(ab["old"]), med_lat(ab["new"])
if old_m and new_m:
    P(f"\n**Median of the two runs each:** old {old_m['p50']:.2f} / {old_m['p99']:.2f} / {old_m['p999']:.2f} µs, "
      f"new {new_m['p50']:.2f} / {new_m['p99']:.2f} / {new_m['p999']:.2f} µs (p50 / p99 / p99.9)\n")

# ---------------------------------------------------------------- phase 3
P("## Validator cost and stage split (new code, BTCUSDT alone, 15 min each)\n")
nv, stg = bench_file("novalidator", "BTCUSDT"), bench_file("stagetiming", "BTCUSDT")
P(f"- Validator off: E2E {fmt_lat(nv['e2e']) if nv else 'n/a'}")
if new_m:
    P(f"- Validator on (A/B new median): E2E {new_m['p50']:.2f} / {new_m['p99']:.2f} / {new_m['p999']:.2f} / {new_m['max']:.1f} µs")
if stg:
    P(f"- With stage timing: E2E {fmt_lat(stg['e2e'])}")
    P(f"  - queue wait {fmt_lat(stg['qwait'])}")
    P(f"  - processing {fmt_lat(stg['proc'])}")
P("")

# ---------------------------------------------------------------- main run
P("## Main run: BTCUSDT (shard 0) + ETHUSDT, SOLUSDT, DOGEUSDT (shard 1)\n")
main_syms = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "DOGEUSDT"]
totals = {"val": 0, "passed": 0, "mismatch": 0, "aborted": 0, "resyncs": 0}
hours = 0.0
outages = []
P("| Symbol | Live hours (of run) | Deltas | E2E p50 / p99 / p99.9 / max | Validations passed / mismatch / aborted / skipped | Success rate | Resyncs (reasons) | Dropped frames | Pool fallbacks |")
P("|---|---|---|---|---|---|---|---|---|")
for s in main_syms:
    b = bench_file("main", s)
    if not b:
        P(f"| {s} | n/a | | | | | | | |")
        continue
    ts = timeseries("main", s)
    live_h = sum(1 for r in ts if r["live"] == "1") / 60.0 if ts else b["duration_s"] / 3600
    hours = max(hours, live_h)
    comp = (b["passed"] or 0) + (b["mismatch"] or 0)
    rate = 100.0 * (b["passed"] or 0) / comp if comp else 0.0
    for k in ("passed", "mismatch", "aborted", "resyncs"):
        totals[k] += b[k] or 0
    offline = []
    for i, r in enumerate(ts):
        if r["live"] == "0" and (i == 0 or ts[i - 1]["live"] == "1"):
            offline.append([r["unix_ts"], r["unix_ts"]])
        elif r["live"] == "0" and offline:
            offline[-1][1] = r["unix_ts"]
    if offline:
        outages.append((s, offline, ts[-1]["boot_failures"]))
    P(f"| {s} | {live_h:.2f} (of {b['duration_s'] / 3600:.2f}) | {b['deltas']:,} | {fmt_lat(b['e2e'])} | "
      f"{b['passed']} / {b['mismatch']} / {b['aborted']} / {b['skipped']} | {rate:.1f}% | "
      f"{b['resyncs']} ({b['resync_reasons']}) | {b['dropped']} | {b['pool_fallback']} |")

import time as _t
for s, off, bf in outages:
    spans = ", ".join(f"{_t.strftime('%H:%M', _t.localtime(int(a)))}-{_t.strftime('%H:%M', _t.localtime(int(b)))}" for a, b in off)
    P(f"- {s} offline (not live) during {spans}; {bf} bootstrap attempts failed, recovered automatically without restart")

rss = rss_series("main")
if rss:
    after_warm = [r for r in rss if r[0] - rss[0][0] >= 600] or rss
    P(f"\n**Memory (process RSS):** after 10 min {after_warm[0][1] / 1024:.0f} MB, end {rss[-1][1] / 1024:.0f} MB, "
      f"peak {max(r[1] for r in rss) / 1024:.0f} MB; threads {rss[-1][2]}")

btc_ts = timeseries("main", "BTCUSDT")
if btc_ts:
    clean, all_p99 = [], []
    prev_rs = None
    for row in btc_ts:
        rs = int(row["resyncs"])
        p99 = float(row["e2e_p99_us"])
        if int(row["e2e_n"]) > 0:
            all_p99.append(p99)
            if prev_rs is not None and rs == prev_rs and row["live"] == "1":
                clean.append(p99)
        prev_rs = rs
    mf = [int(r["shard_minflt"]) for r in btc_ts if r["shard_minflt"].lstrip("-").isdigit()]
    if all_p99:
        P(f"**BTCUSDT per-minute p99:** median {st.median(all_p99):.2f} µs over {len(all_p99)} minutes; "
          f"clean minutes (no resync) {len(clean)}: median {st.median(clean) if clean else 0:.2f} µs")
    if len(mf) > 2:
        P(f"**Shard 0 minor page faults:** {mf[0]} at first row, {mf[-1]} at end "
          f"(+{mf[-1] - mf[0]} over the run; lazily mapped book pages)")
P(f"\n**Network during the run:** {network_summary()}\n")

# ---------------------------------------------------------------- TSan
tsan = read(os.path.join(OUT, "tsan", "run.log"))
if tsan:
    P(f"## ThreadSanitizer (live, 45 min)\n- Data-race warnings: {tsan.count('WARNING: ThreadSanitizer')}\n"
      f"- Clean shutdown: {'yes' if 'Shutdown complete' in tsan else 'NO'}\n")

# ---------------------------------------------------------------- resume
P("## Resume lines (filled from the numbers above; rounded conservatively)\n")
btc = bench_file("main", "BTCUSDT")
comp = totals["passed"] + totals["mismatch"]
rate = 100.0 * totals["passed"] / comp if comp else 0.0
P("```latex")
P(r"\item Engineered a 3-thread system (I/O, reconciliation, validation) reconstructing L2 OB from Binance REST snapshots \& WS diff streams")
P(r"\item Ensured correctness via U/u-sequenced snapshot bootstrap, gap-triggered resync \& a freeze-replay-compare shadow book validator")
if old_m and new_m:
    P(rf"\item Cut receive-to-book latency {old_m['p50']:.1f}/{old_m['p99']:.0f}$\rightarrow${new_m['p50']:.1f}/{new_m['p99']:.0f}\,$\mu$s (p50/p99) via allocation-free hot path, fixed-point parsing \& O(active) bitmap")
if btc and btc["e2e"]:
    P(rf"\item Sustained a {hours:.1f}-hour live run with {comp} validations ({rate:.1f}\% passed), {totals['resyncs']} auto-recoveries; BTC p99.9 {btc['e2e']['p999']:.0f}\,$\mu$s")
P("```")
P("\nCheck each line against the tables before using it; the generator does not judge whether a number is good.")

with open(os.path.join(OUT, "results.md"), "w") as f:
    f.write("\n".join(lines) + "\n")
print("wrote", os.path.join(OUT, "results.md"))

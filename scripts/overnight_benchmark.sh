#!/usr/bin/env bash
# Overnight benchmark: every number for the resume, unattended.
#
#   scripts/overnight_benchmark.sh [BASELINE_BINARY] [MAIN_HOURS]
#
# Phases (about 8.5 h with MAIN_HOURS=6):
#   0  environment record + sanity checks
#   1  offline: unit tests, replay latency (x3), throughput, memory      ~10 min
#   2  live A/B, BTCUSDT alone, old vs new, interleaved ABAB, 15 min each  60 min
#   3  live new code, BTCUSDT alone: --no-validator 15 min, --stage-timing 15 min
#   4  live main run: BTCUSDT (shard 0) + ETHUSDT,SOLUSDT,DOGEUSDT (shard 1) MAIN_HOURS
#   5  live ThreadSanitizer run, same symbols                              45 min
#   6  results.md (scripts/make_results.py)
#
# A network probe (HTTPS ping to Binance every 30 s) runs throughout, so
# outages can be told apart from engine behaviour in the report.

set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
NEW="$ROOT/build/orderbook_demo"
TSAN="$ROOT/build-tsan/orderbook_demo"
BASELINE="${1:-}"
MAIN_HOURS="${2:-6}"
# Phase lengths in seconds (override for a quick dry run).
AB_SECS="${AB_SECS:-900}"
EXTRA_SECS="${EXTRA_SECS:-900}"
MAIN_SECS="${MAIN_SECS:-$((MAIN_HOURS * 3600))}"
TSAN_SECS="${TSAN_SECS:-2700}"
TP_REPS="${TP_REPS:-15}"
OUT="$ROOT/runs/overnight-$(date +%Y%m%d-%H%M)"
mkdir -p "$OUT"
LOG="$OUT/progress.log"
log() { echo "$(date '+%F %T') $*" | tee -a "$LOG"; }

# ---------------------------------------------------------------- phase 0
{
  echo "date: $(date)"; echo "commit: $(git -C "$ROOT" rev-parse HEAD) $(git -C "$ROOT" status --short | wc -l) uncommitted changes"
  uname -a; lscpu | grep -E "Model name|^CPU\(s\)|MHz"; lscpu -e=CPU,CORE,MAXMHZ
  echo "governor: $(cat /sys/devices/system/cpu/cpu4/cpufreq/scaling_governor 2>/dev/null)"
  echo "epp: $(cat /sys/devices/system/cpu/cpu4/cpufreq/energy_performance_preference 2>/dev/null)"
  echo "power profile: $(powerprofilesctl get 2>/dev/null)"
  echo "battery: $(cat /sys/class/power_supply/BAT*/status 2>/dev/null)"
  echo "thp: $(cat /sys/kernel/mm/transparent_hugepage/enabled)"
  echo "network: $(nmcli -t -f IN-USE,SSID,SIGNAL dev wifi 2>/dev/null | grep '^\*')"
  free -h
} > "$OUT/env.txt" 2>&1
log "output: $OUT"
[ -x "$NEW" ] || { log "missing $NEW"; exit 1; }
if [ "$(cat /sys/class/power_supply/BAT*/status 2>/dev/null)" = "Discharging" ]; then
  log "WARNING: running on battery: latency numbers will be inflated"
fi

# Network probe for the whole night.
( while true; do
    r=$(curl -s -o /dev/null -w "%{http_code} %{time_total}" --max-time 5 https://api.binance.com/api/v3/ping || echo "000 5.0")
    echo "$(date +%s) $r"
    sleep 30
  done ) > "$OUT/network_probe.log" 2>&1 &
PROBE=$!
trap 'kill $PROBE 2>/dev/null' EXIT

# Run one live configuration for SECONDS; sample RSS every 60 s.
#   live LABEL BINARY SECONDS ARGS...
live() {
  local label=$1 bin=$2 secs=$3; shift 3
  local dir="$OUT/$label"; mkdir -p "$dir"; cd "$dir" || return
  log "start $label ($secs s): $(basename "$bin") $*"
  "$bin" --benchmark "$secs" "$@" > run.log 2>&1 &
  local pid=$!
  ( while kill -0 $pid 2>/dev/null; do
      echo "$(date +%s) $(grep -E '^VmRSS' /proc/$pid/status 2>/dev/null | awk '{print $2}') $(ls /proc/$pid/task 2>/dev/null | wc -l)"
      sleep 60
    done ) > rss.log &
  local sampler=$!
  wait $pid; local rc=$?
  kill $sampler 2>/dev/null
  log "end   $label exit=$rc pin_warnings=$(grep -c 'Failed to' run.log) tsan_warnings=$(grep -c 'WARNING: ThreadSanitizer' run.log)"
  cd "$ROOT" || return
}

# ---------------------------------------------------------------- phase 1
log "phase 1: offline"
mkdir -p "$OUT/offline"
"$ROOT/build/test_shard" > "$OUT/offline/test_shard.txt" 2>&1
log "unit tests: $(grep -E '^\[  (PASSED|FAILED)' "$OUT/offline/test_shard.txt" | tr '\n' ' ')"
for i in 1 2 3; do
  (cd "$ROOT" && ./build/bench_latency benchmarks/data 50 2>/dev/null | grep -v applySnapshot) > "$OUT/offline/bench_latency_$i.txt"
  (cd "$ROOT" && BENCH_STEADY_COLD=1 ./build/bench_latency benchmarks/data 50 2>/dev/null | grep -v applySnapshot) > "$OUT/offline/bench_latency_steady_$i.txt"
done
(cd "$ROOT" && ./build/bench_throughput benchmarks/data "$TP_REPS" 2>&1 | grep -vE '^\[|applySnapshot') > "$OUT/offline/bench_throughput.txt"
(cd "$ROOT" && ./build/mem_probe benchmarks/data btcusdt 2 5 10000000 && ./build/mem_probe benchmarks/data dogeusdt 5 0 1000000) > "$OUT/offline/mem_probe.txt"
log "phase 1 done"

# ---------------------------------------------------------------- phase 2
if [ -n "$BASELINE" ] && [ -x "$BASELINE" ]; then
  log "phase 2: A/B (baseline=$BASELINE)"
  live ab1_old "$BASELINE" "$AB_SECS" BTCUSDT
  live ab2_new "$NEW"      "$AB_SECS" BTCUSDT
  live ab3_old "$BASELINE" "$AB_SECS" BTCUSDT
  live ab4_new "$NEW"      "$AB_SECS" BTCUSDT
else
  log "phase 2 skipped: no baseline binary"
fi

# ---------------------------------------------------------------- phase 3
log "phase 3: validator cost and stage split"
live novalidator "$NEW" "$EXTRA_SECS" BTCUSDT --no-validator
live stagetiming "$NEW" "$EXTRA_SECS" BTCUSDT --stage-timing

# ---------------------------------------------------------------- phase 4
log "phase 4: main run (${MAIN_HOURS} h)"
live main "$NEW" "$MAIN_SECS" --shards "BTCUSDT;ETHUSDT,SOLUSDT,DOGEUSDT"

# ---------------------------------------------------------------- phase 5
if [ -x "$TSAN" ]; then
  log "phase 5: ThreadSanitizer"
  export TSAN_OPTIONS="halt_on_error=0 history_size=4"
  live tsan "$TSAN" "$TSAN_SECS" --shards "BTCUSDT;ETHUSDT,SOLUSDT,DOGEUSDT"
  unset TSAN_OPTIONS
fi

# ---------------------------------------------------------------- phase 6
kill $PROBE 2>/dev/null
log "phase 6: report"
python3 "$ROOT/scripts/make_results.py" "$OUT" > "$OUT/make_results.log" 2>&1
log "done: $OUT/results.md"

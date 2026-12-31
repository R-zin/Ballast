#!/usr/bin/env bash
# Runs the k6 benchmarks against ballast and local mock upstreams.
#
#   benches/run.sh                                  build, run, and print the results
#   benches/run.sh --out DIR                        also keep them in DIR
#   benches/run.sh --out NEW --base OLD             ... and fail if they are worse than those in OLD
#   benches/run.sh --ballast PATH                   benchmark an existing binary
#   benches/run.sh --only baseline                  run one script (or spike_failover)
#
# RATE, DURATION (baseline) and PEAK (failover) adjust the load, e.g. `RATE=5000 benches/run.sh`.
# Exits with 99 if a limit was exceeded.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
ballast= out= base= scripts='baseline spike_failover'
while [ $# -gt 0 ]; do
  case $1 in
    --ballast) ballast=$(realpath "$2") ;;
    --out) mkdir -p "$2" && out=$(realpath "$2") ;;
    --base) base=$(realpath "$2") ;;
    --only) scripts=$2 ;;
    *) sed -n '2,/^set/{/^set/d;s/^# \{0,1\}//p}' "$0" >&2; exit 2 ;;
  esac
  shift 2
done
command -v k6 >/dev/null || { echo "k6 is not installed: https://grafana.com/docs/k6/latest/set-up/install-k6/" >&2; exit 2; }

cd "$root"
temporary=$(mktemp -d)
pids=()
cleanup() {
  [ ${#pids[@]} -eq 0 ] || kill "${pids[@]}" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$temporary"
}
trap cleanup EXIT
out=${out:-$temporary}

cargo build --release --locked --example mock_upstream
if [ -z "$ballast" ]; then
  cargo build --release --locked
  ballast=target/release/ballast
fi

target/release/examples/mock_upstream 19001 19002 19003 --latency-ms 5 >/dev/null &
pids+=($!)
sleep 0.5 # Upstreams first: one that misses its first health check is out for a while.

status=0
for script in $scripts; do
  # A fresh process each time, so that one script's traffic does not warm up the other's.
  "$ballast" --config benches/ballast.toml 2>"$out/$script.log" &
  proxy=$!
  pids+=("$proxy")
  ready=
  for _ in $(seq 50); do
    if curl -sf -o /dev/null http://127.0.0.1:18080/; then ready=1 && break; fi
    kill -0 "$proxy" 2>/dev/null || break
    sleep 0.1
  done
  [ -n "$ready" ] || { cat "$out/$script.log" >&2; echo "ballast did not become ready" >&2; exit 1; }
  rm -f "$out/$script.json"
  # k6 logs every failed request, which can be thousands of lines.
  OUT=$out BASE=$base k6 run --quiet "benches/$script.js" 2> >(awk 'NR <= 20' >&2) || status=$?
  # k6 exits with 0 even if writing the report crashed. No report must not look like a pass.
  [ -s "$out/$script.json" ] || { echo "$script produced no results" >&2; exit 1; }
  if [ -r "/proc/$proxy/stat" ]; then # Linux only.
    memory=$(awk '/VmHWM/ { printf "%.0f MiB", $2 / 1024 }' "/proc/$proxy/status")
    # Fields 14 and 15 are user and system time in clock ticks.
    cpu=$(curl -s http://127.0.0.1:19090/metrics | awk -v ticks="$(cut -d' ' -f14,15 "/proc/$proxy/stat")" \
      -v hz="$(getconf CLK_TCK)" '/^ballast_requests_total/ { n += $2 }
        END { split(ticks, t, " "); if (n) printf "%.0f µs", (t[1] + t[2]) / hz / n * 1e6 }')
    printf 'The ballast process used %s of CPU time per request and at most %s of memory.\n\n' "$cpu" "$memory" |
      tee -a "$out/$script.md"
  fi
  kill "$proxy" && wait "$proxy" 2>/dev/null || true
done
exit "$status"

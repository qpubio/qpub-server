#!/usr/bin/env bash
# One measured run from a clean state: reset the dependencies (Go engine
# only), start a fresh server, run one harness scenario, stop the server,
# keep the raw output.
# Usage: run.sh <scenario> <run-number> ws|queue [harness flags...]
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
run="$here/.run"
engine="${ENGINE:-go}"
scenario="$1" n="$2" kind="$3"
shift 3
out="${RAW_DIR:-$here/raw}/$scenario/run-$n"
rm -rf "$out" "$run/srv"
mkdir -p "$out" "$run/srv"
ulimit -n 10240

if [ "$engine" = go ]; then
  "$here/deps.sh" reset
fi

trap '"$here/server.sh" stop' EXIT
"$here/server.sh" start

{
  echo "scenario $scenario"
  echo "run $n"
  echo "command qpub-bench $kind $*"
  echo "started $(date -u +%FT%TZ)"
  echo "uptime $(uptime)"
  echo "top CPU consumers before the run:"
  ps -A -o pcpu=,comm= | sort -rn | head -8
} >"$out/meta.txt"

if [ "$engine" = go ]; then
  BENCH_PG_PID="$(head -1 "$run/pg/postmaster.pid")"
  export BENCH_PG_PID BENCH_PG_PORT=55432
fi
"$run/bin/qpub-bench" "$kind" -scenario "$scenario" -out "$out/harness.json" "$@" | tee "$out/stdout.txt"

if [ "$engine" = go ] && [ "$kind" = queue ]; then
  psql -X -h 127.0.0.1 -p 55432 -U qpub -d qpub \
    -c "select status, count(*) from jobs group by status order by status" >"$out/db-jobs.txt"
fi

"$here/server.sh" stop
trap - EXIT
log="$run/srv/stdout.txt"
if [ ! -f "$log" ]; then
  log="$out/server-stdout.txt"
  : >"$log"
  for f in "$run/srv"/stdout-*.txt; do
    [ -f "$f" ] || continue
    echo "===== $(basename "$f") =====" >>"$log"
    cat "$f" >>"$log"
  done
fi
{
  echo "server stdout lines $(wc -l <"$log")"
  echo "server error lines $(grep -ci '"level":"error"' "$log" || true)"
  echo "first error lines:"
  grep -i '"level":"error"' "$log" | head -5 || true
} >"$out/server-log-summary.txt"

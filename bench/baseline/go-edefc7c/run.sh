#!/usr/bin/env bash
# One measured run from a clean state: reset the dependencies, start a fresh
# server, run one harness scenario, stop the server, keep the raw output.
# Usage: run.sh <scenario> <run-number> ws|queue [harness flags...]
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
run="$here/.run"
server_bin="${SERVER_BIN:-$run/bin/qpub-server}"
server_env="${SERVER_ENV:-$here/server.env}"
scenario="$1" n="$2" kind="$3"
shift 3
out="${RAW_DIR:-$here/raw}/$scenario/run-$n"
rm -rf "$out" "$run/srv"
mkdir -p "$out" "$run/srv"
ulimit -n 10240

"$here/deps.sh" reset

(
  cd "$run/srv"
  # shellcheck disable=SC2046
  env -i PATH="$PATH" HOME="$HOME" $(grep -v '^#' "$server_env" | xargs) APP_LOG_DIR="$run/srv/logs" \
    nohup "$server_bin" >"$run/srv/stdout.txt" 2>&1 &
  echo $! >"$run/srv.pid"
)
pid="$(cat "$run/srv.pid")"
stop_server() {
  kill "$pid" 2>/dev/null || true
  for _ in $(seq 100); do kill -0 "$pid" 2>/dev/null || return 0; sleep 0.1; done
  kill -9 "$pid" 2>/dev/null || true
}
trap stop_server EXIT

for port in 8091 8111 8131; do
  for _ in $(seq 150); do curl -fs "http://127.0.0.1:$port/health" >/dev/null && break; sleep 0.1; done
  curl -fs "http://127.0.0.1:$port/health" >/dev/null || { echo "server not healthy on :$port" >&2; tail -20 "$run/srv/stdout.txt" >&2; exit 1; }
done

{
  echo "scenario $scenario"
  echo "run $n"
  echo "command qpub-bench $kind $*"
  echo "started $(date -u +%FT%TZ)"
  echo "uptime $(uptime)"
  echo "top CPU consumers before the run:"
  ps -A -o pcpu=,comm= | sort -rn | head -8
} >"$out/meta.txt"

BENCH_PG_PID="$(head -1 "$run/pg/postmaster.pid")" BENCH_PG_PORT=55432 \
  "$run/bin/qpub-bench" "$kind" -scenario "$scenario" -out "$out/harness.json" "$@" | tee "$out/stdout.txt"

if [ "$kind" = queue ]; then
  psql -X -h 127.0.0.1 -p 55432 -U qpub -d qpub \
    -c "select status, count(*) from jobs group by status order by status" >"$out/db-jobs.txt"
fi

stop_server
trap - EXIT
{
  echo "server stdout lines $(wc -l <"$run/srv/stdout.txt")"
  echo "server error lines $(grep -ci '"level":"error"' "$run/srv/stdout.txt" || true)"
  echo "first error lines:"
  grep -i '"level":"error"' "$run/srv/stdout.txt" | head -5 || true
} >"$out/server-log-summary.txt"

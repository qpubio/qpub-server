#!/usr/bin/env bash
# Starts or stops the server under test and waits for /health on every port.
# Postgres, Redis, and NATS are deps.sh's job.
# Usage: server.sh start | stop
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
run="$here/.run"
pidfile="$run/srv.pid"
ports=(8091 8111 8131)

start() {
  local bin env_file
  case "${ENGINE:-go}" in
    go)
      bin="${SERVER_BIN:-$run/bin/qpub-server}"
      env_file="${SERVER_ENV:-$here/server.env}"
      ;;
    rust)
      bin="${SERVER_BIN:-$run/rust/bin/qpub-server}"
      env_file="${SERVER_ENV:-$here/server-rust.env}"
      if [ -z "${SERVER_ENV:-}" ] && [ ! -f "$env_file" ]; then env_file=/dev/null; fi
      ;;
    *)
      echo "unknown ENGINE $ENGINE, want go or rust" >&2
      exit 2
      ;;
  esac
  for port in "${ports[@]}"; do
    if curl -fs "http://127.0.0.1:$port/health" >/dev/null; then
      echo "a server already answers /health on :$port" >&2
      exit 1
    fi
  done
  mkdir -p "$run/srv"
  if [ "${ENGINE:-go}" = rust ] && [ "${WIPE_RAFT_DATA:-}" = 1 ]; then
    rm -rf "$run/srv/data"
  fi
  (
    cd "$run/srv"
    # shellcheck disable=SC2046
    env -i PATH="$PATH" HOME="$HOME" $(grep -v '^#' "$env_file" | xargs) APP_LOG_DIR="$run/srv/logs" \
      nohup "$bin" >"$run/srv/stdout.txt" 2>&1 &
    echo $! >"$pidfile"
  )
  for port in "${ports[@]}"; do
    for _ in $(seq 150); do curl -fs "http://127.0.0.1:$port/health" >/dev/null && break; sleep 0.1; done
    if ! curl -fs "http://127.0.0.1:$port/health" >/dev/null; then
      echo "server not healthy on :$port" >&2
      tail -20 "$run/srv/stdout.txt" >&2
      stop
      exit 1
    fi
  done
}

stop() {
  [ -f "$pidfile" ] || return 0
  local pid
  pid="$(cat "$pidfile")"
  kill "$pid" 2>/dev/null || true
  for _ in $(seq 100); do
    if ! kill -0 "$pid" 2>/dev/null; then
      rm -f "$pidfile"
      return 0
    fi
    sleep 0.1
  done
  kill -9 "$pid" 2>/dev/null || true
  rm -f "$pidfile"
}

case "${1:-}" in
  start | stop) "$1" ;;
  *) echo "usage: server.sh start|stop" >&2; exit 2 ;;
esac

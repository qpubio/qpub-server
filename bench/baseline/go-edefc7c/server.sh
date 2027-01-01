#!/usr/bin/env bash
# Starts or stops the server under test and waits for /health on every port.
# Postgres, Redis, and NATS are deps.sh's job.
# Usage: server.sh start | stop
# Rust cluster: NODES=3 starts three local nodes (node 1 on :8091/:8111/:8131).
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
run="$here/.run"
pidfile="$run/srv.pid"
pid_dir="$run/srv/pids"
ports=(8091 8111 8131)

rust_nodes() {
  if [ "${ENGINE:-go}" = rust ] && [ "${NODES:-1}" -gt 1 ]; then
    echo "${NODES}"
  else
    echo 1
  fi
}

start_one_rust_node() {
  local idx="$1" bin="$2" base_env="$3"
  local control rest ws mesh_tcp mesh_udp node_id seeds data_dir
  control=$((8091 + (idx - 1) * 100))
  rest=$((8111 + (idx - 1) * 100))
  ws=$((8131 + (idx - 1) * 100))
  mesh_tcp=$((8151 + (idx - 1) * 100))
  mesh_udp=$((8152 + (idx - 1) * 100))
  node_id="node-${idx}"
  data_dir="$run/srv/data-${idx}"
  mkdir -p "$data_dir"

  if [ "$idx" -eq 1 ]; then
    seeds=""
  elif [ "$idx" -eq 2 ]; then
    seeds="node-1@127.0.0.1:8152:8151"
  else
  seeds="node-1@127.0.0.1:8152:8151,node-2@127.0.0.1:8252:8251"
  fi

  (
    cd "$run/srv"
    # shellcheck disable=SC2046
    env -i PATH="$PATH" HOME="$HOME" \
      $(grep -v '^#' "$base_env" | xargs) \
      CLUSTER_MODE=cluster \
      NODE_ID="$node_id" \
      SEEDS="$seeds" \
      CLUSTER_BOOTSTRAP="$([ "$idx" -eq 1 ] && echo 1 || echo 0)" \
      PORT_CONTROL_API="$control" \
      PORT_REST_API="$rest" \
      PORT_WEBSOCKET="$ws" \
      PORT_MESH_TCP="$mesh_tcp" \
      PORT_MESH_UDP="$mesh_udp" \
      MESH_TLS_INSECURE=1 \
      DATA_DIR="$data_dir" \
      APP_LOG_DIR="$run/srv/logs-${idx}" \
      nohup "$bin" >"$run/srv/stdout-${idx}.txt" 2>&1 &
    echo $! >"$pid_dir/node-${idx}.pid"
  )

  for port in "$control" "$rest" "$ws"; do
    for _ in $(seq 150); do curl -fs "http://127.0.0.1:$port/health" >/dev/null && break; sleep 0.1; done
    if ! curl -fs "http://127.0.0.1:$port/health" >/dev/null; then
      echo "node $idx not healthy on :$port" >&2
      tail -20 "$run/srv/stdout-${idx}.txt" >&2
      stop
      exit 1
    fi
  done
}

start() {
  local bin env_file
  case "${ENGINE:-go}" in
    go)
      bin="${SERVER_BIN:-$run/bin/qpub-server}"
      env_file="${SERVER_ENV:-$here/server.env}"
      ;;
    rust)
      bin="${SERVER_BIN:-$run/rust/bin/qpub-server}"
      if [ "${NODES:-1}" -gt 1 ]; then
        env_file="${SERVER_ENV:-$here/server-rust-cluster.env}"
      else
        env_file="${SERVER_ENV:-$here/server-rust.env}"
      fi
      if [ -z "${SERVER_ENV:-}" ] && [ ! -f "$env_file" ]; then env_file=/dev/null; fi
      ;;
    *)
      echo "unknown ENGINE $ENGINE, want go or rust" >&2
      exit 2
      ;;
  esac

  local n
  n="$(rust_nodes)"
  if [ "$n" -gt 1 ]; then
    for i in $(seq "$n"); do
      local c=$((8091 + (i - 1) * 100))
      local r=$((8111 + (i - 1) * 100))
      local w=$((8131 + (i - 1) * 100))
      for port in "$c" "$r" "$w"; do
        if curl -fs "http://127.0.0.1:$port/health" >/dev/null; then
          echo "a server already answers /health on :$port" >&2
          exit 1
        fi
      done
    done
  else
    for port in "${ports[@]}"; do
      if curl -fs "http://127.0.0.1:$port/health" >/dev/null; then
        echo "a server already answers /health on :$port" >&2
        exit 1
      fi
    done
  fi

  mkdir -p "$run/srv" "$pid_dir"
  if [ "${ENGINE:-go}" = rust ] && [ "${WIPE_RAFT_DATA:-}" = 1 ]; then
    rm -rf "$run/srv/data" "$run/srv"/data-*
  fi

  if [ "$(rust_nodes)" -gt 1 ]; then
    for i in $(seq "$(rust_nodes)"); do
      start_one_rust_node "$i" "$bin" "$env_file"
    done
    echo "$(rust_nodes)" >"$pidfile"
    return 0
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

wait_pid() {
  local pid="$1"
  kill "$pid" 2>/dev/null || true
  for _ in $(seq 100); do
    if ! kill -0 "$pid" 2>/dev/null; then
      return 0
    fi
    sleep 0.1
  done
  kill -9 "$pid" 2>/dev/null || true
  for _ in $(seq 50); do
    if ! kill -0 "$pid" 2>/dev/null; then
      return 0
    fi
    sleep 0.1
  done
}

stop() {
  if [ -d "$pid_dir" ]; then
    for f in "$pid_dir"/*.pid; do
      [ -f "$f" ] || continue
      wait_pid "$(cat "$f")"
      rm -f "$f"
    done
  fi
  if [ -f "$pidfile" ]; then
    local pid_or_count
    pid_or_count="$(cat "$pidfile")"
    if [[ "$pid_or_count" =~ ^[0-9]+$ ]] && [ "$pid_or_count" -lt 20 ] 2>/dev/null; then
      rm -f "$pidfile"
    else
      wait_pid "$pid_or_count"
      rm -f "$pidfile"
    fi
  fi
  local port
  for port in 8091 8111 8131 8191 8211 8231 8291 8311 8331; do
    for _ in $(seq 50); do
      curl -fs "http://127.0.0.1:$port/health" >/dev/null || break
      sleep 0.1
    done
  done
}

case "${1:-}" in
  start | stop) "$1" ;;
  *) echo "usage: server.sh start|stop" >&2; exit 2 ;;
esac
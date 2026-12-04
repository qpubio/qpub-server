#!/usr/bin/env bash
# Native Postgres, Redis, and NATS JetStream on non-default loopback ports,
# so no other local stack (docker compose, brew services) shares them.
# Usage: deps.sh up | reset | down
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
run="$here/.run"
PG_PORT=55432
REDIS_PORT=56379
NATS_PORT=54222
NATS_MON_PORT=58222
NATS_VERSION=v2.10.29

psql_admin() { psql -X -q -h 127.0.0.1 -p "$PG_PORT" -U postgres -d postgres -v ON_ERROR_STOP=1 "$@"; }

nats_up() {
  [ -x "$run/bin/nats-server" ] || GOBIN="$run/bin" go install "github.com/nats-io/nats-server/v2@$NATS_VERSION"
  rm -rf "$run/nats"
  nohup "$run/bin/nats-server" -js -a 127.0.0.1 -p "$NATS_PORT" -m "$NATS_MON_PORT" -sd "$run/nats" \
    -P "$run/nats.pid" >"$run/nats.txt" 2>&1 &
  for _ in $(seq 50); do curl -fs "http://127.0.0.1:$NATS_MON_PORT/healthz?js-enabled-only=true" >/dev/null && return; sleep 0.1; done
  echo "nats-server did not become healthy" >&2; exit 1
}

nats_down() {
  [ -f "$run/nats.pid" ] || return 0
  local pid; pid="$(cat "$run/nats.pid")"
  kill "$pid" 2>/dev/null || true
  while kill -0 "$pid" 2>/dev/null; do sleep 0.1; done
  rm -f "$run/nats.pid"
}

up() {
  mkdir -p "$run/bin"
  if [ ! -d "$run/pg" ]; then
    initdb -D "$run/pg" -U postgres --auth=trust >/dev/null
  fi
  pg_ctl -D "$run/pg" status >/dev/null 2>&1 || pg_ctl -D "$run/pg" -l "$run/pg.txt" -w \
    -o "-p $PG_PORT -c listen_addresses=127.0.0.1 -c unix_socket_directories='' -c max_connections=300" start
  psql_admin -c "DO \$\$ BEGIN CREATE ROLE qpub LOGIN PASSWORD 'qpub'; EXCEPTION WHEN duplicate_object THEN NULL; END \$\$"
  redis-cli -p "$REDIS_PORT" ping >/dev/null 2>&1 || redis-server --bind 127.0.0.1 --port "$REDIS_PORT" --save '' \
    --appendonly no --daemonize yes --pidfile "$run/redis.pid" --logfile "$run/redis.txt"
  nats_down
  nats_up
}

reset() {
  psql_admin -c "DROP DATABASE IF EXISTS qpub" -c "CREATE DATABASE qpub OWNER qpub"
  redis-cli -p "$REDIS_PORT" FLUSHALL >/dev/null
  nats_down
  nats_up
}

down() {
  nats_down
  redis-cli -p "$REDIS_PORT" shutdown nosave 2>/dev/null || true
  pg_ctl -D "$run/pg" -m fast stop 2>/dev/null || true
}

"${1:?usage: deps.sh up|reset|down}"

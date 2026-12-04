#!/usr/bin/env bash
# Builds each requested engine from GO_SRC (the Go server the way the
# Dockerfile does), builds the harness, and records which source the server
# binaries came from.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
src="${GO_SRC:-$(git -C "$here" rev-parse --show-toplevel)}"
run="$here/.run"
raw="${RAW_DIR:-$here/raw}"
engines=" ${ENGINES:-${ENGINE:-go}} "
if [[ "$engines" == *" rust "* ]] && [ ! -f "$src/Cargo.toml" ]; then
  echo "no Cargo.toml in $src, so there is no rust engine to build" >&2
  exit 1
fi
mkdir -p "$run/bin" "$raw"

if [[ "$engines" == *" go "* ]]; then
  (cd "$src" && CGO_ENABLED=0 go build -o "$run/bin/qpub-server" ./cmd/server)
fi
(cd "$here/harness" && go build -o "$run/bin/qpub-bench" .)
if [[ "$engines" == *" rust "* ]]; then
  mkdir -p "$run/rust/bin"
  (cd "$src" && cargo build --release --bin qpub-server)
  cp "${CARGO_TARGET_DIR:-$src/target}/release/qpub-server" "$run/rust/bin/qpub-server"
fi

# macOS keeps the Phase 0 wording. Linux CI has no sysctl brand string and
# may not have postgres or redis installed. A missing tool must not fail the build.
host_desc() {
  if [ "$(uname -s)" = Darwin ]; then
    echo "host $(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) cores, $(($(sysctl -n hw.memsize) / 1073741824)) GiB, macOS $(sw_vers -productVersion)"
    return
  fi
  local cpu cores kib gib os
  cpu="$(awk -F: '/model name/ { gsub(/^ /, "", $2); print $2; exit }' /proc/cpuinfo 2>/dev/null || true)"
  [ -n "$cpu" ] || cpu="unknown"
  cores="$(nproc 2>/dev/null || getconf _NPROCESSORS_ONLN)"
  kib="$(awk '/MemTotal/ { print $2; exit }' /proc/meminfo 2>/dev/null || true)"
  [ -n "$kib" ] || kib=0
  gib=$((kib / 1024 / 1024))
  os="$(awk -F= '$1=="PRETTY_NAME" { gsub(/"/, "", $2); print $2; exit }' /etc/os-release 2>/dev/null || true)"
  [ -n "$os" ] || os="$(uname -sr)"
  echo "host ${cpu}, ${cores} cores, ${gib} GiB, ${os}"
}

tool() {
  if command -v "$1" >/dev/null 2>&1; then
    "$@"
  else
    echo "not installed"
  fi
}

{
  echo "commit $(git -C "$src" rev-parse HEAD)"
  echo "server source changes vs commit, outside bench/ (empty means none):"
  git -C "$src" status --porcelain -- . ':!bench'
  echo "go $(go env GOVERSION) $(go env GOOS)/$(go env GOARCH)"
  if [[ "$engines" == *" rust "* ]]; then echo "rust $(rustc --version)"; fi
  host_desc
  echo "deps $(tool postgres --version), $(tool redis-server --version | cut -d' ' -f1-3), nats-server $("$run/bin/nats-server" --version 2>/dev/null || echo 'not installed yet')"
} | tee "$raw/build.txt"

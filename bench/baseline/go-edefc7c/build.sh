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

{
  echo "commit $(git -C "$src" rev-parse HEAD)"
  echo "server source changes vs commit, outside bench/ (empty means none):"
  git -C "$src" status --porcelain -- . ':!bench'
  echo "go $(go env GOVERSION) $(go env GOOS)/$(go env GOARCH)"
  if [[ "$engines" == *" rust "* ]]; then echo "rust $(rustc --version)"; fi
  echo "host $(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) cores, $(($(sysctl -n hw.memsize) / 1073741824)) GiB, macOS $(sw_vers -productVersion)"
  echo "deps $(postgres --version), $(redis-server --version | cut -d' ' -f1-3), nats-server $("$run/bin/nats-server" --version 2>/dev/null || echo 'not installed yet')"
} | tee "$raw/build.txt"

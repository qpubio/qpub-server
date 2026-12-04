#!/usr/bin/env bash
# Builds the server from this checkout the way the Dockerfile does, builds the
# harness, and records which source the server binary came from.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(git -C "$here" rev-parse --show-toplevel)"
run="$here/.run"
mkdir -p "$run/bin" "$here/raw"

(cd "$repo" && CGO_ENABLED=0 go build -o "$run/bin/qpub-server" ./cmd/server)
(cd "$here/harness" && go build -o "$run/bin/qpub-bench" .)

{
  echo "commit $(git -C "$repo" rev-parse HEAD)"
  echo "server source changes vs commit, outside bench/ (empty means none):"
  git -C "$repo" status --porcelain -- . ':!bench'
  echo "go $(go env GOVERSION) $(go env GOOS)/$(go env GOARCH)"
  echo "host $(sysctl -n machdep.cpu.brand_string), $(sysctl -n hw.ncpu) cores, $(($(sysctl -n hw.memsize) / 1073741824)) GiB, macOS $(sw_vers -productVersion)"
  echo "deps $(postgres --version), $(redis-server --version | cut -d' ' -f1-3), nats-server $("$run/bin/nats-server" --version 2>/dev/null || echo 'not installed yet')"
} | tee "$here/raw/build.txt"

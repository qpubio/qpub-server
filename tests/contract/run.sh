#!/usr/bin/env bash
# Starts the server the way the probe does, then runs the contract tests.
# Not run in GitHub Actions — use locally before merge or when changing REST/control/WS.
# Example: WIPE_RAFT_DATA=1 ./run.sh rust
# Usage: run.sh go|rust [go test args...]
set -euo pipefail

engine="${1:?usage: run.sh go|rust [go test args...]}"
shift
case "$engine" in
  go | rust) ;;
  *) echo "unknown engine $engine, want go or rust" >&2; exit 2 ;;
esac

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(git -C "$here" rev-parse --show-toplevel)"
bench="$repo/bench/baseline/go-edefc7c"
export ENGINE="$engine"
export RAW_DIR="$bench/.run/contract"
if [ "$engine" = rust ]; then
  export WIPE_RAFT_DATA=1
fi
mkdir -p "$RAW_DIR"

"$bench/build.sh"
if [ "$engine" = go ]; then
  "$bench/deps.sh" up
  "$bench/deps.sh" reset
fi
trap '"$bench/server.sh" stop' EXIT
"$bench/server.sh" start
(cd "$here" && go test . "$@")

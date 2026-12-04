#!/usr/bin/env bash
# Unreported run that names the limiter. Builds a second server binary with a
# pprof listener added through `go build -overlay` (the checkout is untouched),
# runs one scenario, and captures CPU, block, and mutex profiles mid-window.
# Usage: profile/profile.sh <label> <delay-seconds> ws|queue [harness flags...]
set -euo pipefail

here="$(cd "$(dirname "$0")/.." && pwd)"
repo="$(git -C "$here" rev-parse --show-toplevel)"
run="$here/.run"
label="$1" delay="$2"
shift 2
out="$here/profile/$label"
mkdir -p "$run/pprof" "$out"

printf '{"Replace":{"%s/cmd/server/zz_bench_pprof.go":"%s/profile/pprof.go.overlay"}}\n' "$repo" "$here" >"$run/pprof/overlay.json"
(cd "$repo" && CGO_ENABLED=0 go build -overlay "$run/pprof/overlay.json" -o "$run/pprof/qpub-server" ./cmd/server)

SERVER_BIN="$run/pprof/qpub-server" RAW_DIR="$here/profile" "$here/run.sh" "$label" 1 "$@" &
runner=$!
sleep "$delay"
pids=()
for p in profile block mutex; do
  curl -fsS -o "$out/${p/profile/cpu}.pprof" "http://127.0.0.1:6060/debug/pprof/$p?seconds=10" &
  pids+=($!)
done
wait "${pids[@]}"
curl -fsS -o "$out/goroutines.txt" "http://127.0.0.1:6060/debug/pprof/goroutine?debug=1"
wait "$runner"

for p in cpu block mutex; do
  go tool pprof -top -nodecount=35 "$run/pprof/qpub-server" "$out/$p.pprof" >"$out/$p-top.txt" 2>/dev/null
done

#!/usr/bin/env bash
# Full baseline: build, start dependencies, run every scenario ROUNDS times
# round-robin (so drift and background noise spread across scenarios), then
# write results.md from the raw output. Failed runs are listed in
# raw/failures.txt rather than skipped silently.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
ROUNDS="${ROUNDS:-5}"

scenarios=(
  "ws-n100-rate1000  ws    -subs 100  -mode rate   -rate 1000 -warmup 5s -duration 30s"
  "ws-n1000-rate100  ws    -subs 1000 -mode rate   -rate 100  -warmup 5s -duration 30s"
  "ws-n100-window16  ws    -subs 100  -mode window -window 16 -warmup 5s -duration 30s"
  "ws-n1000-window16 ws    -subs 1000 -mode window -window 16 -warmup 5s -duration 30s"
  "queue-c32-j20000  queue -jobs 20000 -warmup-jobs 1000 -c 32 -batch 1"
)

"$here/build.sh"
"$here/deps.sh" up
: >"$here/raw/failures.txt"

for round in $(seq "$ROUNDS"); do
  for s in "${scenarios[@]}"; do
    read -r name kind args <<<"$s"
    # shellcheck disable=SC2086
    if ! "$here/run.sh" "$name" "$round" "$kind" $args; then
      echo "$name run-$round failed" | tee -a "$here/raw/failures.txt"
    fi
  done
done

(cd "$here" && .run/bin/qpub-bench summarize raw) >"$here/results.md"
cat "$here/results.md"

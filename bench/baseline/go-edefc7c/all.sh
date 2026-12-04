#!/usr/bin/env bash
# Full baseline: build, start dependencies, run every scenario ROUNDS times
# round-robin (so drift and background noise spread across scenarios), then
# write results.md from the raw output. Failed runs are listed in
# raw/failures.txt rather than skipped silently. ENGINES runs each scenario
# on every listed engine within a round. RUN_ID writes to bench/runs/<RUN_ID>/
# instead of this directory.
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

read -r -a engines <<<"${ENGINES:-${ENGINE:-go}}"
for engine in "${engines[@]}"; do
  case "$engine" in
    go | rust) ;;
    *) echo "unknown engine $engine, want go or rust" >&2; exit 2 ;;
  esac
done
if [ "${#engines[@]}" -gt 1 ] && [ -z "${RUN_ID:-}" ]; then
  echo "ENGINES with more than one engine needs RUN_ID" >&2
  exit 2
fi
runs="$(git -C "$here" rev-parse --show-toplevel)/bench/runs/${RUN_ID:-}"

# out_dir <engine> prints the directory that holds the engine's raw/ and results.md.
out_dir() {
  if [ -z "${RUN_ID:-}" ]; then
    echo "$here"
  elif [ "${#engines[@]}" -eq 1 ]; then
    echo "$runs"
  else
    echo "$runs/$1"
  fi
}

first_raw="$(out_dir "${engines[0]}")/raw"
ENGINES="${engines[*]}" RAW_DIR="$first_raw" "$here/build.sh"
if [[ " ${engines[*]} " == *" go "* ]]; then
  "$here/deps.sh" up
fi
for engine in "${engines[@]}"; do
  raw="$(out_dir "$engine")/raw"
  mkdir -p "$raw"
  [ "$raw" = "$first_raw" ] || cp "$first_raw/build.txt" "$raw/build.txt"
  : >"$raw/failures.txt"
done

for round in $(seq "$ROUNDS"); do
  for s in "${scenarios[@]}"; do
    read -r name kind args <<<"$s"
    for engine in "${engines[@]}"; do
      raw="$(out_dir "$engine")/raw"
      # shellcheck disable=SC2086
      if ! ENGINE="$engine" RAW_DIR="$raw" "$here/run.sh" "$name" "$round" "$kind" $args; then
        echo "$name run-$round failed" | tee -a "$raw/failures.txt"
      fi
    done
  done
done

for engine in "${engines[@]}"; do
  dir="$(out_dir "$engine")"
  (cd "$dir" && "$here/.run/bin/qpub-bench" summarize raw) >"$dir/results.md"
  cat "$dir/results.md"
done

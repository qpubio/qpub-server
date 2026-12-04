#!/usr/bin/env bash
# Plan of the queue claim query (ClaimPending in
# internal/infrastructure/repository/queue/job/repository.go) at a given backlog.
# Runs one queue scenario to fill the jobs table, marks every bench job pending
# again, then runs EXPLAIN ANALYZE inside a transaction that is rolled back.
# Usage: profile/claim-explain.sh <backlog-jobs>
set -euo pipefail

here="$(cd "$(dirname "$0")/.." && pwd)"
jobs="$1"
out="$here/profile/queue-drain/claim-explain-$jobs.txt"

RAW_DIR="$here/.run/explore" "$here/run.sh" "claim-explain-$jobs" 1 queue -jobs "$jobs" -warmup-jobs 0 -c 32

psql -X -h 127.0.0.1 -p 55432 -U qpub -d qpub -v ON_ERROR_STOP=1 >"$out" <<'SQL'
UPDATE jobs SET status = 'pending', worker_id = NULL, started_at = NULL WHERE queue_name = 'bench';
SELECT status, count(*) FROM jobs WHERE queue_name = 'bench' GROUP BY status;
BEGIN;
EXPLAIN (ANALYZE, BUFFERS)
UPDATE jobs AS j
SET status = 'running', worker_id = 'explain', attempt = j.attempt + 1, started_at = now(), updated_at = now()
FROM (
  SELECT id FROM jobs
  WHERE project_id = (SELECT project_id FROM jobs WHERE queue_name = 'bench' LIMIT 1)
    AND queue_name = 'bench'
    AND status IN ('pending', 'scheduled')
    AND (schedule_at IS NULL OR schedule_at <= now())
  ORDER BY schedule_at ASC NULLS FIRST, created_at ASC
  LIMIT 1
  FOR UPDATE SKIP LOCKED
) AS selected
WHERE j.id = selected.id
RETURNING j.id;
ROLLBACK;
SQL
echo "wrote $out"

# P6 queue webhooks — perf gate

Probe sets no webhook URL; this run measures idle outbox work on the job **ack** path.

```bash
cd bench/baseline/go-edefc7c
ENGINE=rust RUN_ID=p6-queue-webhooks ROUNDS=5 ./all.sh
```

Primary cells (trunk medians from gated plan):

| Cell | Metric | Trunk median | Fail if |
|------|--------|--------------|---------|
| `queue-c32-j20000` | ack p99 | 175.47 ms | > 183.38 ms |
| `queue-c32-j20000` | enqueue p99 | 42.64 ms | > 44.61 ms |

Guard all other Phase 0 table cells for scenarios the engine serves.

Artifacts land under `bench/runs/p6-queue-webhooks/` when `RUN_ID` matches.
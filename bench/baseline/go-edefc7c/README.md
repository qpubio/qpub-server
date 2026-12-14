# Go qpub-server baseline at edefc7c

Performance baseline of `qpub-server` at commit `edefc7c` on `main`, built and run from this checkout with no server source changes ([raw/build.txt](raw/build.txt)). Use it as the reference for later versions. Compare only against numbers measured the same way on a similarly loaded host, because this host was noisy (see [Caveats](#caveats)).

## Results

Each cell is the median of 5 runs, with min to max in parentheses. All 25 runs completed, and the server logged 0 error lines in all of them (`server-log-summary.txt`). [results.md](results.md) holds the full tables, including CPU per process. `qpub-bench summarize raw` generates it from the raw files.

### WebSocket fan-out on :8131

There is one publisher and N subscribers on one channel. Each message carries a 64-byte payload. The measured window is 30 s, after a 5 s warmup.

| Scenario | N | Load | Publishes/s | Deliveries/s | p50 ms | p99 ms | Lost |
|---|---|---|---|---|---|---|---|
| [ws-n100-rate1000](raw/ws-n100-rate1000/) | 100 | 1000 publishes/s | 999 (999 to 999) | 99933 (99867 to 99933) | 0.51 (0.50 to 0.53) | 43.46 (17.66 to 51.40) | 0 |
| [ws-n1000-rate100](raw/ws-n1000-rate100/) | 1000 | 100 publishes/s | 100 (100 to 100) | 99867 (99867 to 99900) | 3.20 (3.11 to 3.32) | 40.99 (34.92 to 120.58) | 0 |
| [ws-n100-window16](raw/ws-n100-window16/) | 100 | 16 in flight | 2172 (2143 to 2195) | 217176 (214268 to 219464) | 4.37 (4.32 to 4.46) | 12.47 (12.28 to 12.63) | 0 |
| [ws-n1000-window16](raw/ws-n1000-window16/) | 1000 | 16 in flight | 224 (223 to 230) | 224242 (223236 to 230360) | 19.00 (17.84 to 19.52) | 94.28 (91.38 to 96.90) | 0 |

Rate rows measure latency at a fixed offered load. Window rows measure capacity, so their deliveries/s is the maximum fan-out rate, and their latency includes queueing.

### REST queue on :8111

32 concurrent clients enqueue 20,000 measured jobs after 1,000 warmup jobs. Then the same 32 clients drain the queue, each pulling one job (`batch_size` 1) and acking it.

| Operation | Throughput | p50 ms | p99 ms |
|---|---|---|---|
| Enqueue | 2509 ok/s (2460 to 2581) | 10.21 (9.99 to 10.57) | 42.64 (39.00 to 44.61) |
| Pull | 538 jobs/s (528 to 657) for pull plus ack | 16.85 (14.73 to 17.62) | 222.83 (211.81 to 232.55) |
| Ack | same as pull | 11.95 (11.43 to 12.59) | 175.47 (169.99 to 183.38) |

Raw files are in [raw/queue-c32-j20000/](raw/queue-c32-j20000/).

### Where each number comes from

Each run writes `raw/<scenario>/run-<n>/harness.json`. The tables above read these fields.

| Column | Field in `harness.json` |
|---|---|
| Publishes/s, Deliveries/s | `publishes_per_s`, `deliveries_per_s` |
| WebSocket p50, p99 | `latency.p50_ms`, `latency.p99_ms` |
| Lost | `lost` |
| Enqueue throughput | `enqueue.ok_per_s` |
| Pull and ack throughput | `drain_jobs_per_s` |
| Queue p50, p99 | `enqueue.latency`, `pull.latency`, `ack.latency` |
| CPU cores in results.md | `cpu_cores`, `cpu_cores_enqueue`, `cpu_cores_drain` |
| Postgres work in results.md | `postgres_enqueue`, `postgres_drain` |

## What limits each number

The evidence comes from unreported runs in [profile/](profile/). They used the same scripts, plus a pprof listener added at build time.

**WebSocket capacity, the window rows.** The server serializes deliveries on one lock. `connection.(*Service).Send` calls `repository.Store` on every delivery (`internal/application/service/messaging/connection/service.go:126`). `Store` takes a write lock that all connections share (`internal/infrastructure/repository/messaging/connection/repository.go:30-36`). In the N=1000 window profile, 96% of mutex delay sits under `Send` ([mutex-top.txt](profile/ws-n1000-window/mutex-top.txt)). 78% of blocked time is in `sync.(*Mutex).Lock` ([block-top.txt](profile/ws-n1000-window/block-top.txt)). Deliveries/s stays between 191k and 242k across N of 100 and 1000 and windows of 4, 16, and 64 ([profile/ws-window-sweep/](profile/ws-window-sweep/)). A serial section predicts that flat ceiling. The host was also 8.6 to 9.4 of 10 cores busy ([results.md](results.md)), so host contention adds to the limit.

**WebSocket latency at a fixed rate, the rate rows.** p50 is stable within 4% across runs. p99 is not. It spans 17.7 to 51.4 ms at N=100 and 34.9 to 120.6 ms at N=1000. The source of the tail is not identified. Log level is ruled out. Two runs at `error` level gave p99 of 30.3 and 49.0 ms, and two at `info` gave 28.0 and 24.7 ms ([profile/ws-tail-loglevel/](profile/ws-tail-loglevel/)). In the rate runs, the harness's own publisher woke up 19 to 72 ms late at worst (`publisher_lag.max_ms`). So this host stalls processes for about as long as the tail. Treat rate-mode p99 as bounded by host noise on this machine.

**Queue enqueue.** The host was CPU-saturated, 9.86 of 10 cores busy, while the server used 1.21 cores ([results.md](results.md)). Postgres opened 624 new sessions per second. The server's pool keeps at most 10 idle connections (`internal/infrastructure/database/postgres/service.go:75-77`) for 32 concurrent clients. Connections above 10 therefore close and reopen, and each reopen starts a new Postgres backend. That mechanism is inferred from the config and the session count. Profile output is in [profile/queue-enqueue/](profile/queue-enqueue/).

**Queue pull and ack.** Postgres bounds the drain. In the drain profile, the server used 0.28 cores ([cpu-top.txt](profile/queue-drain/cpu-top.txt)), and 77% of its blocked time waited in `select` ([block-top.txt](profile/queue-drain/block-top.txt)). Postgres kept 14.2 backends active on average ([results.md](results.md)). Each pull runs the claim query in `ClaimPending` (`internal/infrastructure/repository/queue/job/repository.go:101-144`). The query sorts every pending job in the queue to take one. With 20,000 pending, one claim scans and sorts 20,000 rows in 10.9 ms ([claim-explain-20000.txt](profile/queue-drain/claim-explain-20000.txt)). With 2,000 pending, it sorts 2,000 rows in 2.0 ms ([claim-explain-2000.txt](profile/queue-drain/claim-explain-2000.txt)). Drain rate falls from 1282 jobs/s at a 2,000-job backlog to 717 at 10,000 and 490 at 30,000 ([profile/queue-depth-sweep/](profile/queue-depth-sweep/)). The reported drain rate therefore holds only for a 20,000-job backlog.

**Drain drift across rounds.** The drain rate fell each round, from 657 to 594, 538, 528, and 528 jobs/s. Machine busy stayed at 9.94 to 9.97 cores, and Postgres active backends rose from 11.2 to 14.8 (`cpu_cores_drain`, `postgres_drain`). `pmset -g therm` recorded no thermal or performance warning after the matrix. The cause is not identified. The per-run reset drops the database but keeps the Postgres process, so cluster-wide state is one candidate.

## Caveats

- The host is a developer laptop running other work. A VPN process (`PacketTunnel`) used 2.8 to 3.6 cores throughout (`cpu_cores`). The 1-minute load average at run start ranged from 24 to 77 (`meta.txt` in each run). Round-robin ordering spreads this noise across scenarios but does not remove it.
- The host is macOS on an Apple M2 Pro with 10 cores and 16 GiB. The server had all 10 cores, with no CPU limit and the default `GOMAXPROCS`.
- Postgres 14 runs natively. The deployment config uses CockroachDB (`qpub-deployment/local-testing/server.env:63`), so queue numbers there will differ.
- Logging is at `info` level with JSON output ([server.env](server.env)).
- The local Docker container `qpub-qp-server-3` was stopped during the runs, because it binds host ports 8091, 8111, and 8131.
- The server rejects a subscribe with error 500 "Failed to get or create channel" when many clients subscribe at once to a channel that does not exist yet. The harness subscribes one client first, then the rest, and retries a failed subscribe up to 3 times. The matrix runs needed 0 retries (`subscribe_retries`). This is a server bug and is not fixed here.
- `db-jobs.txt` counts 21,002 completed jobs per queue run. 21,000 come from the harness. The other 2 come from the server's minutely platform tasks (`_platform.queue:*:minutely`), which write to the same table and fire once per minute boundary.
- Postgres CPU in `results.md` comes from `ps` and is a lower bound, because short-lived backends exit between samples. The machine column comes from `iostat` and covers everything.
- The window sweep, depth sweep, and log-level runs used earlier builds of the harness. Those builds speak the same protocol but have no machine CPU column. They are evidence for the limiters, not baseline numbers.

## Method

- **Clean state per run.** `run.sh` drops and recreates the database, flushes Redis, restarts NATS with an empty store, and starts a fresh server process. The harness then provisions a tenant with unlimited limits through the control API on :8091.
- **Order.** `all.sh` runs every scenario once per round for 5 rounds.
- **Server build.** `CGO_ENABLED=0 go build ./cmd/server`, as in the Dockerfile.
- **WebSocket latency.** Each message carries its send time from the harness's monotonic clock. A subscriber records receive time minus send time. The publisher and the subscribers share one process and one clock.
- **Rate and window modes.** Rate mode publishes on a fixed schedule, independent of delivery. Window mode keeps at most W messages in flight, and a message counts as done when all N subscribers have it.
- **Delivery check.** The harness counts deliveries per message for every message published in the measured window, so lost and duplicate deliveries there are exact. In every run, deliveries equal messages in the window times N. The server's `msg:in` counter equals messages published in all 20 runs (`server_stats`). Its `msg:out` counter equals messages published times N in 16 runs. In the other 4 it is higher by 9, 100, 141, and 378. The harness does not count warmup deliveries per message, so the excess is either duplicate delivery during warmup or a server counting error. Which one is not identified.
- **Queue check.** The harness counts duplicate pulls and jobs never pulled, and both were 0 in every run. `db-jobs.txt` confirms the final job status in Postgres.
- **CPU.** `iostat` gives busy cores for the whole machine. `ps` CPU-time deltas attribute that load to processes. `pg_stat_database` deltas give Postgres sessions, active time, and commits.

## Reproduce

You need Go 1.26 plus Homebrew `postgresql@14` and `redis` on `PATH`. `deps.sh` installs nats-server v2.10.29 into `.run/bin`. Ports 8091, 8111, 8131, 55432, 56379, 54222, and 58222 must be free.

Full baseline, which rewrites `raw/` and `results.md`:

```sh
cd bench/baseline/go-edefc7c
ROUNDS=5 ./all.sh
./deps.sh down
```

One run of one scenario:

```sh
./build.sh && ./deps.sh up
./run.sh ws-n100-rate1000 1 ws -subs 100 -mode rate -rate 1000 -warmup 5s -duration 30s
```

Limiter evidence. The second argument of `profile.sh` is the delay in seconds before the 10 s profile starts.

```sh
./profile/profile.sh ws-n1000-window 14 ws -subs 1000 -mode window -window 16 -warmup 5s -duration 30s
./profile/profile.sh queue-enqueue 7 queue -jobs 40000 -c 32
./profile/profile.sh queue-drain 24 queue -jobs 40000 -c 32
./profile/claim-explain.sh 2000
./profile/claim-explain.sh 20000

# Window sweep, repeated for -subs 100 and 1000 and -window 4, 16, and 64.
RAW_DIR="$PWD/.run/explore" ./run.sh n100-w4 1 ws -subs 100 -mode window -window 4 -warmup 3s -duration 10s
# Depth sweep, repeated for -jobs 2000, 10000, and 30000.
RAW_DIR="$PWD/.run/explore" ./run.sh jobs-2000 1 queue -jobs 2000 -c 32
# Log-level comparison, two runs each with server.env and with the error-level env.
SERVER_ENV="$PWD/profile/ws-tail-loglevel/server-logerror.env" RAW_DIR="$PWD/.run/explore" \
  ./run.sh logerror 1 ws -subs 100 -mode rate -rate 1000 -warmup 5s -duration 30s
```

## Engines

`ENGINE` selects `go`, the default, or `rust`. `ENGINES` lists more than one engine. `all.sh` then runs every scenario on each engine inside the round. `GO_SRC` is the Go module `build.sh` compiles. It defaults to the repo root.

`RUN_ID` writes `raw/` and `results.md` under `bench/runs/<RUN_ID>/`. With more than one engine, each engine writes `bench/runs/<RUN_ID>/<engine>/`. With `RUN_ID` unset, `all.sh` rewrites `raw/` and `results.md` in this directory.

`ENGINE=rust` exits before the runs when `GO_SRC` has no `Cargo.toml`. A Rust run skips Postgres, Redis, and NATS, deletes `.run/srv` before start, and uses `.run/rust/bin/qpub-server`. `server.sh start` and `server.sh stop` are the only start and stop path. `run.sh` calls them.

After the drain, the queue scenario reads `GET /control/v1/tenants/:id/queues/:queue/jobs/counts` into `server_job_counts`. The bench queue completes 21,000 jobs, 20,000 measured and 1,000 warmup. `db-jobs.txt` is written for the Go engine. `summarize` prints the Postgres table only when a run recorded Postgres counters.

`qpub-bench gate <baseline-raw> <run-raw>` prints one line per cell. A throughput cell fails when the candidate median is below the baseline minimum. A latency cell fails when the median is above the baseline maximum. Lost deliveries fail when any run is above zero. The same command also fails a run with duplicate deliveries, duplicate pulls, unpulled jobs, subscribe retries, an incomplete run, or a server error line.

`tests/contract/run.sh go` builds the Go server, starts it with `server.sh`, and runs the contract tests. `tests/contract/run.sh rust` does the same for the Rust binary. GitHub CI does not run the contract suite; run it on your machine before merging phase work.

## Layout

- `harness/` is the load generator, `qpub-bench`. It is a separate Go module that speaks only the public WebSocket, REST, and control protocols, so it can measure any server implementation.
- `server.env` is the server config. `deps.sh`, `build.sh`, `server.sh`, `run.sh`, and `all.sh` drive the runs.
- `raw/build.txt` records the commit, source status, toolchain, host, and dependency versions.
- `raw/<scenario>/run-<n>/` holds `harness.json` with every number, `stdout.txt`, `meta.txt` with the command, start time, load average, and top CPU processes, `server-log-summary.txt`, and `db-jobs.txt` for queue runs.
- `raw/failures.txt` lists failed runs, and it is empty.
- `profile/` holds the unreported limiter runs. They include pprof profiles with `go tool pprof -top` output, the sweeps, the log-level comparison, and the claim query plans.
- `.run/` is scratch space for binaries, data directories, and logs, and it is ignored.

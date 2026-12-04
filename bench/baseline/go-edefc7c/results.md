WebSocket fan-out. Each cell is the median (min to max) across runs.

| Scenario | Complete runs | Publishes/s | Deliveries/s | p50 latency ms | p99 latency ms | Lost deliveries |
|---|---|---|---|---|---|---|
| [ws-n100-rate1000](raw/ws-n100-rate1000/) | 5/5 | 999 (999 to 999) | 99933 (99867 to 99933) | 0.51 (0.50 to 0.53) | 43.46 (17.66 to 51.40) | 0 (0 to 0) |
| [ws-n100-window16](raw/ws-n100-window16/) | 5/5 | 2172 (2143 to 2195) | 217176 (214268 to 219464) | 4.37 (4.32 to 4.46) | 12.47 (12.28 to 12.63) | 0 (0 to 0) |
| [ws-n1000-rate100](raw/ws-n1000-rate100/) | 5/5 | 100 (100 to 100) | 99867 (99867 to 99900) | 3.20 (3.11 to 3.32) | 40.99 (34.92 to 120.58) | 0 (0 to 0) |
| [ws-n1000-window16](raw/ws-n1000-window16/) | 5/5 | 224 (223 to 230) | 224242 (223236 to 230360) | 19.00 (17.84 to 19.52) | 94.28 (91.38 to 96.90) | 0 (0 to 0) |

CPU cores busy during the measured window, median across runs.

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [ws-n100-rate1000](raw/ws-n100-rate1000/) | 7.05 | 1.10 | 0.04 | 0.00 | 0.00 | 0.95 | 3.50 | 0.37 | 0.57 |
| [ws-n100-window16](raw/ws-n100-window16/) | 8.56 | 1.99 | 0.06 | 0.00 | 0.00 | 1.47 | 3.45 | 0.35 | 0.54 |
| [ws-n1000-rate100](raw/ws-n1000-rate100/) | 7.15 | 1.20 | 0.01 | 0.00 | 0.00 | 0.97 | 3.42 | 0.37 | 0.60 |
| [ws-n1000-window16](raw/ws-n1000-window16/) | 9.43 | 2.25 | 0.01 | 0.00 | 0.00 | 1.98 | 3.46 | 0.37 | 0.51 |

REST queue. Each cell is the median (min to max) across runs.

| Scenario | Complete runs | Enqueue ok/s | Enqueue p99 ms | Drain jobs/s (pull+ack) | Pull p99 ms | Ack p99 ms | Enqueue p50 ms | Pull p50 ms | Ack p50 ms |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) | 5/5 | 2509 (2460 to 2581) | 42.64 (39.00 to 44.61) | 538 (528 to 657) | 222.83 (211.81 to 232.55) | 175.47 (169.99 to 183.38) | 10.21 (9.99 to 10.57) | 16.85 (14.73 to 17.62) | 11.95 (11.43 to 12.59) |

CPU cores busy during each queue phase, median across runs.

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) enqueue | 9.86 | 1.21 | 0.14 | 0.15 | 0.00 | 0.15 | 3.36 | 0.40 | 0.61 |

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) drain | 9.96 | 0.49 | 0.03 | 0.03 | 0.00 | 0.07 | 2.83 | 0.42 | 0.56 |

Postgres work per queue phase from pg_stat_database, median across runs.

| Scenario | Phase | New sessions/s | Avg active backends | Commits/s |
|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) | enqueue | 624 | 1.6 | 17971 |
| [queue-c32-j20000](raw/queue-c32-j20000/) | drain | 81 | 14.2 | 6010 |


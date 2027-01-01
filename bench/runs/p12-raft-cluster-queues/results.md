WebSocket fan-out. Each cell is the median (min to max) across runs.

| Scenario | Complete runs | Publishes/s | Deliveries/s | p50 latency ms | p99 latency ms | Lost deliveries |
|---|---|---|---|---|---|---|
| [ws-n100-rate1000](raw/ws-n100-rate1000/) | 5/5 | 999 (999 to 999) | 99933 (99933 to 99933) | 0.42 (0.41 to 0.44) | 10.62 (0.89 to 16.55) | 0 (0 to 0) |
| [ws-n100-window16](raw/ws-n100-window16/) | 5/5 | 1328 (1312 to 1334) | 132797 (131213 to 133418) | 11.65 (11.62 to 11.76) | 13.28 (13.00 to 14.23) | 0 (0 to 0) |
| [ws-n1000-rate100](raw/ws-n1000-rate100/) | 5/5 | 100 (100 to 100) | 99900 (99900 to 99933) | 4.45 (4.40 to 4.75) | 23.91 (16.12 to 123.38) | 0 (0 to 0) |
| [ws-n1000-window16](raw/ws-n1000-window16/) | 5/5 | 116 (115 to 117) | 116411 (114752 to 116950) | 132.81 (132.35 to 133.36) | 142.33 (140.55 to 173.72) | 0 (0 to 0) |

CPU cores busy during the measured window, median across runs.

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [ws-n100-rate1000](raw/ws-n100-rate1000/) | 6.28 | 0.68 | 0.00 | 0.00 | 0.00 | 1.03 | 3.20 | 0.00 | 0.71 |
| [ws-n100-window16](raw/ws-n100-window16/) | 6.79 | 0.91 | 0.00 | 0.00 | 0.00 | 1.34 | 3.30 | 0.00 | 0.54 |
| [ws-n1000-rate100](raw/ws-n1000-rate100/) | 6.78 | 0.77 | 0.00 | 0.00 | 0.00 | 1.45 | 3.30 | 0.00 | 0.52 |
| [ws-n1000-window16](raw/ws-n1000-window16/) | 7.09 | 0.93 | 0.00 | 0.00 | 0.00 | 1.54 | 3.34 | 0.00 | 0.58 |

REST queue. Each cell is the median (min to max) across runs.

| Scenario | Complete runs | Enqueue ok/s | Enqueue p99 ms | Drain jobs/s (pull+ack) | Pull p99 ms | Ack p99 ms | Enqueue p50 ms | Pull p50 ms | Ack p50 ms |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) | 5/5 | 349 (315 to 384) | 124.23 (111.16 to 158.65) | 195 (170 to 206) | 114.84 (109.41 to 126.92) | 116.00 (108.10 to 121.96) | 93.52 (81.35 to 100.63) | 81.84 (78.23 to 96.19) | 82.04 (77.54 to 95.79) |

CPU cores busy during each queue phase, median across runs.

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) enqueue | 5.02 | 0.24 | 0.00 | 0.00 | 0.00 | 0.11 | 3.27 | 0.00 | 0.89 |

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) drain | 5.05 | 0.27 | 0.00 | 0.00 | 0.00 | 0.12 | 3.23 | 0.00 | 0.87 |


WebSocket fan-out. Each cell is the median (min to max) across runs.

| Scenario | Complete runs | Publishes/s | Deliveries/s | p50 latency ms | p99 latency ms | Lost deliveries |
|---|---|---|---|---|---|---|
| [ws-n100-rate1000](raw/ws-n100-rate1000/) | 5/5 | 999 (999 to 999) | 99933 (99900 to 99933) | 0.61 (0.50 to 0.75) | 193.41 (140.43 to 396.11) | 0 (0 to 0) |
| [ws-n100-window16](raw/ws-n100-window16/) | 5/5 | 1300 (1282 to 1354) | 130037 (128195 to 135441) | 11.01 (10.56 to 11.20) | 34.91 (24.64 to 41.57) | 0 (0 to 0) |
| [ws-n1000-rate100](raw/ws-n1000-rate100/) | 5/5 | 100 (99 to 100) | 99900 (99470 to 99900) | 5.84 (5.62 to 7.03) | 181.65 (162.57 to 280.30) | 0 (0 to 0) |
| [ws-n1000-window16](raw/ws-n1000-window16/) | 5/5 | 119 (115 to 124) | 119407 (114747 to 124309) | 120.98 (117.22 to 123.68) | 319.37 (312.02 to 355.20) | 0 (0 to 0) |

CPU cores busy during the measured window, median across runs.

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [ws-n100-rate1000](raw/ws-n100-rate1000/) | 7.03 | 0.69 | 0.00 | 0.00 | 0.00 | 1.03 | 2.74 | 0.00 | 1.78 |
| [ws-n100-window16](raw/ws-n100-window16/) | 8.31 | 0.91 | 0.00 | 0.00 | 0.00 | 1.63 | 2.70 | 0.00 | 2.47 |
| [ws-n1000-rate100](raw/ws-n1000-rate100/) | 7.42 | 0.80 | 0.00 | 0.00 | 0.00 | 1.16 | 2.73 | 0.00 | 2.07 |
| [ws-n1000-window16](raw/ws-n1000-window16/) | 8.20 | 0.92 | 0.00 | 0.00 | 0.00 | 1.42 | 2.67 | 0.00 | 2.44 |

REST queue. Each cell is the median (min to max) across runs.

| Scenario | Complete runs | Enqueue ok/s | Enqueue p99 ms | Drain jobs/s (pull+ack) | Pull p99 ms | Ack p99 ms | Enqueue p50 ms | Pull p50 ms | Ack p50 ms |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) | 5/5 | 162 (159 to 203) | 642.48 (555.30 to 675.14) | 91 (90 to 96) | 586.53 (557.90 to 613.66) | 599.44 (555.45 to 679.54) | 138.82 (108.62 to 146.63) | 123.27 (121.99 to 130.12) | 121.95 (116.04 to 123.78) |

CPU cores busy during each queue phase, median across runs.

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) enqueue | 5.52 | 0.07 | 0.00 | 0.00 | 0.00 | 0.04 | 2.84 | 0.00 | 2.46 |

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) drain | 5.47 | 0.07 | 0.00 | 0.00 | 0.00 | 0.04 | 2.84 | 0.00 | 2.40 |


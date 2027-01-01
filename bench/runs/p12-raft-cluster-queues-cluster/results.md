WebSocket fan-out. Each cell is the median (min to max) across runs.

| Scenario | Complete runs | Publishes/s | Deliveries/s | p50 latency ms | p99 latency ms | Lost deliveries |
|---|---|---|---|---|---|---|
| [ws-n100-rate1000](raw/ws-n100-rate1000/) | 5/5 | 999 (999 to 999) | 99933 (99900 to 99933) | 0.48 (0.41 to 0.52) | 16.25 (1.46 to 105.36) | 0 (0 to 0) |
| [ws-n100-window16](raw/ws-n100-window16/) | 5/5 | 1272 (1044 to 1317) | 127229 (104399 to 131742) | 12.15 (11.74 to 12.88) | 14.91 (14.13 to 45.43) | 0 (0 to 0) |
| [ws-n1000-rate100](raw/ws-n1000-rate100/) | 5/5 | 100 (100 to 100) | 99900 (99900 to 99900) | 5.00 (4.61 to 5.47) | 79.33 (25.76 to 93.28) | 0 (0 to 0) |
| [ws-n1000-window16](raw/ws-n1000-window16/) | 5/5 | 113 (106 to 115) | 112654 (105992 to 114719) | 136.81 (132.29 to 143.59) | 167.94 (154.10 to 207.88) | 0 (0 to 0) |

CPU cores busy during the measured window, median across runs.

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [ws-n100-rate1000](raw/ws-n100-rate1000/) | 6.70 | 0.71 | 0.00 | 0.00 | 0.00 | 1.08 | 3.22 | 0.00 | 0.94 |
| [ws-n100-window16](raw/ws-n100-window16/) | 7.24 | 0.90 | 0.00 | 0.00 | 0.00 | 1.44 | 3.16 | 0.00 | 1.06 |
| [ws-n1000-rate100](raw/ws-n1000-rate100/) | 7.17 | 0.81 | 0.00 | 0.00 | 0.00 | 1.47 | 3.21 | 0.00 | 1.02 |
| [ws-n1000-window16](raw/ws-n1000-window16/) | 7.59 | 0.90 | 0.00 | 0.00 | 0.00 | 1.54 | 3.08 | 0.00 | 1.16 |

REST queue. Each cell is the median (min to max) across runs.

| Scenario | Complete runs | Enqueue ok/s | Enqueue p99 ms | Drain jobs/s (pull+ack) | Pull p99 ms | Ack p99 ms | Enqueue p50 ms | Pull p50 ms | Ack p50 ms |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) | 5/5 | 167 (146 to 173) | 241.04 (236.23 to 439.75) | 77 (71 to 84) | 268.51 (254.64 to 458.26) | 276.49 (264.11 to 482.82) | 189.02 (182.96 to 217.59) | 205.29 (184.10 to 219.43) | 206.36 (183.73 to 218.77) |

CPU cores busy during each queue phase, median across runs.

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) enqueue | 5.45 | 0.40 | 0.00 | 0.00 | 0.00 | 0.05 | 2.95 | 0.00 | 1.41 |

| Scenario | machine (iostat) | qpub-server | nats-server | postgres (ps, lower bound) | redis-server | harness | VPN (PacketTunnel) | Docker VM | other |
|---|---|---|---|---|---|---|---|---|---|
| [queue-c32-j20000](raw/queue-c32-j20000/) drain | 5.19 | 0.39 | 0.00 | 0.00 | 0.00 | 0.05 | 2.91 | 0.00 | 1.10 |


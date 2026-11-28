# Initial smoke run - 2026-11-28

User-provided local Docker run, commit de43032f0ed5ddc04853a95780fd3e738ec52a9a.

Onecable built in release mode. AnyCable image pulled but did not start: host port 8082 already allocated. No comparative conclusion is possible.

| Room subscribers | Connections | Connect ms | Deliveries | p50 ms | p95 ms | p99 ms |
|---:|---:|---:|---:|---:|---:|---:|
| 10 | 11 | 147.07 | 50 | 2.94 | 11.47 | 24.20 |
| 100 | 101 | 168.16 | 500 | 3.45 | 9.32 | 18.58 |
| 1000 | 1001 | 856.24 | 5000 | 10.54 | 67.16 | 71.07 |

All three Onecable runs passed fan-out, isolation, private delivery and reconnect. Docker stats observed afterward: 0.00% CPU, 129.1 MiB of 512 MiB, 3 PIDs. Not peak memory, process RSS or memory per active connection. No repeat trials or hardware metadata were supplied.

Hypothesis to test separately: tungstenite's default 128 KiB read buffer per connection and allocator retention may contribute to memory after a large connection run. Measure cold baseline, held connections and post-close memory before changing buffers; compare a 4 KiB configuration separately. See https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocketConfig.html.

# Standalone comparison with AnyCable OSS - 2026-11-28

Source: https://github.com/sergii/onecable/actions/runs/46094119217/job/140821468876
Commit e8940c0f5b1e67f48113af7ececf8d39310741b5. All nine trials passed. One hosted Linux runner; one trial per variant/count. AnyCable 1.6.22 OSS; public standalone pub/sub; 2 CPU / 512 MiB limits. No Rails RPC.

| Variant | Subscribers | Held RSS bytes | Held cgroup bytes | Incremental RSS bytes/socket | Connect ms | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Onecable 4 KiB | 10 | 4431872 | 1486848 | 16012 | 59.68 | 1.408 | 7.365 | 7.402 |
| AnyCable OSS | 10 | 26832896 | 6946816 | 203683 | 64.64 | 1.443 | 7.845 | 7.881 |
| Onecable 128 KiB | 10 | 5894144 | 3145728 | 147456 | 61.87 | 1.348 | 7.639 | 7.673 |
| Onecable 4 KiB | 100 | 5083136 | 2617344 | 9246 | 127.49 | 2.308 | 9.160 | 9.493 |
| AnyCable OSS | 100 | 29200384 | 10084352 | 51950 | 148.32 | 2.308 | 9.200 | 9.594 |
| Onecable 128 KiB | 100 | 18419712 | 15990784 | 140318 | 140.55 | 2.408 | 9.127 | 9.439 |
| Onecable 4 KiB | 1000 | 11624448 | 13082624 | 7439 | 602.96 | 8.662 | 20.896 | 24.622 |
| AnyCable OSS | 1000 | 51009536 | 35530752 | 27070 | 625.85 | 7.655 | 22.306 | 25.814 |
| Onecable 128 KiB | 1000 | 142782464 | 144400384 | 138458 | 643.18 | 11.619 | 21.289 | 24.733 |

Each count includes one additional isolated socket. At 1001 connections Onecable 4 KiB uses 77.2% less process RSS and 63.2% less cgroup memory than AnyCable in this scenario. Held CPU cores 0.004325 vs 0.020404; this is idle-with-heartbeats, not broadcast CPU. Latency is broadly comparable in this run, not evidence of an overall winner. No capacity, durability, production parity or maximum throughput claim.

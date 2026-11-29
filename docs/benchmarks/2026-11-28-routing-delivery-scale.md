# Routing, shared serialization and 10k capacity - 2026-11-28

## Indexed routing
Source: https://github.com/sergii/onecable/actions/runs/46094649204/job/140823127653
All nine trials passed. 1,001 connections, 100 rooms, 100 broadcasts, 1,000 measured deliveries per trial. Medians across three trials (not pooled percentiles).

| Variant | Held RSS bytes | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|
| Global | 11845632 | 1.129422 | 1.814481 | 4.279025 |
| Indexed | 14450688 | 0.778452 | 1.184681 | 1.924092 |
| AnyCable OSS | 52441088 | 0.692694 | 1.242608 | 3.132443 |

Indexed reduces median trial p99 by about 55% versus global, at about 22% more held RSS. Held CPU is not broadcast CPU.

## Shared delivery
Source: https://github.com/sergii/onecable/actions/runs/46094800269/job/140823591677
All nine trials passed. 1,001 connections, one room, 30 broadcasts, 4 KiB text, warmup, 30,000 measured deliveries per trial. Medians across three trials.

| Variant | Publish ms | Publish CPU usec | p50 ms | p95 ms | p99 ms |
|---|---:|---:|---:|---:|---:|
| Individual | 451.917 | 452850 | 7.164533 | 15.896055 | 26.394347 |
| Shared | 379.113 | 270916 | 6.331091 | 13.252929 | 19.721260 |
| AnyCable OSS | 687.830 | 447006 | 11.044010 | 24.660108 | 32.478488 |

Shared delivery reduced observed publish CPU time by 40.2% vs individual, p99 by 25.3%, elapsed publication by 16.1%. CPU measurements use host-side runner log markers and are approximate.

## 10k sparse capacity
Source: https://github.com/sergii/onecable/actions/runs/46094961193/job/140824098390
All three variants passed; one trial per variant, 10,001 simultaneous connections, 100 rooms, 100 measured broadcasts, 256-byte text, 10,000 measured deliveries; no OOM. Same Linux runner, 2 CPU / 512 MiB server limits.

| Variant | Held RSS bytes | Held cgroup bytes | Connect ms | p50 ms | p95 ms | p99 ms | Publish CPU usec | Publish ms |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Global/individual | 77770752 | 114409472 | 4455.756 | 10.307974 | 17.760691 | 19.041096 | 3499571 | 2338.350 |
| Indexed/shared | 104603648 | 141283328 | 4657.028 | 1.798892 | 2.513340 | 3.350378 | 273540 | 1113.340 |
| AnyCable OSS | 287784960 | 309481472 | 4579.544 | 1.604768 | 2.237517 | 4.315059 | 314675 | 1087.889 |

Decision: make indexed/shared default in library, executable and Compose; keep explicit baseline switches. Indexed raises connection memory but sharply improves sparse publication. Dense fan-out and paced 10k stability are follow-up probes. No claims about max sustainable throughput, 100k capacity, long-term leaks, durable delivery or full Rails compatibility.

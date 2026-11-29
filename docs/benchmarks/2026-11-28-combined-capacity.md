# Combined profile capacity - 2026-11-28

All capacity trials passed, with zero missing measured deliveries. 2 CPU / 4 GiB server limit; one trial per profile at each connection count.

| Count | Indexed RSS bytes | Compact RSS bytes | Low memory RSS bytes |
|---:|---:|---:|---:|
| 50010 | 517517312 | 442327040 | 432746496 |
| 100020 | 1016414208 | 861847552 | 840077312 |

100k held cgroup bytes: indexed 1407352832, compact 1252372480, low memory 1230622720. Low memory held RSS 801.16 MiB, 17.35% below paired control; target 750 MiB not met. No default promotion pending dense/sparse throughput review.

Sources:
- https://github.com/sergii/onecable/actions/runs/46098334541/job/140834809041
- https://github.com/sergii/onecable/actions/runs/46098334541/job/140834809045

Standalone pub/sub workload only; not Rails RPC performance.

## Dense and sparse fan-out (10k)
Source: https://github.com/sergii/onecable/actions/runs/46098334541/job/140834809053
All 18 trials passed, three repeats per condition. Combined with six capacity trials, all 24 passed.

| Metric (median) | Standard | Compact | Low memory |
|---|---:|---:|---:|
| Dense RSS bytes | 105897984 | 90505216 | 87732224 |
| Dense observed deliveries/sec | 62306.162 | 65793.630 | 64764.707 |
| Dense p99 ms | 168.595 | 160.497 | 169.568 |
| Sparse RSS bytes | 105971712 | 90562560 | 87875584 |
| Sparse observed deliveries/sec | 9226.164 | 9259.970 | 9274.199 |
| Sparse p99 ms | 4.403 | 4.110 | 3.984 |

Low memory is a candidate, not the default. Target not met; stop standalone tuning for now and prioritize real Rails integration.

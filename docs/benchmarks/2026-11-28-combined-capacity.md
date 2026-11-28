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

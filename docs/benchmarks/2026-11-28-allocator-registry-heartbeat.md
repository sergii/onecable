# Allocator, small registry and heartbeat evidence - 2026-11-28

## Allocators
Source: https://github.com/sergii/onecable/actions/runs/46096947447/job/140830380461

All 12 trials passed: three dense 10k trials per allocator and one 50k capacity trial per allocator. Verified identical binary SHA-256 a35464cce3888852e944552dd1c2435f4e4ee50735cf21f13dcfb6d76f20b680 and expected allocator mappings. Indexed router, shared delivery, 4 KiB read buffer.

| Metric | glibc | jemalloc | mimalloc |
|---|---:|---:|---:|
| 10k held RSS bytes (median) | 104587264 | 107634688 | 106160128 |
| 10k observed deliveries/sec (median) | 59482.724 | 58360.644 | 50351.780 |
| 10k p99 ms (median) | 190.461 | 193.787 | 201.755 |
| 50k held RSS bytes | 507518976 | 515211264 | 514887680 |
| 50k peak sampled RSS bytes | 529833984 | 537341952 | 537317376 |
| 50k held cgroup bytes | 701296640 | 707522560 | 708374528 |
| 50k final post-close RSS bytes | 521187328 | 435408896 | 135405568 |

Keep glibc default. Mimalloc retained substantially less RSS near the end of the 30-second post-close sample period, but its active RSS was higher and dense throughput median lower. Repeated connect/disconnect cycles and longer holds are required to confirm the trade-off. Retained RSS is not proof of a memory leak.

## Small registries
Source: https://github.com/sergii/onecable/actions/runs/46097884374/job/140833355390

All eight trials passed. Three sparse 10k trials and one 50k capacity trial per variant.

| Metric | Indexed | Small registry |
|---|---:|---:|
| 10k held RSS bytes (median) | 105897984 | 103129088 |
| 10k observed deliveries/sec (median) | 9275.515 | 9276.471 |
| 10k p99 ms (median) | 4.972 | 2.829 |
| 50k held RSS bytes | 509501440 | 496492544 |
| 50k held cgroup bytes | 703303680 | 690143232 |

50k RSS reduction 2.55%; retain as low-memory candidate. Single subscription per target connection; no claim for 64-subscription workloads.

## Shared heartbeat
Source: https://github.com/sergii/onecable/actions/runs/46098120458/job/140834126272

Both 50k capacity trials passed with zero clients without heartbeat; 30-second hold; one trial per mode.

| Metric | Individual | Shared |
|---|---:|---:|
| Held CPU cores | 0.365549 | 0.340072 |
| Held RSS bytes | 515158016 | 518770688 |
| Held cgroup bytes | 708825088 | 712450048 |
| Total heartbeat frames including setup and drain | 702582 | 699875 |

Hold CPU was 6.97% lower in this trial, but RSS increased. Keep individual encoding default pending replication. Total heartbeat counts include setup/drain and are not a hold-phase throughput measure.

## Combined profile
Run https://github.com/sergii/onecable/actions/runs/46098334541 (test and Docker lab checks passed; performance jobs in progress at this snapshot). No default promotion before evidence review. Standalone capacity does not establish production or Rails compatibility.

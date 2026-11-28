# Compact queue and write-buffer evidence - 2026-11-28

Compact queue source: https://github.com/sergii/onecable/actions/runs/46096600561/job/140829257288
All six 10k dense fan-out trials passed; three repeats per mode, 200,000 deliveries per trial.

| Metric (median) | Indexed | Indexed compact |
|---|---:|---:|
| Held RSS bytes | 104693760 | 89026560 |
| Held cgroup bytes | 141254656 | 125595648 |
| Publication CPU usec | 5064393 | 4992405 |
| Observed deliveries/sec | 59020.658 | 55945.472 |
| p99 ms | 190.140 | 191.428 |

50,010 connections, one capacity trial per mode, 50,000 deliveries each, no failures. Indexed held RSS 507494400 bytes vs compact 430628864 (15.15% reduction), cgroup 701173760 vs 624205824, sampled peak RSS 529764352 vs 452915200. Compact mode reduces memory but dense throughput median was 5.2% lower; retain opt-in pending combined experiments.

Write-buffer source: https://github.com/sergii/onecable/actions/runs/46097209409/job/140831202550
All nine 10k dense fan-out trials passed.

| Threshold | Held RSS bytes (median) | Deliveries/sec (median) | p99 ms (median) |
|---|---:|---:|---:|
| Default | 105185280 | 51905.611 | 209.064 |
| 0 | 105992192 | 52797.564 | 209.693 |
| 4096 | 106090496 | 55552.564 | 204.857 |

No demonstrated memory improvement. Keep upstream default. Throughput/latency differences require more evidence to justify a change.

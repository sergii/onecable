# Subscription interning and lazy queue evidence - 2026-11-28

## Interning
Source: https://github.com/sergii/onecable/actions/runs/46097363672/job/140831696992
Six 10k trials (three per variant) and two 50k capacity trials passed. Same indexed router, shared encoding, 4 KiB read buffer, 100 rooms.

| Metric | Owned | Interned |
|---|---:|---:|
| 10k median held RSS bytes | 105861120 | 103993344 |
| 10k median observed deliveries/sec | 9236.697 | 9250.996 |
| 10k median p99 ms | 3.327 | 3.408 |
| 50k held RSS bytes | 510271488 | 500547584 |
| 50k held cgroup bytes | 704045056 | 694251520 |

50k held RSS reduction 1.91%. Keep opt-in; high-cardinality performance unverified.

## Lazy queues
Source: https://github.com/sergii/onecable/actions/runs/46097471194/job/140832039586
All four capacity trials passed, 50,010 sockets each (including ten isolated sentinels).

| Active target subscribers | Eager RSS bytes | Lazy RSS bytes | Eager cgroup bytes | Lazy cgroup bytes |
|---:|---:|---:|---:|---:|
| 10000 | 482545664 | 393838592 | 676257792 | 587362304 |
| 50000 | 512208896 | 519393280 | 705888256 | 713105408 |

18.38% RSS reduction for the mixed workload; no reduction for fully subscribed sockets. Single trial per condition; no universal performance claim. Keep opt-in; only never-subscribed connections avoid queue allocation.

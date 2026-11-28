# Real Rails comparative benchmark - 2026-11-28

Source: [CI run #43](https://github.com/sergii/onecable/actions/runs/46101335687/job/140844222621), commit 37ec655d935077abe08e6fb324afa0e5f11d9436. All seven CI jobs passed. All 12 trials passed: 3 smoke trials with 101 connections, 9 trials with 1001 connections. 186000 measured broadcast deliveries, zero invalid, duplicate or unexpected closed connections. Includes the isolated Bob subscriber; Alice receives all 20 measured broadcasts.

## 1001 connections (median of three trials)

| Metric | Native Action Cable | AnyCable OSS | Onecable |
|---|---:|---:|---:|
| Connect and subscribe (ms) | 3319.70 | 3542.98 | 3436.31 |
| Channel action p50 (ms) | 0.91 | 9.35 | 8.58 |
| Channel action p99 (ms) | 7.99 | 14.10 | 11.05 |
| Broadcast p50 (ms) | 43.32 | 7.26 | 6.76 |
| Broadcast p95 (ms) | 78.00 | 14.44 | 13.62 |
| Broadcast p99 (ms) | 85.97 | 16.50 | 15.62 |
| Observed deliveries/s | 11901.04 | 62656.32 | 66301.39 |
| Server RSS (MiB) | 133.44 | 168.15 | 124.54 |
| Server + publisher RSS (MiB) | 200.24 | 247.16 | 204.36 |
| Server broadcast CPU (s) | 1.63 | 0.35 | 0.33 |
| Server + publisher broadcast CPU (s) | 1.65 | 0.37 | 0.35 |

## Held component RSS (MiB; median)

| Component | Native | AnyCable | Onecable |
|---|---:|---:|---:|
| rails_transport | 124.53 | - | - |
| rails_rpc | - | 96.52 | 96.62 |
| transport | - | 62.75 | 19.00 |
| broker | 8.88 | 8.88 | 8.88 |
| publisher | 66.84 | 79.25 | 79.73 |

## Interpretation

Onecable observed broadcast rate is 5.57x native and 1.06x AnyCable. Rust transport RSS is 69.72% below Go transport RSS. Server-only RSS is 25.94% below AnyCable; publisher-inclusive RSS is 17.32% below AnyCable. Native has faster direct channel actions and lower publisher-inclusive RSS than Onecable. These are actual closed-loop workload observations, not maximum throughput or production capacity. Independent per-metric medians do not necessarily describe one trial; per-component medians need not sum to the median total. RSS can count shared pages twice; CPU tick resolution is coarse for short intervals. Two server-affinity CPUs and two client-affinity CPUs, no aggregate memory cap. Same fixture and rotated order, three trials only. Previous revision results not pooled.

Images: Redis sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe; AnyCable sha256:97157c28dd8aacba3d597db67a162d5a325d4831f7e2bedd2cb38022318375cd. Ruby 3.3.6, Rails 7.2.2.1, Node 22.16.0. See [methodology](rails-comparison-methodology.md) and [raw JSON](2026-11-28-real-rails-comparison.json).

Next: 10k authenticated connections, independently validate admission and memory before ranking; retain native action latency as a separate metric.

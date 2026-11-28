# WebSocket read buffer A/B - 2026-11-28

Source: https://github.com/sergii/onecable/actions/runs/46094069550/job/140821317565
Source commit: 9274d5cd63293bdea23b693c92afdbc29c7bf190.
One Linux runner; same release image for both variants; 2 CPU and 512 MiB limits; one trial per count; six-second hold. The historical library default was 128 KiB. Only the read buffer changed. AnyCable failed the handshake in this older run and must not be included in its performance comparison.

| Variant | Room subscribers | Total sockets | Idle RSS bytes | Hold RSS bytes | Post-close RSS bytes | Hold cgroup bytes | Incremental RSS bytes/socket | p50 ms | p95 ms | p99 ms | Deliveries |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 128 KiB | 10 | 11 | 4149248 | 5783552 | 4452352 | 3158016 | 148573 | 1.748 | 10.704 | 10.819 | 50 |
| 4 KiB | 10 | 11 | 4255744 | 4456448 | 4476928 | 1847296 | 18246 | 1.886 | 10.005 | 10.097 | 50 |
| 128 KiB | 100 | 101 | 4124672 | 18313216 | 4820992 | 15732736 | 140481 | 4.275 | 13.024 | 13.778 | 500 |
| 4 KiB | 100 | 101 | 4186112 | 5124096 | 5173248 | 2625536 | 9287 | 3.361 | 12.701 | 13.492 | 500 |
| 128 KiB | 1000 | 1001 | 4100096 | 142721024 | 7753728 | 144168960 | 138482 | 16.853 | 36.525 | 42.575 | 5000 |
| 4 KiB | 1000 | 1001 | 4153344 | 11624448 | 11882496 | 12759040 | 7464 | 14.577 | 34.617 | 39.952 | 5000 |

All six Onecable trials passed. At 1001 sockets total held RSS dropped by approximately 91.9%; incremental RSS/socket dropped from 135.24 KiB to 7.29 KiB. Post-close memory is a short measurement, not a leak test. Latency is an HTTP-publication-to-client observation including Node and network overhead; no general latency improvement is established. Decision: default to 4 KiB, retain explicit 128 KiB control, test messages larger than the new buffer. Further repetitions, payload sweeps, and the corrected AnyCable run are required.

# Comparison lab

Use native bin/run for fast development. Use bin/lab up for both engines in Linux containers on the same Docker host. The official AnyCable OSS 1.6 image is configurable with ANYCABLE_IMAGE. The 1.6 tag is mutable; record image digests and Rust build toolchain for published benchmarks. No Pro code or license is used.

- Lab UI: http://localhost:8099
- Onecable manual Playground: http://localhost:8081/playground
- AnyCable WebSocket: ws://localhost:8099/anycable/cable (through Lab gateway; no host port 8082 required)
- bin/lab test 10 (or 100, 1000): direct container-to-container runner, no browser proxy
- bin/lab stats: real container CPU, memory and networking
- bin/lab status: both engines' readiness
- bin/lab test 1000 30: hold each engine's active subscriptions for 30 seconds before publishing, to sample resource usage
- bin/lab down: stop without deleting source

Both servers have 2 CPU and 512 MiB limits and equal file descriptor limits. The comparison uses public $pubsub subscriptions and HTTP broadcasts with the same payload, five sequential broadcasts, room isolation and reconnect. The result counts expected deliveries and measures latency from the start of HTTP publication to client receipt. Tests fail on missing delivery. The browser includes reverse-proxy and browser overhead. The CLI excludes that proxy, but still measures publisher and client overhead. These are smoke tests, not saturated throughput benchmarks. Do not compare native debug Onecable against release AnyCable.

Local only: unauthenticated servers, all published ports bound to loopback. Do not deploy publicly. The comparison does not include Rails RPC, Turbo, distributed state, official Action Cable client or durable delivery. Both engines must implement equivalent functionality before full Rails benchmarks.

References: https://docs.anycable.io/quickstart and https://docs.anycable.io/anycable-go/options.

Startup checks require both health endpoints through the gateway. The AnyCable server is internal to the Compose network; CLI tests use internal service DNS. If a host port conflict occurs on 8081 or 8099, inspect existing listeners rather than stopping unrelated containers.

## Linux resource benchmark

Run on a clean Linux host with Docker and cgroup v2:

    docker compose build onecable
    docker compose --profile tools pull anycable runner
    python3 lab/benchmark.py --counts 10 100 1000 --hold 6
    python3 lab/benchmark.py --counts 1000 --repeats 3 --hold 10

The script recreates each tested container between trials; it compares an explicit 131072-byte read buffer (historical baseline), a 4096-byte read buffer (Onecable default), and official AnyCable OSS. The write buffer remains unchanged. It records process RSS, cgroup memory, anonymous/file/socket memory, sampled CPU usage and the existing end-to-end latency metrics. Missing measurements are null. Raw time series and summary JSON are saved under benchmark-results/ (ignored by Git), and CI uploads the artifacts. These short tests are preliminary, not capacity or sustained throughput measurements. Hosted CI hardware varies; compare variants within the same job. The sampler targets direct Docker networking on Linux and is not intended for Docker Desktop on macOS.

AnyCable is intentionally in public mode on the internal lab network. Its upstream origin allowlist is disabled for direct non-browser runners; the loopback gateway rejects non-local browser Origin headers on publishing and WebSocket routes. This is not production authentication.

Onecable now defaults to a 4 KiB WebSocket read buffer. Set ONECABLE_READ_BUFFER_BYTES=131072 to reproduce the old default. This does not change the 16 KiB incoming frame/message limit. See [first buffer experiment](benchmarks/2026-11-28-read-buffer-ab.md).

## Stream-indexed routing experiment

`ONECABLE_ROUTING=indexed` is now the default after the routing and 10k capacity experiments. `ONECABLE_ROUTING=global` is retained as the historical control. `ONECABLE_ROUTING=indexed` uses a room-to-connection registry and bounded per-connection queues. Distinct identifiers sharing a room use one queue membership; disconnect drops all memberships. Queue overflow signals a disconnect, not silent recovery. The first index uses a single synchronous mutex; no lock spans an await. This is not yet a sharded production router.

The routing experiment ran three variants (global, indexed, AnyCable), three repetitions at 1000 subscribers across 100 rooms, with identical 4 KiB Onecable read buffers. The sparse workload targets 10 subscribers per publication instead of waking 1000 unrelated connections. A single-room workload remains available. Run `python3 lab/benchmark.py --suite routing --counts 1000 --rooms 100 --repeats 3 --hold 6`. Latency includes runner and network; held CPU is not publication CPU. See the [validated optimization report](benchmarks/2026-11-28-routing-delivery-scale.md).

## Shared delivery experiment

`ONECABLE_DELIVERY=shared` is now the default; `ONECABLE_DELIVERY=individual` remains available as the control. `ONECABLE_DELIVERY=shared` stores an immutable payload in an Arc and lazily caches complete encoded frames per exact opaque identifier (up to 16 distinct identifiers per event; additional identifiers are encoded without caching). Axum Utf8Bytes clones share encoded bytes. The cache lock never spans socket I/O. This is not zero-copy networking. Both routing modes support both delivery modes. The dense benchmark fixes indexed routing and 4 KiB read buffers, runs 30 measured broadcasts of 4 KiB text after warmup, and records publish-window CPU in addition to end-to-end latency. CPU markers are observed by the host from runner logs, not exact in-process instrumentation. Run `python3 lab/benchmark.py --suite serialization --counts 1000 --rooms 1 --repeats 3 --hold 6 --rounds 30 --payload-bytes 4096 --warmup`. See the validated optimization report for results.

## 10,000-connection capacity probe

The scale suite tests three full configurations: Onecable global/individual (baseline), Onecable indexed/shared (candidate), and AnyCable OSS, all with the same 2 CPU / 512 MiB server limits. Both Onecable variants use 4 KiB read buffers. The candidate passed the sparse 10k probe and became the default. Explicit benchmark configuration preserves the old baseline. The CLI permits up to 10,000 room subscribers plus an isolated sentinel; the browser UI remains capped at 1,000.

    python3 lab/benchmark.py --suite scale --counts 10000 --rooms 100 --repeats 1 --hold 10 --rounds 100 --payload-bytes 256 --batch-size 100 --warmup

This is a capacity probe: 100 rooms of 100 subscribers, one warmup publication per room, 100 measured publications, 10,000 expected measured deliveries, no duplicates or cross-room delivery, and reconnect validation. Runner checks the expected delivery count, room membership and liveness. The other engine is stopped during each trial. A named runner is cleaned up on timeout. Artifacts include sampled peak RSS/cgroup usage, process memory phases, OOM state, CPU and end-to-end latency. Observed deliveries per second includes sequential publication and client polling; it is NOT saturation throughput. The CI job runs separately from the serialization A/B experiment. One trial is not a robust performance ranking. The load generator is not constrained to the same limits as a server; a client-side resource bottleneck must be distinguished from a server limit.

Reference: the second buffer baseline also passed all nine cases, https://github.com/sergii/onecable/actions/runs/46094446847/job/140822473306. At 1,001 sockets the 4 KiB configuration held 11,702,272 bytes RSS vs AnyCable 51,978,240 bytes (77.5% lower); latency p99 28.875 vs 28.848 ms. No production parity claim.

## Dense fan-out and paced stability probes

The next CI scale job runs 20 sequential publications with 1 KiB text to all 10,000 subscribers (200,000 measured deliveries). A separate paced job runs 300 sequential publications at 500 ms minimum start spacing to 100 rooms of 100 subscribers (30,000 measured deliveries over roughly 150 seconds, plus warmup and reconnect). Both compare the explicit baseline, new default and AnyCable OSS; neither is an open-loop or saturation benchmark. The paced test is a short stability probe, not evidence of long-term leak freedom.

    python3 lab/benchmark.py --suite scale --counts 10000 --rooms 1 --repeats 1 --hold 10 --rounds 20 --payload-bytes 1024 --batch-size 100 --warmup
    python3 lab/benchmark.py --suite scale --counts 10000 --rooms 100 --repeats 1 --hold 10 --rounds 300 --payload-bytes 256 --batch-size 100 --interval-ms 500 --warmup

Raw RSS and cgroup samples include the publication period. The load generator retains receipt records for validation; this is a possible client-side memory limitation. Server CPU during publication is sampled from runner markers. Future work: fixed-rate open-loop load generator, backlog/loss accounting, multi-hour churn, separate load-generator host, and repeat trials.

## Fixed-rate open-loop load probes

The open-loop runner schedules offers independently of prior HTTP acknowledgements or WebSocket receipts. At 10,000 subscribers in 100 rooms, the 100 / 300 / 600 publication-per-second probes offer 10,000 / 30,000 / 60,000 recipient deliveries per second for approximately ten seconds. All variants share the same request schedule; HTTP requests in flight are bounded (64 by default). Scheduler-late offers and in-flight-limit skips are counted, never silently converted into successes. A bounded drain follows the offer window.

    python3 lab/benchmark.py --suite scale --counts 10000 --rooms 100 --repeats 1 --hold 6 --rounds 3000 --open-loop-rate 300 --payload-bytes 256 --batch-size 100 --warmup

Output distinguishes offered/accepted publications, HTTP errors, skipped offers, expected/received/missing deliveries, wrong-room and duplicate deliveries, disconnects, actual-offer latency and scheduled-offer latency (including scheduler lag for issued requests). Failed load levels preserve JSON results and fail the CI job. Open-loop mode does not run the post-test reconnect/private-delivery scenarios; those remain in the sequential suites. A failed level can reflect a load-generator bottleneck rather than server saturation. A ten-second trial is a rate probe, not proof of long-duration sustainable capacity. Rate matrix jobs use different runners, so compare engines within a rate, not across hosts without repetition.

## Sharded capacity above 10k

The capacity probe uses independently addressed Docker client containers, each with 5,000 subscriptions plus an isolated sentinel. A host coordinator waits until all shards confirm their subscriptions, samples server memory for 15 seconds, publishes one message per room and verifies every expected receipt, duplicates, room isolation and connection liveness. It records per-shard results, OOM state, server RSS/cgroup time series and connect time (including client-container launch). No cross-process latency or sustained throughput claim is made.

    python3 lab/capacity.py --count 25000 --per-shard 5000 --rooms 100 --hold 15 --memory 2g
    python3 lab/capacity.py --count 50000 --per-shard 5000 --rooms 100 --hold 15 --memory 2g

The server limit is 2 CPU / 2 GiB, with 262144 file descriptors, identical for both engines. This differs from the historical 512 MiB cap, which remains the ordinary Lab default. The worker limit remains 65536 descriptors. CI runs 25k and 50k independently. The 100k CI probe uses 20 receiver shards and a 4 GiB server cap. It is not yet validated; host resource limits may still interfere. Host-level resource contention and client failures are not evidence of a server capacity limit. All worker containers are removed after each variant.

## 100k and independent-publisher follow-up

    python3 lab/capacity.py --count 100000 --per-shard 5000 --rooms 100 --hold 15 --memory 4g
    python3 lab/capacity.py --count 10000 --per-shard 2500 --rooms 100 --hold 6 --memory 512m --rate 600 --duration 10

The latter separates HTTP scheduling from WebSocket receipt callbacks, retaining 64 outstanding HTTP requests and per-receiver receipt checks. The coordinator records accepted publications, skipped offers, HTTP errors, missing accepted deliveries and unserved expected deliveries. Receivers validate exact accepted sequence membership, including partial publication failure. This is still a single-host test, not distributed production benchmarking. It does not measure cross-process latency.

To avoid unnecessary CI duplication, historical heavy suites run on workflow_dispatch or a PR carrying the benchmark-full label. The immediate PR probes are 100k capacity and split throughput. Ordinary unit and integration checks continue to run. See [50k and open-loop evidence](benchmarks/2026-11-28-50k-open-loop.md).

## Compact indexed queues

`ONECABLE_ROUTING=indexed-compact` is experimental. It queues `Arc<Event>` instead of cloning the entire event for each connection, while preserving the 256-event limit and lag-disconnect semantics. The existing indexed router remains the default. This may shrink Tokio channel blocks and avoid room-string allocation per recipient; actual RSS and CPU effects require measurement. CI compares three repetitions of 10k dense fan-out and one 50k capacity trial per mode, holding shared delivery and 4 KiB read buffers constant. Historical heavy jobs, including the 100k and split throughput jobs, remain available on manual dispatch or benchmark-full label.

## Allocator experiment

The separate allocator-lab Docker target contains Debian glibc, jemalloc and mimalloc packages. All variants run the same dynamically linked release binary. Only LD_PRELOAD changes; the ordinary runtime image and Cargo.lock remain unchanged. Each trial verifies actual /proc/1/maps, the binary SHA-256 and package versions; a preload mismatch is a failed experiment. The glibc control has neither alternative allocator mapped. This is a Linux dynamic-interposition experiment, not a compile-time Rust global allocator change.

    LAB_BUILD_TARGET=allocator-lab docker compose build onecable
    LAB_BUILD_TARGET=allocator-lab python3 lab/benchmark.py --suite allocator --counts 10000 --rooms 1 --repeats 3 --hold 10 --rounds 20 --payload-bytes 1024 --batch-size 100 --warmup
    LAB_BUILD_TARGET=allocator-lab python3 lab/capacity.py --count 50000 --per-shard 5000 --rooms 100 --hold 15 --memory 2g --engine onecable --routing indexed --allocator jemalloc

All allocator trials use the validated indexed router, shared delivery and 4 KiB read buffer, not experimental compact queues. Three rotated 10k trials and one 50k trial per allocator record hold/peak RSS, cgroup usage, publication latency and CPU where available, and 30 seconds of post-close samples. Post-close retained RSS is not evidence of a leak; allocator caches and OS memory reclamation differ. No new allocator is selected until results are reviewed. Heavy historical jobs, including compact-router, remain available via manual dispatch or benchmark-full label.

The allocator image uses the Debian Bookworm `libjemalloc2` and `libmimalloc2.0` packages. Package names and library SONAMEs are distinct; verify both via dpkg and process maps. Reference: https://packages.debian.org/bookworm/libmimalloc2.0 and https://packages.debian.org/bookworm/amd64/libmimalloc2.0/filelist.

## WebSocket write-buffer threshold experiment

ONECABLE_WRITE_BUFFER_BYTES is an optional override (0..131072). An empty value preserves the upstream default (128 KiB); 0 requests eager writes; 4096 selects a 4 KiB target. Unlike the eagerly allocated read buffer, write_buffer_size is a flush threshold, not a fixed per-socket allocation or message-size limit. The current send path awaits socket.send for each message, which flushes the buffer; a large benefit is therefore not assumed. This experiment intentionally does not change max_write_buffer_size, frame size, delivery queue capacity, allocator, routing or the read buffer. See https://docs.rs/axum/latest/axum/extract/ws/struct.WebSocketUpgrade.html and https://docs.rs/tungstenite/latest/tungstenite/protocol/struct.WebSocketConfig.html.

    python3 lab/benchmark.py --suite write-buffer --counts 10000 --rooms 1 --repeats 3 --hold 10 --rounds 20 --payload-bytes 1024 --batch-size 100 --warmup

Three rotated repetitions per threshold compare RSS, sampled peak, publication CPU and latency. Regression tests verify 12 KiB ordered messages with every supported experimental threshold. Default remains unchanged until measured. The allocator suite remains manually selectable; its corrected prior run is independent of this experiment.

## Active subscription string interning

ONECABLE_INTERN_SUBSCRIPTIONS=1 is experimental and off by default. A shared pool stores exact strings (no JSON normalization) for active connection-local subscription identifiers and stream names. Subscriptions own Arc<str> references; unsubscribe and connection drop release them and remove the last pool entry under the same mutex. Duplicate subscription confirmation does not increment references. The pool shrinks after substantial churn. There is no permanent cache of historical identifiers. The indexed router's own membership strings remain unchanged in this experiment, and high-cardinality active identifiers can increase overhead rather than reduce it. No lock spans socket I/O.

    python3 lab/benchmark.py --suite interning --counts 10000 --rooms 100 --repeats 3 --hold 10 --rounds 100 --payload-bytes 256 --batch-size 100 --warmup
    python3 lab/capacity.py --count 50000 --per-shard 5000 --rooms 100 --hold 15 --memory 2g --engine onecable --intern-subscriptions

Compare against the owned-string control with identical routing, payload sharing and read/write configuration. Three 10k repeats and one 50k capacity trial per mode. Unit tests cover exact sharing, final-reference cleanup and concurrent churn; WebSocket regression checks opaque identifiers, duplicate subscribe and unsubscribe. This is a low-cardinality workload; high-cardinality and long-running churn benchmarks are follow-ups. Do not change defaults before reviewing measurements.

## Lazy indexed delivery queues

ONECABLE_ROUTING=indexed-lazy is an opt-in experiment. It defers allocating the indexed connection's mpsc queue and lag notification until the first valid subscription. Before that, the routing receive future remains pending; the socket loop still accepts commands and sends heartbeats. After the first subscription, the queue is retained until disconnect, including after the final unsubscribe, preserving pending-event and lag-disconnect semantics. Queue capacity is unchanged (256) and this does not combine compact events or interning. It is not expected to save queue allocations for already subscribed sockets.

    python3 lab/capacity.py --count 50000 --per-shard 5000 --active-per-shard 1000 --rooms 100 --hold 15 --memory 2g --engine onecable --routing indexed-lazy

The sharded generator now supports an explicit number of subscribed clients per shard. Unsubscribed sockets must receive welcome, remain connected, receive at least one heartbeat, and receive no matching publication frames. Each shard still has one subscribed isolated sentinel. CI compares indexed vs indexed-lazy on 50,010 sockets, 10,000 or 50,000 active room subscriptions, ten sentinels, and one publication per room. All other configuration is held constant. This is a capacity and idle-memory experiment, not a latency or throughput test. Default stays indexed until evidence is reviewed.

## Small connection-local registry

ONECABLE_ROUTING=indexed-small-registry is opt-in. With interning disabled, the connection-local identifier-to-stream map and the router's per-connection room reference counts use small vectors, allocating one entry initially and growing on demand. The global room-to-subscriber index remains hashed. Exact identifiers and reference counts are preserved, including multiple identifiers in one stream, unsubscribe, and disconnect cleanup. Linear lookup is a deliberate trade-off for small subscription sets; at the current 64-subscription cap it may be worse than hashing. This experiment does not eliminate the duplicated stream name across connection and router state, and does not combine compact queues or lazy allocation. If interning is enabled, the identifier map remains interned/hashed and only the room counts use a vector.

    python3 lab/benchmark.py --suite small-registry --counts 10000 --rooms 100 --repeats 3 --hold 10 --rounds 100 --payload-bytes 256 --batch-size 100 --warmup
    python3 lab/capacity.py --count 50000 --per-shard 5000 --rooms 100 --hold 15 --memory 2g --engine onecable --routing indexed-small-registry

CI compares one subscription per target connection. Unit coverage includes 64 identifiers and reference-count cleanup. High-subscription-count performance and a hybrid representation remain follow-ups. Default unchanged.

## Shared heartbeat encoding

ONECABLE_SHARED_HEARTBEAT=1 is an opt-in experiment. Cache the encoded Action Cable ping frame for its exact Unix second, returning Utf8Bytes clones to connections. The cache stores only one frame, even after a clock rollback. Keep each connection's existing 3-second timer, missed-tick policy, socket send timeout and timestamp calculation; no synchronized global heartbeat broadcast. No lock spans socket I/O. A shared mutex can add contention, so CPU improvement is not assumed.

    python3 lab/capacity.py --count 50000 --per-shard 5000 --rooms 100 --hold 30 --memory 2g --engine onecable --shared-heartbeat

One control and one candidate on the same host, all subscribed, 30-second hold. Report sampled hold CPU cores (aggregate server CPU seconds per wall second), RSS and cgroup memory, heartbeat counts and delivery checks. Heartbeat counts include connection setup and drain; they are not an isolated hold-rate measurement. Unit tests verify exact timestamps across concurrent calls and clock rollback; socket test verifies pings and subsequent subscription. No default change. Repeat to confirm small CPU differences before adoption.

## Combined profile validation

ONECABLE_ROUTING=indexed-low-memory combines compact Arc<Event> queues, lazy first-subscription allocation, and small connection-local registries. All existing individual modes remain available. The default remains indexed. This candidate uses the system allocator, 4 KiB read buffer, shared serialization, default write threshold, no string interning, and individual heartbeat encoding. The individual small-registry performance result is still pending at the time of this initial combined experiment. Shared heartbeat and alternative allocators are deliberately excluded until measured. Standard is also the high-throughput control; a separate throughput profile is not selected without evidence.

    python3 lab/benchmark.py --suite profiles --counts 10000 --rooms 1 --repeats 3 --hold 10 --rounds 20 --payload-bytes 1024 --batch-size 100 --warmup
    python3 lab/benchmark.py --suite profiles --counts 10000 --rooms 100 --repeats 3 --hold 10 --rounds 100 --payload-bytes 256 --batch-size 100 --warmup
    python3 lab/capacity.py --count 100000 --per-shard 5000 --rooms 100 --hold 15 --memory 4g --engine onecable --routing indexed-low-memory

Three variants (indexed, indexed-compact, indexed-low-memory) are compared on the same runner within each workload; capacity at 50k and 100k uses a separate runner per connection count, 2 CPU/4 GiB for all variants, one trial per variant. 100k target: held process RSS below 750 MiB, 100,020 live sockets including sentinels, every expected delivery, zero missing/duplicate/wrong-room deliveries or disconnects. RSS target is an evaluation criterion, not an assertion or CI pass gate; correctness failures fail CI. Dense and sparse 10k results must be assessed separately and repeated if needed. Keep per-workload artifacts distinct. No production-equivalence claim and no automatic promotion.

Completed isolated results: [allocator, small registry and shared heartbeat](benchmarks/2026-11-28-allocator-registry-heartbeat.md). Keep glibc and individual heartbeat defaults; small registry remains a candidate. No additional tuning experiments are needed before reviewing the combined profiles.

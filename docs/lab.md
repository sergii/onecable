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

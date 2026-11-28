# Roadmap

## P0 - Transport and conformance

- Local server, health check, Action Cable handshake, heartbeat and demo messaging.
- Wire-protocol tests for subscribe/unsubscribe, rejection and room isolation.
- Cargo.lock is committed and locked CI builds are enforced.
- Validate with the official Action Cable JavaScript client and expand malformed-input/slow-client tests.

## P0 - Rails integration

- Review public AnyCable RPC definitions and their license.
- Implement connect/command/disconnect with gRPC; preserve connection identifiers and authorization.
- Handle authenticated broadcasts through a supported broker.
- Add a Rails reference application with ordinary channels and Turbo Streams.
- Run the same integration suite against Rails Action Cable, AnyCable OSS and Onecable.

## P1 - Benchmark and hardening

- Record workload, host, versions, CPU, RSS, socket memory, throughput, p50/p95/p99 latency and message loss.
- Idle connections, fan-out, churn, slow consumers, RPC failures and reconnect storms.
- Standalone capacity verified at 1k, 10k, 25k, 50k and 100k; evaluate combined profiles before changing defaults. Repeat performance measurements with the Rails backend.
- Implement graceful draining, per-client backpressure, origin/auth policy, telemetry and secure configuration.

## P2 - Fully open distributed capabilities

- Distributed presence and history/recovery.
- Adaptive RPC concurrency and binary encodings.
- Inspector, SSE, deployment examples and open self-hosted distribution.

See [Rails integration plan](rails-integration.md) for the next acceptance gates. Uncompleted items are proposals, not shipped features.

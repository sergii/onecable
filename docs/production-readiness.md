# Production readiness plan

Status: proposed release gates, not production certification. Baseline: real Rails 100k trial passed for Onecable and AnyCable OSS, while native Action Cable timed out. See [benchmark evidence](benchmarks/2026-11-29-real-rails-100k.md).

## Scope

Keep Rails as authority for identity, authorization and channel actions; Rust owns transport, routing and lifecycle. Redis Pub/Sub is ephemeral, not durable delivery. No automatic replay of an ambiguous RPC action or promise of exactly-once delivery. Keep the local demo separate. Browser-free CI, real Rails integration and Linux fault injection.

## Current gaps

- Authenticated router uses indexed queues (256 events per connection), 5s RPC and send deadlines. Queue overflow is unit-tested; actual slow-consumer isolation, cumulative queue byte budgets and cancellation during a pending RPC are not established.
- Session limits are per subscription/state/frame, not a complete aggregate session memory budget. gRPC concurrency is bounded (32 in the executable), but pending admission and waiting callers need explicit limits.
- Redis ingress subscribes before serving and fails the process when the stream ends. Its envelope limit is checked after receiving the Redis message. No proven outage/recovery contract, readiness probe or bounded ingress under a broker flood.
- /healthz is unconditional, the executable and broker/RPC addresses are loopback-only, and there is no complete graceful drain. Do not relax those restrictions before a deployment threat model.
- Existing Rails conformance verifies normal operation, not all failure semantics.

## Release gates

| Gate | Required evidence |
|---|---|
| G1 Backpressure and bounded memory | Deterministic queue overflow and send-deadline tests; isolate a slow consumer, verify healthy clients receive all expected broadcasts; drop routing memberships; bound per-session aggregate state, bytes and pending RPC/admission work. |
| G2 RPC failure | Inject unavailable, deadline, disconnect during command and malformed response. No unauthorized stream change, no implicit retry of perform, bounded permit recovery and clean local membership removal. |
| G3 Broker failure | Kill/restart Redis or Valkey and test documented fail-stop behavior first. No new welcome on unready server, observable failure, bounded exit/restart. Verify resubscription and live-only delivery after restart; explicitly disclose outage gap. |
| G4 Lifecycle and security | Readiness distinct from liveness, admission stops on drain, bounded termination, exact origin and header policy, broker/RPC authentication, TLS/trusted proxy deployment threat model, redacted diagnostics. |
| G5 Observability and resource evidence | Counters/gauges for connections, subscriptions, queue overflow, RPC errors/deadlines, broker state, admission rejection and disconnect reason. No high-cardinality user/stream labels. Linux RSS/PSS/cgroup samples, generator resources, churn and soak evidence. |
| G6 Multi-instance | Two transport processes, same Rails backend and broker, fanout and tenant isolation, node loss and reconnect; no unsupported cross-node ordering/recovery claim. |
| G7 Release candidate | Locked reproducible build, documented compatibility/configuration, deploy/rollback runbook, security review, CI and fault gates green; gem/packaging and supported version matrix. |

## First implementation slice: G1

1. Add deterministic authenticated WebSocket tests using a controllable fake backend: deliberately stall an RPC on client A, fill its routed queue while client B continues receiving its own authorized stream, release the RPC and assert explicit disconnect, cleanup and no stale membership. Do not rely on filling an OS TCP buffer to trigger this test.
2. Add a separate Linux real-socket slow-reader test with a bounded deadline and observed overflow/close outcome. Keep socket backpressure distinct from RPC-stall overflow.
3. Introduce an explicit aggregate session resource budget and bounded connection admission/pending authentication, with boundary tests and observable rejection. Tune defaults from measurements; do not silently change existing supported limits.
4. Run locked Rust tests and real Rails Redis/Valkey/official JS smoke suite. Compare 1k regression measurements under unchanged workload; only run larger benchmarks after a measured reason.

## Fault test matrix

| Injected condition | Expected contract |
|---|---|
| Queue saturation | Affected session disconnects; unrelated clients progress; no unbounded queue growth |
| RPC timeout or transport unavailable | Fail closed; no implicit action replay; local state cleaned |
| Socket closes during RPC | Stop local work and release membership/permit within a documented deadline; remote side effects may already have occurred |
| Broker lost | Explicit not-ready or fail-stop, no claim of durable delivery; restart and reconnect tested |
| SIGTERM | Stop admission, bounded drain/close, terminate within configured deadline |
| Malformed/oversize input | Reject or close per protocol policy; no unauthorized routing, bounded resource use |

## CI strategy

PR: deterministic unit/integration/fault tests, locked dependencies and small real Rails conformance. Separate opt-in Linux workloads: sustained mixed 10k connections, churn, broker/RPC process loss, two-node test. 1h soak before release, then 24h candidate soak if environment permits. Measure publish latency, accepted/missing deliveries under normal operation, expected outage gaps separately, RSS/PSS/cgroup, client overhead and cleanup. Use explicit thresholds once calibrated, not an arbitrary percentage as a universal SLO.

No gate is considered passed merely because this document exists. Do not merge or release on the strength of a capacity benchmark alone.

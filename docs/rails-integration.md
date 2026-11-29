# Rails integration - Phase 2 proposal

Status: design, not implementation. Phase 1's lab transport is deliberately insecure and local. Do not expose it as an authenticated Rails server.

## Decision

Retain Rust as transport, connection lifecycle, stream router and bounded delivery engine. Rails remains the source of truth for application identity, authorization, channel callbacks and business logic. Use the public AnyCable RPC interface as the initial compatibility target only after inspecting a pinned public schema, its license and the supported Ruby implementation. Do not invent protobuf field numbers or assume compatibility with an unverified version. Native Onecable Ruby integration can follow; no proprietary source or proprietary license gate.

## Boundary

Client -> Action Cable WebSocket -> Rust session -> RPC backend -> Rails connection/channel code.
Rails broadcast -> authenticated broker/adapter -> Rust stream index -> subscribed clients.

Separate client wire identifier (opaque exact string), backend connection state, and authorized stream name(s). Rails may authorize more than one stream per channel. Never derive authorized production streams from untrusted client parameters. Keep the current local demo backend explicit and isolated.

## Work packages

1. Protocol audit: pin supported public RPC schema revision and Ruby gem version; document licenses, lifecycle, payload shapes and unsupported extensions. Add golden fixtures and a reproducible codegen strategy; commit Cargo.lock only after actual dependency resolution.
2. Backend abstraction: asynchronous connect, subscribe, unsubscribe, perform and disconnect operations; explicit authorization decisions, stream deltas and outgoing transmissions. Preserve ordering per connection; bound concurrent requests, deadlines, payloads and memory. Never hold router locks across RPC or socket I/O.
3. Session lifecycle: authenticate before welcome; reject unauthorized or malformed requests without creating memberships; apply authorized stream deltas before confirmations; remove subscriptions on unsubscribe and disconnect. Preserve exact identifier, connection state and multiple streams. Cancel pending RPCs and clean up on socket closure. Define error mapping and retry/idempotency rules before enabling retries.
4. Rails reference app: minimal ordinary Rails app, authenticated connection, public and private channels, multiple authorized streams, action callbacks, Turbo signed-stream validation, logout/revocation and broker broadcast. Use ordinary Rails APIs. Keep the insecure demo out of the authenticated path.
5. Conformance matrix: run the same client-facing scenarios against native Action Cable, AnyCable OSS and Onecable. Include official Action Cable JS client. Test auth rejection, cookies/headers/origin, opaque identifiers, subscribe/reject/duplicate/unsubscribe, multi-stream routing, cross-user isolation, disconnect cleanup, heartbeat, RPC unavailable/timeout, slow consumers, malformed/oversize frames, reconnect and signed Turbo Streams. Compare semantics, not incidental frame ordering where unspecified.
6. Production hardening: authenticated ingress/broker, explicit origin policy, TLS deployment, bounded queues and RPC concurrency, graceful shutdown, cancellation, redacted structured logs and metrics. No silent recovery promise. Define failure behavior for backend/broker outage.
7. Performance: run actual Rails workloads at 1k/10k first, including connect, subscribe, channel action, broadcasts, churn and RPC failures. Record Rust, Rails, broker and total system resources separately. Compare identical application behavior and limits. Only scale to 50k/100k once correctness and resource baselines are stable.

## Acceptance gates

- Public protocol contract pinned and audited; locked builds reproduce.
- Every authorization/isolation regression passes across the supported client matrix.
- Untrusted users cannot subscribe to arbitrary streams or publish through the demo HTTP endpoint in production mode.
- Disconnect and timeout cleanup demonstrated, no uncontrolled queue growth.
- Rails backend measured independently; report full-system memory and latency, not transport-only numbers.
- No production-ready or drop-in replacement claims until the corresponding compatibility and hardening gates pass.

## Explicit non-goals for first integration

Distributed history/recovery, presence, SSE, cross-node ordering, custom Ruby DSL, and universal AnyCable Pro parity. Avoid increasing standalone benchmark complexity until real Rails behavior is available.

## Progress

Initial [RPC contract audit](anycable-rpc-audit.md) and transport-independent backend/session model are implemented. Network integration and exact-version compatibility are pending. The demo server remains unchanged.

Added the database-free [Rails reference fixture](../examples/rails-reference/README.md), pinned Rails 7.2.2.1, Ruby 3.3.6, anycable-rails 1.5.5 and anycable 1.5.2. The direct Rust-to-Ruby RPC conformance job is pending. No WebSocket wiring or production compatibility claim yet.

## Authenticated transport experiment

src/authenticated.rs provides a separate embeddable Axum router with an injected Backend. Authentication runs before backend-supplied welcome; allowed origins and forwarded header allowlist are explicit. The router exposes only /healthz and /cable. Trusted Rust callers receive a separate in-process Publisher handle; no public publisher route. Only successful backend stream deltas modify routing membership. Socket closure drops the router receiver before bounded backend cleanup. RPC and send waits have deadlines. Mock WebSocket integration verifies authorization, multiple streams, stopping a stream and disconnect cleanup.

This is not yet a production server: real Ruby compatibility, rejection/transmission semantics, cancellation during in-flight commands, global admission control, aggregate per-session budgets, TLS, broker authentication, remote disconnect semantics and stateful disconnect callbacks remain open. It has not been wired to the CLI binary. Existing demo and benchmark behavior remains unchanged.

Added a loopback-only authenticated executable in crates/onecable-grpc/src/main.rs and real Rails WebSocket integration test. Existing mock WebSocket transport tests passed in run 46099546034. Previous gRPC mock deadline test failed and Rails fixture setup failed because Ruby 3.3.6 is unavailable on Ubuntu 26.04; addressed both in this change, awaiting CI. No production claim.

Added a gated official Action Cable JavaScript client conformance test using Chromium and the pinned Rails gem asset, with cookie-based fixture authentication and the existing localhost-only executable. Pending CI; no claim of browser compatibility yet.

## First successful real Rails end-to-end run

Run https://github.com/sergii/onecable/actions/runs/46099755801 on commit ae0f9b059f69a0e3c597880f226ce757482d3141 passed test, lab, grpc-adapter and rails-rpc jobs. Both direct Rails RPC and full Rust WebSocket-to-Rails tests passed. The gRPC timeout regression passed. The two lockfiles below were recovered verbatim from the successful job logs, not generated manually; subsequent CI uses locked Rust and frozen Bundler installs. Browser client test is a new gated follow-up and was not part of this successful run. Broker and production hardening are still absent.

Added an optional local Redis Pub/Sub ingress (AnyCable publication format) and Redis/Valkey integration matrix. The authenticated executable subscribes before serving and exits on stream termination. No recovery or TLS yet. New Redis dependencies require a one-time lockfile update; CI bootstrap is explicitly temporary. Broker and browser tests remain pending.

Added signed Turbo Streams wire conformance on both Redis and Valkey. The real Turbo gem signs and publishes; a custom private channel demonstrates explicit user ownership in addition to signature validation. Browser Turbo DOM rendering remains a follow-up. Broker and browser CI were still queued at this snapshot.

Added a stateless local Rails Orders Dashboard, with real ERB/Turbo source elements, controller broadcasts and Playwright DOM conformance for eight actions. Test matrix is gated on broker and signed-stream tests. No core Rust changes. Browser results and dependency locks remain pending.

Run #35 reconfirmed direct Rails RPC and WebSocket tests with frozen locks. Browser installation failed before tests because Python playwright 1.51.1 is unavailable in the index; pinned available 1.51.0 in both browser jobs. Run #37 grpc-adapter job 140840628898 passed Redis decoder and gRPC round-trip tests. Committed its actual updated Cargo.lock and restored locked Rust CI. Ruby lock still pending Puma/Turbo fixture resolution; no broker or browser success claim yet.

## Testing scope decision

Required CI is browser-free. Delete the two Python browser tests and remove browser installations, DOM assertions and screenshot artifacts from CI. The official Action Cable JS client is exercised through Node.js 22.16.0 native WebSocket with explicit fixture cookies/Origin, no npm dependencies. Dashboard remains a manual demonstration; actual browser compatibility is not claimed. Do not test Turbo's own DOM implementation in Onecable CI. Run #36 verified Redis and Valkey Rails broadcasts; run #37 verified signed Turbo streams and isolation on both brokers. Ruby lock was recovered from #38 Valkey job 140841418661, where both wire tests passed before the unrelated browser installation failure. Restore frozen Bundler. Next priority: comparable full-system Rails workloads, backpressure, churn and failure semantics.

Added a first full-system comparison lab: native Rails/Puma versus AnyCable OSS versus authenticated Onecable, same real channel actions and Redis broadcasts. Single-trial 100/1000 smoke comparison only; metrics and limitations documented in docs/benchmarks/rails-comparison-methodology.md. CI pending.

Run #40 verified all six browser-free CI jobs, including official Rails Action Cable JS in Node 22.16.0 and both frozen broker suites. Comparative lab revision 2 synchronizes CPU measurement boundaries, reports publisher-inclusive totals and rotates engine order for three 1k repeats after 100 smoke. No comparative performance claims until results are available.

First comparative run #41 failed both RPC variants at the connection phase; native-only baseline preserved in methodology. Corrected AnyCable origin hostname and added reduced, identical admission batches, known-good Ruby RPC fixture configuration, and redacted status diagnostics. Awaiting smoke results before ranking engines.

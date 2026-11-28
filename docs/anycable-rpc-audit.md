# AnyCable RPC v1 contract audit - 2026-11-28

The public reference defines Connect, Command and Disconnect in service anycable.RPC. Reviewed the exact historical schema at https://github.com/anycable/anycable/blob/9ad8b62c58cb8c1c4ca2d45ae20dae7ad0045534/protos/rpc.proto (commit message Bump 1.5.2), cross-checked against https://docs.anycable.io/misc/rpc_proto and https://docs.anycable.io/misc/how_to_anycable_server. The benchmark AnyCable 1.6.22 binary points to ef995afbfa177e8e0b789cc651c7d11a550ccc70; the old schema path is absent there. The current 1.6 schema revision and Ruby runtime compatibility still require verification. Public project and Rails gem advertise MIT; historical schema license file was not retrieved at that exact revision, so no upstream schema is vendored or copied here. Ruby master version file reported 1.5.5 and MIT-LICENSE was retrieved; runtime gem resolution and pinning are pending.

## Mapping

| RPC | Request information | Result information |
|---|---|---|
| Connect | URL, filtered headers | Application decision, identifiers, connection state, outgoing frames |
| Command | Exact channel identifier, command, data, connection identifiers and state | Decision, disconnect flag, stream additions/removals, state updates, outgoing frames |
| Disconnect | Identifiers, active subscriptions and state | Cleanup outcome |

The RPC backend returns authorized stream names, independent of client channel parameters. A single identifier can have multiple streams, and a stream can be referenced by multiple identifiers. Disconnect needs all active identifiers and per-channel state, encoded as required by the RPC adapter. Backend transmissions are pre-encoded JSON; do not wrap or generate duplicate welcome/confirmation frames.

The first original Rust implementation is a domain contract, not protobuf-generated types: src/backend.rs defines an async transport-independent trait plus a connection-local Session model. Tests cover rejection, exact identifiers, multiple authorized streams, shared-stream membership, state merges, limits and disconnect snapshots. Existing demo transport is untouched. No new dependencies or Cargo.lock changes.

## Remaining before network integration

- Locate the exact current RPC proto (including metadata/version negotiation); verify the corresponding license and choose a pinned anycable-rails + anycable-core runtime.
- Select codegen and resolve tonic/prost dependencies in a real Rust environment, or implement independently verified HTTP RPC mapping as an optional adapter.
- Wire serialized session calls, bounded RPC concurrency, timeout/cancellation, failure and rejection transmissions, and cleanup into a separate authenticated server path.
- Verify status/merge semantics including empty-state values, stop-stream ordering, callback behavior on failures and server-directed disconnect against the chosen Ruby runtime. Current Session model deliberately only commits successful replies and does not yet handle rejection transmissions, transport errors, network or callback cleanup.
- Define aggregate memory budgets across all subscriptions, ingress headers and RPC responses before exposing the endpoint.
- Test native Rails Action Cable, AnyCable OSS, and Onecable against an authenticated Rails app.

No claims of RPC wire compatibility or production readiness yet.

## RPC adapter bootstrap

The pinned historical MIT-LICENSE has now been retrieved at the same revision as the schema. The exact upstream file and full license are vendored in crates/onecable-grpc/proto/. Published documentation matches its v1 field numbers. The 1.6.22 exact schema path remains unresolved. The experimental crate uses tonic 0.12.3 / prost 0.13.5 and emits protov=v1 metadata. It maps three RPCs, bounds message size and in-flight calls, uses a single multiplexed channel, sets total deadlines including semaphore wait, and performs no application retries. It does not log RPC payloads. No TLS support is configured; use only a trusted isolated test network.

The v1 Disconnect message has no per-subscription state map. The adapter currently refuses to silently discard nonempty per-subscription state. Verify actual Ruby disconnect semantics before enabling this adapter in the socket lifecycle.

CI generates a separate Cargo.lock on the first resolution and runs locked tests, then uploads and prints the lockfile for review. Commit the exact resolved lockfile after CI; the root Cargo.lock and Docker benchmark image are unchanged. Current tests use a generated Rust mock RPC server, not the real Ruby runtime, so this is not a Rails compatibility claim.

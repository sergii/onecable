# Architecture

## Phase 1

Client -> Axum WebSocket transport -> Action Cable envelope -> local demo subscription registry -> stream-indexed bounded per-connection queues -> subscribed clients. The historical global Tokio broadcast router remains a benchmark control.

The identifier string is opaque for delivery, but the demo handler parses it to select a room. The Ruby framework normally handles this authorization and mapping; the demo deliberately does not emulate it.

## Target architecture

- Transport: WebSocket, later SSE.
- Protocol: Action Cable codec and compatibility tests; AnyCable extensions only when validated.
- Session: connection lifecycle, subscriptions, bounded per-client queues, cancellation.
- Backend: pluggable authorization and channel execution, initially AnyCable RPC with existing anycable-rails.
- Router: stream-indexed fan-out, independent of transport and business logic.
- Pub/sub: in-memory reference adapter, then Redis/Valkey, PostgreSQL or NATS based on measured needs.
- Observability: metrics, structured logs and eventually an inspector with safe redaction.

## Architectural invariants

- No user or stream is authorized by default in a production backend.
- No unbounded queue or silent recovery promise.
- Transport, broker and Rails backend can be measured independently.
- Compare with AnyCable OSS and Action Cable before making performance claims.
- No proprietary AnyCable Pro source is required or used.

See [Rails integration plan](rails-integration.md) for the proposed backend boundary, lifecycle and compatibility acceptance gates. No production backend is implemented yet.

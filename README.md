# Onecable

**One engine. Every connection.**

An experimental Rails-first, open-source real-time engine written in Rust. The goal is to provide a fully open self-hosted alternative to commercial real-time infrastructure without licensing gates for performance or distributed features.

## Status

Phase 1 is a local transport proof of concept, not a drop-in Rails replacement. No performance claims have been established.

## Quick start

Install stable Rust and run:

```sh
cargo run
curl http://127.0.0.1:8080/healthz
cargo test
```

The WebSocket endpoint is ws://127.0.0.1:8080/cable. Clients must negotiate actioncable-v1-json. Set ONECABLE_PORT to override the port.

The only supported channel is DemoChannel with a room parameter. For example, from a browser developer console on http://localhost:3000 or http://localhost:8080:

```javascript
const ws = new WebSocket("ws://127.0.0.1:8080/cable", "actioncable-v1-json");
const identifier = JSON.stringify({ channel: "DemoChannel", room: "demo" });
ws.onmessage = ({ data }) => {
  const frame = JSON.parse(data);
  console.log(frame);
  if (frame.type === "welcome") {
    ws.send(JSON.stringify({ command: "subscribe", identifier }));
  }
  if (frame.type === "confirm_subscription") {
    ws.send(JSON.stringify({
      command: "message",
      identifier,
      data: JSON.stringify({ action: "speak", text: "Hello Onecable" })
    }));
  }
};
```

Open multiple connections to the same room to observe local fan-out.

## Safety and limitations

- Localhost only. Do not expose the demo through a reverse proxy.
- Demo rooms have no authentication or authorization. No Rails session or signed Turbo stream validation.
- Bounded message size, subscriptions and broadcast queue; lagging clients are disconnected. Messages can be lost; no delivery or recovery guarantee.
- The local broadcast queue is shared across rooms for simplicity. It is not the intended production routing architecture.
- No external publisher, RPC, persistence, TLS, cluster membership or production shutdown/drain.
- Protocol support is a subset. See [Action Cable protocol](https://docs.anycable.io/misc/action_cable_protocol).

See [architecture](docs/architecture.md) and [roadmap](docs/roadmap.md).

MIT license.

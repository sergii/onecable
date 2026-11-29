# Onecable

**One engine. Every connection.**

An experimental Rails-first, open-source real-time engine written in Rust. The goal is to provide a fully open self-hosted alternative to commercial real-time infrastructure without licensing gates for performance or distributed features.

## Status

Phase 1 is a local transport proof of concept, not a drop-in Rails replacement. Standalone Linux lab capacity has been verified at 100,020 sockets with 100,000 measured deliveries and no missing deliveries. See [benchmark evidence](docs/benchmarks/2026-11-28-100k-capacity.md) for the workload and limitations. Production Rails integration is not implemented.

## Quick start

On macOS or Linux, run from a checkout:

```sh
bin/setup
bin/run
```

From another terminal:

```sh
curl http://127.0.0.1:8080/healthz
```

`bin/setup` checks native build tools, installs stable Rust via rustup if needed, resolves dependencies, and builds incrementally. Re-running it does not reinstall an existing working toolchain or regenerate an existing Cargo.lock. Native compiler installation is left to the user; no sudo or shell-profile edits are performed by the script. The first dependency resolution creates Cargo.lock, which should be committed. `bin/run` uses the same toolchain and locked dependencies, and runs in the foreground. Both scripts can be invoked from any working directory.

```sh
ONECABLE_PORT=8081 bin/run
bin/run --release
```

To run the tests, use `rustup run stable cargo test --locked` (or `cargo test --locked` if using system Rust without rustup).

The WebSocket endpoint is ws://127.0.0.1:8080/cable. Clients must negotiate actioncable-v1-json. Set ONECABLE_PORT to override the port. The WebSocket read buffer defaults to 4096 bytes; set ONECABLE_READ_BUFFER_BYTES (1024..131072) to override it.

Open http://localhost:8080/playground (or your configured port) for three independent WebSocket clients, room isolation, manual subscriptions, message delivery and a bounded protocol event log. The counters reflect only the current browser page, not server metrics.

The manual Playground uses DemoChannel with a room parameter. For example, from a browser developer console on http://localhost:3000 or http://localhost:8080:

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

## Docker comparison lab

Run `bin/lab up` to start both Onecable (release) and official AnyCable OSS. Open http://localhost:8099 for automated scenarios. Use `bin/lab test 100` for a direct container smoke test and `bin/lab stats` for live resource usage. See [lab documentation](docs/lab.md).

## Safety and limitations

- Localhost only by default. Docker Lab explicitly opts into non-loopback binding inside the container and publishes only localhost ports. Never expose the demo publicly.
- Demo rooms have no authentication or authorization. No Rails session or signed Turbo stream validation.
- Bounded message size, subscriptions and broadcast queue; lagging clients are disconnected. Messages can be lost; no delivery or recovery guarantee.
- The default local router indexes subscribers by stream and uses bounded per-connection delivery queues. The historical global broadcast mode is retained for benchmarks. No distributed ordering or delivery guarantees.
- Local unauthenticated HTTP publisher for the lab; no RPC, persistence, TLS, cluster membership or production shutdown/drain.
- Protocol support is a subset. See [Action Cable protocol](https://docs.anycable.io/misc/action_cable_protocol).

See [architecture](docs/architecture.md) and [roadmap](docs/roadmap.md).

MIT license.

### Engine configuration

The benchmark-validated local default is a 4 KiB read buffer, indexed routing and shared delivery. The historical routing/encoding baseline remains available with `ONECABLE_ROUTING=global ONECABLE_DELIVERY=individual bin/run`. See [performance evidence](docs/benchmarks/2026-11-28-routing-delivery-scale.md). Standalone benchmark results do not establish Rails RPC or production parity.

### Experimental profiles

`ONECABLE_ROUTING=indexed-low-memory` combines compact event queues, lazy queue creation and small per-connection registries. It is not the default. See [Lab](docs/lab.md) and [allocator, registry and heartbeat evidence](docs/benchmarks/2026-11-28-allocator-registry-heartbeat.md). The next integration milestone is described in [Rails integration plan](docs/rails-integration.md).

## Production readiness

See [production readiness plan](docs/production-readiness.md) for fault-injection gates and release criteria. The authenticated executable remains a local experimental integration, not a production deployment recommendation.

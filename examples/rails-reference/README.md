# Rails reference application

A local-only, database-free Rails fixture for the experimental Onecable gRPC adapter. Uses real Rails Connection and Channel callbacks and the official anycable-rails gem. Historical pinned versions are for compatibility testing, not a production recommendation.

    bundle install
    bin/rpc

From the repository root, with the RPC process running:

    ONECABLE_RAILS_RPC_URL=http://127.0.0.1:50051 REFERENCE_EVENTS_PATH="$PWD/examples/rails-reference/tmp/reference-events.jsonl" cargo test --manifest-path crates/onecable-grpc/Cargo.toml --test rails_reference -- --ignored --test-threads=1

Fixed fixture tokens only; bind to localhost; never expose this fixture. No HTTP or broker broadcast integration is needed for the direct RPC contract test. The test checks connection rejection, authorized multi-stream subscription, cross-user rejection, direct channel transmission, unsubscribe and disconnect callbacks. It deliberately uses ordinary Rails channel APIs. The Rust WebSocket server is not yet wired to this RPC backend.

Both fixture Gemfile.lock and isolated Rust Cargo.lock are committed from successful Linux CI resolution. CI now uses frozen Bundler and locked Cargo installs. The actual Ruby runtime test is a separate CI job, not inferred from mock tests.

## Authenticated WebSocket executable (experimental)

Start the Ruby RPC fixture with bin/rpc. From the repository root, run:

    ONECABLE_RAILS_RPC_URL=http://127.0.0.1:50051 cargo run --manifest-path crates/onecable-grpc/Cargo.toml

The separate executable listens at 127.0.0.1:8082 by default and accepts only the configured origin (http://localhost by default). Both unencrypted RPC and WebSocket listeners are limited to loopback in this executable. It exposes no public publisher or demo endpoint. A Rust integration test starts the authenticated router with the real gRPC backend and verifies two users, unauthorized requests, channel actions, trusted in-process broadcasts and cleanup:

    cargo test --manifest-path crates/onecable-grpc/Cargo.toml --test rails_websocket -- --ignored --test-threads=1

The test uses a Rust protocol client, not the official browser client yet. It does not exercise a real message broker. Fixture and Rust dependencies are locked from the successful end-to-end run #33. Ubuntu 22.04 is pinned for the historical Ruby build.

## Official Action Cable browser client

The browser conformance test uses the JavaScript asset installed by the pinned actioncable Rails gem (not an independently implemented wire client). Playwright launches Chromium, sets a local-only fixture cookie, loads the official client bundle, and exercises createConsumer, subscriptions.create, perform, unsubscribe and disconnect. It checks invalid authentication, two authorized users, cross-user subscription rejection, direct transmissions and Rails callback evidence. Cookies and header tokens must agree if both are present. These fixed credentials are test fixtures, not a production authentication design.

CI runs this only after the direct RPC and Rust WebSocket conformance steps pass. It uses a separate local process on port 8082; no broker is exercised and no claim about Turbo Streams or cross-process broadcast compatibility is made.

## Redis / Valkey broadcast experiment

The authenticated executable optionally subscribes to an AnyCable-compatible Redis Pub/Sub channel:

    ONECABLE_REDIS_URL=redis://127.0.0.1:6379 cargo run --manifest-path crates/onecable-grpc/Cargo.toml

Start the Ruby RPC fixture separately. With Redis/Valkey on loopback and a subscribed client, publish from a separate Rails process using ordinary ActionCable.server.broadcast:

    ANYCABLE_REDIS_URL=redis://127.0.0.1:6379 examples/rails-reference/bin/broadcast orders:alice '{"status":"completed"}'

The default channel is __anycable__; align ONECABLE_REDIS_CHANNEL and ANYCABLE_REDIS_CHANNEL if overridden. The subscriber acknowledges subscription before serving WebSockets. Single and batched envelopes are supported; invalid or unsupported metadata is rejected rather than ignoring exclusion instructions. JSON payloads are decoded, plain text becomes a JSON string. No public publish endpoint. If the subscription ends, the experimental executable exits nonzero. There is no automatic reconnect, replay, recovery, TLS, remote broker support or guaranteed delivery. The protocol reader can allocate incoming Redis frames before the application-level size check; use a trusted broker. Pub/Sub is at-most-once.

CI tests real Ruby broadcasts against Redis 7.4 and Valkey 8 containers using two authenticated WebSocket clients. The new pinned Redis crate/gem require one dependency resolution against the existing lockfiles; temporarily allow that in CI, then commit the exact resolved locks and restore frozen installs. Existing no-broker integration remains intact. Pending verification.

## Turbo Streams wire conformance (experimental)

The reference fixture pins turbo-rails 2.0.16. The broker matrix first runs ordinary Rails broadcasts, then runs a separate Turbo test using real Turbo::StreamsChannel.signed_stream_name and broadcast_append_to methods in Ruby processes. The RPC server and signing process must share a locally generated REFERENCE_SECRET_KEY_BASE; CI generates a random fixture key per job. Tests check valid signatures, tampered signatures, standard Turbo channel delivery and preservation of Turbo HTML as a JSON string. PrivateTurboChannel additionally checks the verified stream name against the authenticated fixture user, rejecting another user's valid signed token. Stock Turbo::StreamsChannel validates the signature, not user ownership; never treat a signed token as inherently bound to a user.

    cargo test --locked --manifest-path crates/onecable-grpc/Cargo.toml --test rails_turbo -- --ignored --test-threads=1

The above requires a running fixture RPC server, broker, ONECABLE_RAILS_RPC_URL, ANYCABLE_REDIS_URL and the shared fixture secret. This is WebSocket wire-level conformance, not a browser DOM rendering test. The new gem will be included in the next successful dependency lock update. No production readiness claim.

## Live Turbo dashboard

Local-only Rails UI with real ERB, Puma, turbo_stream_from and the installed Turbo JavaScript module. Start the broker, generate a shared REFERENCE_SECRET_KEY_BASE, and start bin/rpc, the authenticated executable, and bin/dashboard in separate terminals sharing that environment. Set ANYCABLE_REDIS_URL and ONECABLE_REDIS_URL to redis://127.0.0.1:6379; set ONECABLE_ALLOWED_ORIGIN=http://localhost:3000 and ONECABLE_CABLE_URL=http://localhost:8082/cable for the Rust process. Visit http://localhost:3000/fixture-login/alice or /fixture-login/bob. These unauthenticated fixture login routes must never be deployed publicly. The dashboard is a stateless fixture, not an order management product.

The dashboard has buttons for eight real Turbo actions. Each authorized POST uses the current fixture user's private stream, with Rails CSRF protection. The Playwright test opens two Alice tabs and one Bob tab, verifies actual DOM order and content, cross-user isolation, refresh navigation and screenshots. Runs after broker and signed-stream conformance in the Redis/Valkey matrix. New Puma dependency awaits resolution; no claim of working browser UI until CI passes.

Rust Redis dependencies are locked from successful CI job 140840628898; Ruby fixture dependencies still require the final successful Puma/Turbo lock. Browser tests pin Python Playwright 1.51.0 (1.51.1 was unavailable in CI).

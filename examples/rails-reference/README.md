# Rails reference application

A local-only, database-free Rails fixture for the experimental Onecable gRPC adapter. Uses real Rails Connection and Channel callbacks and the official anycable-rails gem. Historical pinned versions are for compatibility testing, not a production recommendation.

    bundle install
    bin/rpc

From the repository root, with the RPC process running:

    ONECABLE_RAILS_RPC_URL=http://127.0.0.1:50051 REFERENCE_EVENTS_PATH="$PWD/examples/rails-reference/tmp/reference-events.jsonl" cargo test --manifest-path crates/onecable-grpc/Cargo.toml --test rails_reference -- --ignored --test-threads=1

Fixed fixture tokens only; bind to localhost; never expose this fixture. No HTTP or broker broadcast integration is needed for the direct RPC contract test. The test checks connection rejection, authorized multi-stream subscription, cross-user rejection, direct channel transmission, unsubscribe and disconnect callbacks. It deliberately uses ordinary Rails channel APIs. The Rust WebSocket server is not yet wired to this RPC backend.

CI resolves the initial Gemfile.lock and captures it for review. The same applies to the isolated Rust crate lockfile until committed. The actual Ruby runtime test is a separate CI job, not inferred from mock tests.

## Authenticated WebSocket executable (experimental)

Start the Ruby RPC fixture with bin/rpc. From the repository root, run:

    ONECABLE_RAILS_RPC_URL=http://127.0.0.1:50051 cargo run --manifest-path crates/onecable-grpc/Cargo.toml

The separate executable listens at 127.0.0.1:8082 by default and accepts only the configured origin (http://localhost by default). Both unencrypted RPC and WebSocket listeners are limited to loopback in this executable. It exposes no public publisher or demo endpoint. A Rust integration test starts the authenticated router with the real gRPC backend and verifies two users, unauthorized requests, channel actions, trusted in-process broadcasts and cleanup:

    cargo test --manifest-path crates/onecable-grpc/Cargo.toml --test rails_websocket -- --ignored --test-threads=1

The test uses a Rust protocol client, not the official browser client yet. It does not exercise a real message broker. Fixture dependencies and the new Rust dependency graph need successful CI resolution before committing their lockfiles. Ubuntu 22.04 is pinned for the historical Ruby build.

## Official Action Cable browser client

The browser conformance test uses the JavaScript asset installed by the pinned actioncable Rails gem (not an independently implemented wire client). Playwright launches Chromium, sets a local-only fixture cookie, loads the official client bundle, and exercises createConsumer, subscriptions.create, perform, unsubscribe and disconnect. It checks invalid authentication, two authorized users, cross-user subscription rejection, direct transmissions and Rails callback evidence. Cookies and header tokens must agree if both are present. These fixed credentials are test fixtures, not a production authentication design.

CI runs this only after the direct RPC and Rust WebSocket conformance steps pass. It uses a separate local process on port 8082; no broker is exercised and no claim about Turbo Streams or cross-process broadcast compatibility is made.

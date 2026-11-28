# Rails reference application

A local-only, database-free Rails fixture for the experimental Onecable gRPC adapter. Uses real Rails Connection and Channel callbacks and the official anycable-rails gem. Historical pinned versions are for compatibility testing, not a production recommendation.

    bundle install
    bin/rpc

From the repository root, with the RPC process running:

    ONECABLE_RAILS_RPC_URL=http://127.0.0.1:50051 REFERENCE_EVENTS_PATH="$PWD/examples/rails-reference/tmp/reference-events.jsonl" cargo test --manifest-path crates/onecable-grpc/Cargo.toml --test rails_reference -- --ignored --test-threads=1

Fixed fixture tokens only; bind to localhost; never expose this fixture. No HTTP or broker broadcast integration is needed for the direct RPC contract test. The test checks connection rejection, authorized multi-stream subscription, cross-user rejection, direct channel transmission, unsubscribe and disconnect callbacks. It deliberately uses ordinary Rails channel APIs. The Rust WebSocket server is not yet wired to this RPC backend.

CI resolves the initial Gemfile.lock and captures it for review. The same applies to the isolated Rust crate lockfile until committed. The actual Ruby runtime test is a separate CI job, not inferred from mock tests.

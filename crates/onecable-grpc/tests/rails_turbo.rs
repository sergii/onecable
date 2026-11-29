use std::{sync::Arc, time::Duration, path::PathBuf};
use futures_util::{SinkExt, StreamExt};
use onecable::authenticated::{self, AuthConfig};
use onecable_grpc::{GrpcBackend, broker::RedisIngress};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::{client::IntoClientRequest, Message}, MaybeTlsStream, WebSocketStream};
type Client = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn receive(client: &mut Client) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Message::Text(raw) = client.next().await.unwrap().unwrap() {
                let value: Value = serde_json::from_str(&raw).unwrap();
                if value["type"] != "ping" { return value; }
            }
        }
    }).await.expect("frame deadline")
}

async fn connect(url: &str, owner: &str) -> Client {
    let mut req = url.into_client_request().unwrap();
    req.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
    req.headers_mut().insert("Origin", "http://localhost".parse().unwrap());
    req.headers_mut().insert("X-Reference-Token", format!("fixture-{owner}").parse().unwrap());
    let (mut client, _) = connect_async(req).await.unwrap();
    assert_eq!(receive(&mut client).await["type"], "welcome");
    client
}

async fn subscribe(client: &mut Client, channel: &str, signed: &str, expected: &str) -> String {
    let id = json!({"channel":channel,"signed_stream_name":signed}).to_string();
    client.send(Message::Text(json!({"command":"subscribe","identifier":id}).to_string().into())).await.unwrap();
    assert_eq!(receive(client).await, json!({"type":expected,"identifier":id}));
    id
}

async fn ruby(args: Vec<String>) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/rails-reference/bin/turbo-stream");
    let output = tokio::task::spawn_blocking(move || std::process::Command::new(path).args(args).output().unwrap()).await.unwrap();
    assert!(output.status.success(), "Turbo helper failed: {}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout).unwrap()
}

async fn sign(stream: &str) -> String {
    let output = ruby(vec!["sign".into(), stream.into()]).await;
    output.lines().find_map(|line| line.strip_prefix("SIGNED_STREAM=")).expect("Rails signed token").to_owned()
}

async fn append(stream: &str, label: &str) {
    ruby(vec!["append".into(), stream.into(), label.into()]).await;
}

fn assert_turbo_frame(frame: Value, identifier: &str, label: &str) {
    assert_eq!(frame["identifier"], identifier);
    let html = frame["message"].as_str().expect("Turbo HTML must remain a JSON string");
    assert!(html.contains("<turbo-stream"));
    assert!(html.contains("action=\"append\""));
    assert!(html.contains("target=\"orders\""));
    assert!(html.contains(&format!("<li>{label}</li>")));
    assert!(html.contains("</turbo-stream>"));
}

#[tokio::test]
#[ignore = "Requires real Rails RPC and Redis or Valkey with shared fixture secret"]
async fn turbo_signed_streams_and_real_broadcasts() {
    let backend = GrpcBackend::connect_endpoint(std::env::var("ONECABLE_RAILS_RPC_URL").unwrap(), 8, Duration::from_secs(4)).await.unwrap();
    let (app, publisher) = authenticated::app(Arc::new(backend), AuthConfig {
        cable_url: "http://localhost/cable".into(), allowed_origin: "http://localhost".into(), allow_missing_origin: false,
    });
    let ingress = RedisIngress::connect(&std::env::var("ANYCABLE_REDIS_URL").unwrap(), "__anycable__".into()).await.unwrap();
    let ingress_task = tokio::spawn(ingress.run(publisher));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/cable", listener.local_addr().unwrap());
    let socket_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });

    let public = sign("turbo:public").await;
    let alice_token = sign("turbo:alice").await;
    let bob_token = sign("turbo:bob").await;
    let mut forged = alice_token.clone();
    // Modify the signature, never merely the displayed stream name.
    let last = forged.pop().unwrap();
    forged.push(if last == '0' { '1' } else { '0' });
    let mut alice = connect(&url, "alice").await;
    let mut bob = connect(&url, "bob").await;

    subscribe(&mut alice, "Turbo::StreamsChannel", &forged, "reject_subscription").await;
    let public_id = subscribe(&mut alice, "Turbo::StreamsChannel", &public, "confirm_subscription").await;
    subscribe(&mut alice, "PrivateTurboChannel", &bob_token, "reject_subscription").await;
    let alice_id = subscribe(&mut alice, "PrivateTurboChannel", &alice_token, "confirm_subscription").await;
    let bob_id = subscribe(&mut bob, "PrivateTurboChannel", &bob_token, "confirm_subscription").await;

    append("turbo:public", "public-order").await;
    assert_turbo_frame(receive(&mut alice).await, &public_id, "public-order");
    append("turbo:alice", "alice-order").await;
    assert_turbo_frame(receive(&mut alice).await, &alice_id, "alice-order");
    append("turbo:bob", "bob-order").await;
    assert_turbo_frame(receive(&mut bob).await, &bob_id, "bob-order");
    // Per-stream ordered barriers detect unexpected prior cross-user deliveries.
    append("turbo:alice", "alice-barrier").await;
    assert_turbo_frame(receive(&mut alice).await, &alice_id, "alice-barrier");
    append("turbo:bob", "bob-barrier").await;
    assert_turbo_frame(receive(&mut bob).await, &bob_id, "bob-barrier");

    assert!(!ingress_task.is_finished());
    alice.close(None).await.unwrap();
    bob.close(None).await.unwrap();
    ingress_task.abort();
    socket_task.abort();
}

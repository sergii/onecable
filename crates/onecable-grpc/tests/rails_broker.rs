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
                let v: Value = serde_json::from_str(&raw).unwrap();
                if v["type"] != "ping" { return v; }
            }
        }
    }).await.unwrap()
}

async fn subscriber(url: &str, owner: &str) -> (Client, String) {
    let mut req = url.into_client_request().unwrap();
    req.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
    req.headers_mut().insert("Origin", "http://localhost".parse().unwrap());
    req.headers_mut().insert("X-Reference-Token", format!("fixture-{owner}").parse().unwrap());
    let (mut client, _) = connect_async(req).await.unwrap();
    assert_eq!(receive(&mut client).await["type"], "welcome");
    let id = json!({"channel":"OrdersChannel","owner":owner}).to_string();
    client.send(Message::Text(json!({"command":"subscribe","identifier":id}).to_string().into())).await.unwrap();
    assert_eq!(receive(&mut client).await, json!({"type":"confirm_subscription","identifier":id}));
    (client, id)
}

async fn ruby_broadcast(stream: &'static str, value: Value) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../examples/rails-reference/bin/broadcast");
    let output = tokio::task::spawn_blocking(move || std::process::Command::new(root).arg(stream).arg(value.to_string()).output().unwrap()).await.unwrap();
    assert!(output.status.success(), "Ruby broadcast failed: {}", String::from_utf8_lossy(&output.stderr));
}

#[tokio::test]
#[ignore = "Requires real Rails RPC and Redis or Valkey"]
async fn rails_standard_broadcast_reaches_only_authorized_websocket() {
    let backend = GrpcBackend::connect_endpoint(std::env::var("ONECABLE_RAILS_RPC_URL").unwrap(), 8, Duration::from_secs(4)).await.unwrap();
    let (app, publisher) = authenticated::app(Arc::new(backend), AuthConfig {
        cable_url: "http://localhost/cable".into(), allowed_origin: "http://localhost".into(), allow_missing_origin: false,
    });
    let ingress = RedisIngress::connect(&std::env::var("ANYCABLE_REDIS_URL").unwrap(), "__anycable__".into()).await.unwrap();
    let ingress_task = tokio::spawn(ingress.run(publisher));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/cable", listener.local_addr().unwrap());
    let socket_task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });
    let (mut alice, alice_id) = subscriber(&url, "alice").await;
    let (mut bob, bob_id) = subscriber(&url, "bob").await;
    ruby_broadcast("orders:alice", json!({"order":"alice-only"})).await;
    ruby_broadcast("orders:bob", json!({"order":"bob-only"})).await;
    ruby_broadcast("notifications:alice", json!({"notice":"alice-only"})).await;
    assert_eq!(receive(&mut alice).await, json!({"identifier":alice_id,"message":{"order":"alice-only"}}));
    assert_eq!(receive(&mut bob).await, json!({"identifier":bob_id,"message":{"order":"bob-only"}}));
    assert_eq!(receive(&mut alice).await, json!({"identifier":alice_id,"message":{"notice":"alice-only"}}));
    // A final publication is an ordering barrier for unexpected cross-user messages.
    ruby_broadcast("orders:bob", json!({"barrier":true})).await;
    assert_eq!(receive(&mut bob).await, json!({"identifier":bob_id,"message":{"barrier":true}}));
    ruby_broadcast("orders:alice", json!({"barrier":true})).await;
    assert_eq!(receive(&mut alice).await, json!({"identifier":alice_id,"message":{"barrier":true}}));
    assert!(!ingress_task.is_finished());
    alice.close(None).await.unwrap();
    bob.close(None).await.unwrap();
    ingress_task.abort();
    socket_task.abort();
}

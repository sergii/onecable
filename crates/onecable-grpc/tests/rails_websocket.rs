use std::{sync::Arc, time::Duration, path::PathBuf};
use futures_util::{SinkExt, StreamExt};
use onecable::authenticated::{self, AuthConfig};
use onecable_grpc::GrpcBackend;
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::{client::IntoClientRequest, Message}, MaybeTlsStream, WebSocketStream};
type Client = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(url: &str, token: &str) -> Client {
    let mut req = url.into_client_request().unwrap();
    req.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
    req.headers_mut().insert("Origin", "http://localhost".parse().unwrap());
    req.headers_mut().insert("X-Reference-Token", token.parse().unwrap());
    connect_async(req).await.unwrap().0
}

async fn receive(client: &mut Client) -> Value {
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let frame = client.next().await.expect("socket closed").expect("socket error");
            if let Message::Text(raw) = frame {
                let value: Value = serde_json::from_str(&raw).unwrap();
                if value["type"] != "ping" { return value; }
            }
        }
    }).await.expect("frame deadline")
}

async fn send(client: &mut Client, value: Value) {
    client.send(Message::Text(value.to_string().into())).await.unwrap();
}

async fn subscribe(client: &mut Client, id: &str) {
    send(client, json!({"command":"subscribe","identifier":id})).await;
    assert_eq!(receive(client).await, json!({"type":"confirm_subscription","identifier":id}));
}

#[tokio::test]
#[ignore = "Requires real Rails RPC server"]
async fn websocket_to_rails_with_two_users_and_trusted_fanout() {
    let uri = std::env::var("ONECABLE_RAILS_RPC_URL").expect("RPC URL");
    let log = PathBuf::from(std::env::var("REFERENCE_EVENTS_PATH").expect("callback log"));
    let baseline = std::fs::read_to_string(&log).unwrap_or_default().lines().count();
    let backend = GrpcBackend::connect_endpoint(uri, 8, Duration::from_secs(4)).await.unwrap();
    let (app, publisher) = authenticated::app(Arc::new(backend), AuthConfig {
        cable_url: "http://localhost/cable".into(),
        allowed_origin: "http://localhost".into(),
        allow_missing_origin: false,
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/cable", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });
    let mut invalid = connect(&url, "invalid").await;
    assert_eq!(receive(&mut invalid).await["reason"], "unauthorized");

    let mut alice = connect(&url, "fixture-alice").await;
    let mut bob = connect(&url, "fixture-bob").await;
    assert_eq!(receive(&mut alice).await["type"], "welcome");
    assert_eq!(receive(&mut bob).await["type"], "welcome");
    let alice_id = r#"{ "channel":"OrdersChannel", "owner":"alice" }"#;
    let bob_id = r#"{"channel":"OrdersChannel","owner":"bob"}"#;
    send(&mut alice, json!({"command":"subscribe","identifier":bob_id})).await;
    assert_eq!(receive(&mut alice).await, json!({"type":"reject_subscription","identifier":bob_id}));
    subscribe(&mut alice, alice_id).await;
    subscribe(&mut bob, bob_id).await;

    assert_eq!(publisher.publish("orders:alice".into(), json!({"id":1})).unwrap(), 1);
    assert_eq!(receive(&mut alice).await, json!({"identifier":alice_id,"message":{"id":1}}));
    assert_eq!(publisher.publish("orders:bob".into(), json!({"id":2})).unwrap(), 1);
    assert_eq!(receive(&mut bob).await, json!({"identifier":bob_id,"message":{"id":2}}));
    assert_eq!(publisher.publish("notifications:alice".into(), json!({"id":3})).unwrap(), 1);
    assert_eq!(receive(&mut alice).await, json!({"identifier":alice_id,"message":{"id":3}}));
    send(&mut alice, json!({"command":"message","identifier":alice_id,"data":r#"{"action":"read","id":"order-1"}"#})).await;
    let reply = receive(&mut alice).await;
    assert_eq!(reply["identifier"], alice_id);
    assert_eq!(reply["message"]["owner"], "alice");
    assert_eq!(reply["message"]["id"], "order-1");

    send(&mut alice, json!({"command":"unsubscribe","identifier":alice_id})).await;
    // A successful re-subscribe is an ordering barrier for the preceding unsubscribe.
    subscribe(&mut alice, alice_id).await;
    alice.close(None).await.unwrap();
    bob.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            let data = std::fs::read_to_string(&log).unwrap_or_default();
            let events: Vec<Value> = data.lines().skip(baseline).filter_map(|line| serde_json::from_str(line).ok()).collect();
            if ["alice","bob"].iter().all(|user| events.iter().any(|e| e["action"] == "disconnect" && e["user"] == *user)) {
                assert!(events.iter().any(|e| e["action"] == "read" && e["user"] == "alice"));
                assert!(events.iter().any(|e| e["action"] == "unsubscribe" && e["user"] == "alice"));
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.expect("Rails callbacks did not complete");
    assert_eq!(publisher.publish("orders:alice".into(), json!({})).unwrap(), 0);
    assert_eq!(publisher.publish("orders:bob".into(), json!({})).unwrap(), 0);
    task.abort();
}

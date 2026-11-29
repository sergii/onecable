use std::{sync::{Arc, atomic::{AtomicUsize, Ordering}}, time::Duration};
use futures_util::{SinkExt, StreamExt};
use onecable::{authenticated::{self, AuthConfig, DisconnectReason}, backend::*};
use serde_json::{json, Value};
use tokio_tungstenite::{connect_async, tungstenite::{client::IntoClientRequest, Message}, MaybeTlsStream, WebSocketStream};
type Client = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

#[derive(Default)]
struct Fake {
    disconnects: AtomicUsize,
    connects: AtomicUsize,
    auth_stalled: tokio::sync::Notify,
    auth_release: tokio::sync::Notify,
    stalled: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
impl Backend for Fake {
    fn connect(&self, req: ConnectRequest) -> BackendFuture<'_, ConnectResponse> {
        Box::pin(async move {
            self.connects.fetch_add(1, Ordering::SeqCst);
            let token = req.environment.headers.get("x-reference-token");
            if token.is_some_and(|v| v == "stall") {
                self.auth_stalled.notify_one();
                self.auth_release.notified().await;
            }
            let allowed = token.is_some_and(|v| v == "alice" || v == "stall");
            Ok(ConnectResponse {
                status: if allowed { Status::Success } else { Status::Rejected },
                identifiers: "alice".into(),
                transmissions: if allowed { vec![json!({"type":"welcome"}).to_string()] } else { vec![] },
                connection_state: State::new(),
            })
        })
    }
    fn command(&self, req: CommandRequest) -> BackendFuture<'_, CommandResponse> {
        Box::pin(async move {
            if req.kind == CommandKind::Perform && req.identifier == "slow" {
                self.stalled.notify_one();
                self.release.notified().await;
            }
            let denied = req.identifier == "bob";
            let mut result = CommandResponse {
                status: if denied { Status::Rejected } else { Status::Success },
                disconnect: false, stop_all_streams: false, streams: vec![], stopped_streams: vec![],
                transmissions: vec![], connection_state: State::new(), subscription_state: State::new(),
            };
            if req.kind == CommandKind::Subscribe && !denied {
                result.streams = if req.identifier == "slow" || req.identifier == "healthy" {
                    vec![format!("isolation:{}", req.identifier)]
                } else {
                    vec!["orders:alice".into(), "notifications:alice".into()]
                };
                result.transmissions.push(json!({"type":"confirm_subscription","identifier":req.identifier}).to_string());
            }
            if req.kind == CommandKind::Perform {
                result.stopped_streams.push("notifications:alice".into());
                result.transmissions.push(json!({"identifier":req.identifier,"message":{"action":"read"}}).to_string());
            }
            Ok(result)
        })
    }
    fn disconnect(&self, _req: DisconnectRequest) -> BackendFuture<'_, ()> {
        Box::pin(async move { self.disconnects.fetch_add(1, Ordering::SeqCst); Ok(()) })
    }
}
async fn start() -> (String, authenticated::Publisher, Arc<Fake>, tokio::task::JoinHandle<()>) {
    start_with_limit(100_000).await
}
async fn start_with_limit(limit: usize) -> (String, authenticated::Publisher, Arc<Fake>, tokio::task::JoinHandle<()>) {
    start_with_limits(limit, 128).await
}
async fn start_with_limits(limit: usize, auth_limit: usize) -> (String, authenticated::Publisher, Arc<Fake>, tokio::task::JoinHandle<()>) {
    let backend = Arc::new(Fake::default());
    let (app, publisher) = authenticated::app_with_limits(backend.clone(), AuthConfig {
        cable_url:"http://localhost/cable".into(), allowed_origin:"http://localhost".into(), allow_missing_origin:false,
    }, limit, auth_limit);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/cable", listener.local_addr().unwrap());
    let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap(); });
    (url, publisher, backend, task)
}
async fn connect(url: &str, token: &str, origin: &str) -> Result<Client, tokio_tungstenite::tungstenite::Error> {
    let mut req = url.into_client_request().unwrap();
    req.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
    req.headers_mut().insert("Origin", origin.parse().unwrap());
    req.headers_mut().insert("X-Reference-Token", token.parse().unwrap());
    connect_async(req).await.map(|(client, _)| client)
}
async fn recv(client: &mut Client) -> Value {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(2), client.next()).await.unwrap().unwrap().unwrap();
        if let Message::Text(raw) = frame {
            let value: Value = serde_json::from_str(&raw).unwrap();
            if value["type"] != "ping" { return value; }
        }
    }
}
async fn send(client: &mut Client, value: Value) {
    client.send(Message::Text(value.to_string().into())).await.unwrap();
}

#[tokio::test]
async fn authorization_multistream_delivery_and_cleanup() {
    let (url, publisher, backend, task) = start().await;
    assert!(connect(&url, "alice", "http://foreign").await.is_err());
    let mut rejected = connect(&url, "invalid", "http://localhost").await.unwrap();
    assert_eq!(recv(&mut rejected).await["reason"], "unauthorized");
    let mut client = connect(&url, "alice", "http://localhost").await.unwrap();
    assert_eq!(recv(&mut client).await["type"], "welcome");
    send(&mut client, json!({"command":"subscribe","identifier":"bob"})).await;
    assert_eq!(recv(&mut client).await["type"], "reject_subscription");
    assert_eq!(publisher.publish("orders:bob".into(), json!({"private":true})).unwrap(), 0);
    let id = r#"{ "channel":"OrdersChannel" }"#;
    send(&mut client, json!({"command":"subscribe","identifier":id})).await;
    assert_eq!(recv(&mut client).await, json!({"type":"confirm_subscription","identifier":id}));
    assert_eq!(publisher.publish("orders:alice".into(), json!({"id":1})).unwrap(), 1);
    assert_eq!(recv(&mut client).await, json!({"identifier":id,"message":{"id":1}}));
    assert_eq!(publisher.publish("notifications:alice".into(), json!({"id":2})).unwrap(), 1);
    assert_eq!(recv(&mut client).await, json!({"identifier":id,"message":{"id":2}}));
    send(&mut client, json!({"command":"message","identifier":id,"data":"{}"})).await;
    assert_eq!(recv(&mut client).await["message"]["action"], "read");
    assert_eq!(publisher.publish("notifications:alice".into(), json!({})).unwrap(), 0);
    client.close(None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while backend.disconnects.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(backend.disconnects.load(Ordering::SeqCst), 1);
    assert_eq!(publisher.publish("orders:alice".into(), json!({})).unwrap(), 0);
    task.abort();
}

#[tokio::test]
async fn rpc_stall_queue_overflow_isolates_healthy_session() {
    let (url, publisher, backend, task) = start().await;
    let mut slow = connect(&url, "alice", "http://localhost").await.unwrap();
    let mut healthy = connect(&url, "alice", "http://localhost").await.unwrap();
    for (client, id) in [(&mut slow, "slow"), (&mut healthy, "healthy")] {
        assert_eq!(recv(client).await["type"], "welcome");
        send(client, json!({"command":"subscribe","identifier":id})).await;
        assert_eq!(recv(client).await, json!({"type":"confirm_subscription","identifier":id}));
    }
    send(&mut slow, json!({"command":"message","identifier":"slow","data":"{}"})).await;
    tokio::time::timeout(Duration::from_secs(2), backend.stalled.notified()).await.unwrap();

    // Fill the indexed queue while the session is blocked in the backend RPC.
    for seq in 0..=256 {
        assert_eq!(publisher.publish("isolation:slow".into(), json!({"seq":seq})).unwrap(), 1);
    }
    for seq in 0..8 {
        assert_eq!(publisher.publish("isolation:healthy".into(), json!({"seq":seq})).unwrap(), 1);
        assert_eq!(recv(&mut healthy).await, json!({"identifier":"healthy","message":{"seq":seq}}));
    }
    backend.release.notify_one();
    assert_eq!(recv(&mut slow).await["message"]["action"], "read");
    let disconnected = recv(&mut slow).await;
    assert_eq!(disconnected["type"], "disconnect");
    assert_eq!(disconnected["reason"], "server_restart");
    tokio::time::timeout(Duration::from_secs(2), async {
        while backend.disconnects.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    }).await.unwrap();
    assert_eq!(publisher.publish("isolation:slow".into(), json!({})).unwrap(), 0);
    assert_eq!(publisher.failure_count(DisconnectReason::QueueOverflow), 1);
    assert_eq!(publisher.failure_count(DisconnectReason::SendTimeout), 0);
    assert_eq!(publisher.failure_count(DisconnectReason::SendBatchTimeout), 0);
    assert_eq!(publisher.publish("isolation:healthy".into(), json!({"seq":8})).unwrap(), 1);
    assert_eq!(recv(&mut healthy).await, json!({"identifier":"healthy","message":{"seq":8}}));
    healthy.close(None).await.unwrap();
    task.abort();
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn nonreading_socket_isolated_under_sustained_publication() {
    let (url, publisher, backend, task) = start().await;
    let mut slow = connect(&url, "alice", "http://localhost").await.unwrap();
    let mut healthy = connect(&url, "alice", "http://localhost").await.unwrap();
    for (client, id) in [(&mut slow, "slow"), (&mut healthy, "healthy")] {
        assert_eq!(recv(client).await["type"], "welcome");
        send(client, json!({"command":"subscribe","identifier":id})).await;
        assert_eq!(recv(client).await, json!({"type":"confirm_subscription","identifier":id}));
    }

    // Keep the slow socket open without polling it. Pace publications to avoid
    // a synthetic instantaneous queue overflow; no backend RPC is stalled.
    let payload = json!({"data":"x".repeat(12 * 1024)});
    let mut sent = 0;
    let mut healthy_deliveries = 0;
    let started = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if publisher.publish("isolation:slow".into(), payload.clone()).unwrap() == 0 {
                break;
            }
            sent += 1;
            if sent % 32 == 0 {
                assert_eq!(publisher.publish("isolation:healthy".into(), json!({"seq":healthy_deliveries})).unwrap(), 1);
                assert_eq!(recv(&mut healthy).await, json!({"identifier":"healthy","message":{"seq":healthy_deliveries}}));
                healthy_deliveries += 1;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }).await.expect("nonreading session did not release its routing membership");
    assert!(healthy_deliveries > 0);
    assert_eq!(publisher.publish("isolation:healthy".into(), json!({"final":true})).unwrap(), 1);
    assert_eq!(recv(&mut healthy).await, json!({"identifier":"healthy","message":{"final":true}}));
    tokio::time::timeout(Duration::from_secs(12), async {
        while backend.disconnects.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("backend disconnect callback did not complete");
    let overflow = publisher.failure_count(DisconnectReason::QueueOverflow);
    let timeout = publisher.failure_count(DisconnectReason::SendTimeout);
    assert!(overflow + timeout > 0, "expected a backpressure failure");
    assert_eq!(publisher.failure_count(DisconnectReason::RoutingClosed), 0);
    eprintln!("F01 failure counters: queue_overflow={overflow} send_timeout={timeout}");
    eprintln!("F01 nonreading socket: publications={sent} healthy_deliveries={healthy_deliveries} elapsed_ms={}", started.elapsed().as_millis());
    drop(slow);
    healthy.close(None).await.unwrap();
    task.abort();
}

#[tokio::test]
async fn admission_rejects_before_rpc_and_recovers_after_close() {
    let (url, publisher, backend, task) = start_with_limit(1).await;
    let mut first = connect(&url, "alice", "http://localhost").await.unwrap();
    assert_eq!(recv(&mut first).await["type"], "welcome");
    let rejected = connect(&url, "alice", "http://localhost").await;
    assert!(matches!(rejected, Err(tokio_tungstenite::tungstenite::Error::Http(response)) if response.status().as_u16() == 503));
    assert_eq!(backend.connects.load(Ordering::SeqCst), 1);
    assert_eq!(publisher.failure_count(DisconnectReason::AdmissionRejected), 1);
    first.close(None).await.unwrap();
    let mut next = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(client) = connect(&url, "alice", "http://localhost").await { break client; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(recv(&mut next).await["type"], "welcome");
    assert_eq!(backend.connects.load(Ordering::SeqCst), 2);
    next.close(None).await.unwrap();
    task.abort();
}

#[tokio::test]
async fn admission_recovers_after_rejected_authentication() {
    let (url, _, backend, task) = start_with_limit(1).await;
    let mut rejected = connect(&url, "invalid", "http://localhost").await.unwrap();
    assert_eq!(recv(&mut rejected).await["reason"], "unauthorized");
    let mut next = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(client) = connect(&url, "alice", "http://localhost").await { break client; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.unwrap();
    assert_eq!(recv(&mut next).await["type"], "welcome");
    assert_eq!(backend.connects.load(Ordering::SeqCst), 2);
    next.close(None).await.unwrap();
    task.abort();
}

#[tokio::test]
async fn concurrent_admission_never_exceeds_limit() {
    let (url, publisher, backend, task) = start_with_limit(2).await;
    let results = futures_util::future::join_all((0..8).map(|_| connect(&url, "alice", "http://localhost"))).await;
    let mut admitted = Vec::new();
    for result in results {
        match result {
            Ok(client) => admitted.push(client),
            Err(tokio_tungstenite::tungstenite::Error::Http(response)) => assert_eq!(response.status().as_u16(), 503),
            Err(error) => panic!("unexpected connection error: {error}"),
        }
    }
    assert_eq!(admitted.len(), 2);
    for client in &mut admitted { assert_eq!(recv(client).await["type"], "welcome"); }
    assert_eq!(backend.connects.load(Ordering::SeqCst), 2);
    assert_eq!(publisher.failure_count(DisconnectReason::AdmissionRejected), 6);
    drop(admitted);
    task.abort();
}

#[tokio::test]
async fn pending_authentication_is_bounded_and_existing_session_survives() {
    let (url, publisher, backend, task) = start_with_limits(4, 1).await;
    let mut healthy = connect(&url, "alice", "http://localhost").await.unwrap();
    assert_eq!(recv(&mut healthy).await["type"], "welcome");
    send(&mut healthy, json!({"command":"subscribe","identifier":"healthy"})).await;
    assert_eq!(recv(&mut healthy).await["type"], "confirm_subscription");
    let mut stalled = connect(&url, "stall", "http://localhost").await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), backend.auth_stalled.notified()).await.unwrap();
    let rejected = connect(&url, "alice", "http://localhost").await;
    assert!(matches!(rejected, Err(tokio_tungstenite::tungstenite::Error::Http(response)) if response.status().as_u16() == 503));
    assert_eq!(backend.connects.load(Ordering::SeqCst), 2);
    assert_eq!(publisher.failure_count(DisconnectReason::AuthenticationAdmissionRejected), 1);
    assert_eq!(publisher.failure_count(DisconnectReason::AdmissionRejected), 0);
    assert_eq!(publisher.publish("isolation:healthy".into(), json!({"ok":true})).unwrap(), 1);
    assert_eq!(recv(&mut healthy).await, json!({"identifier":"healthy","message":{"ok":true}}));
    backend.auth_release.notify_one();
    assert_eq!(recv(&mut stalled).await["type"], "welcome");
    let mut next = connect(&url, "alice", "http://localhost").await.unwrap();
    assert_eq!(recv(&mut next).await["type"], "welcome");
    assert_eq!(backend.connects.load(Ordering::SeqCst), 3);
    drop((healthy, stalled, next));
    task.abort();
}

#[tokio::test]
async fn pending_authentication_capacity_recovers_after_timeout() {
    let (url, publisher, backend, task) = start_with_limits(3, 1).await;
    let mut stalled = connect(&url, "stall", "http://localhost").await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), backend.auth_stalled.notified()).await.unwrap();
    let rejected = connect(&url, "alice", "http://localhost").await;
    assert!(matches!(rejected, Err(tokio_tungstenite::tungstenite::Error::Http(response)) if response.status().as_u16() == 503));
    let frame = tokio::time::timeout(Duration::from_secs(7), stalled.next()).await.unwrap().unwrap().unwrap();
    let Message::Text(raw) = frame else { panic!("expected disconnect frame"); };
    let value: Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(value["type"], "disconnect");
    assert_eq!(value["reason"], "server_restart");
    let mut next = connect(&url, "alice", "http://localhost").await.unwrap();
    assert_eq!(recv(&mut next).await["type"], "welcome");
    assert_eq!(backend.connects.load(Ordering::SeqCst), 2);
    assert_eq!(publisher.failure_count(DisconnectReason::AuthenticationAdmissionRejected), 1);
    drop((stalled, next));
    task.abort();
}

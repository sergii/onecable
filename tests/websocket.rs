use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::{net::TcpStream, time::{timeout, Duration}};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
    MaybeTlsStream, WebSocketStream,
};

type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn start() -> (String, tokio::task::JoinHandle<()>) {
    start_with_delivery(onecable::routing::RoutingMode::default(), onecable::delivery::DeliveryMode::default()).await
}

async fn start_with_mode(mode: onecable::routing::RoutingMode) -> (String, tokio::task::JoinHandle<()>) {
    start_with_delivery(mode, onecable::delivery::DeliveryMode::Individual).await
}

async fn start_with_delivery(mode: onecable::routing::RoutingMode, delivery: onecable::delivery::DeliveryMode) -> (String, tokio::task::JoinHandle<()>) {
    start_with_write_buffer(mode, delivery, None).await
}

async fn start_with_write_buffer(mode: onecable::routing::RoutingMode, delivery: onecable::delivery::DeliveryMode, write_buffer: Option<usize>) -> (String, tokio::task::JoinHandle<()>) {
    start_with_interning(mode, delivery, write_buffer, false).await
}

async fn start_with_interning(mode: onecable::routing::RoutingMode, delivery: onecable::delivery::DeliveryMode, write_buffer: Option<usize>, intern: bool) -> (String, tokio::task::JoinHandle<()>) {
    start_with_heartbeat(mode, delivery, write_buffer, intern, false).await
}

async fn start_with_heartbeat(mode: onecable::routing::RoutingMode, delivery: onecable::delivery::DeliveryMode, write_buffer: Option<usize>, intern: bool, shared: bool) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, onecable::server::app_with_heartbeat(None, write_buffer, mode, delivery, intern, shared)).await.unwrap();
    });
    (format!("ws://{address}/cable"), task)
}

async fn connect(url: &str) -> Client {
    let mut request = url.into_client_request().unwrap();
    request.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
    let (mut client, response) = connect_async(request).await.unwrap();
    assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "actioncable-v1-json");
    assert_eq!(receive(&mut client).await, json!({"type":"welcome"}));
    client
}

async fn transmit(client: &mut Client, value: Value) {
    timeout(Duration::from_secs(2), client.send(Message::Text(value.to_string().into())))
        .await.unwrap().unwrap();
}

async fn receive(client: &mut Client) -> Value {
    let message = timeout(Duration::from_secs(5), client.next()).await.unwrap().unwrap().unwrap();
    serde_json::from_str(message.to_text().unwrap()).unwrap()
}

async fn subscribe(client: &mut Client, id: &str) {
    transmit(client, json!({"command":"subscribe","identifier":id})).await;
    assert_eq!(receive(client).await, json!({"type":"confirm_subscription","identifier":id}));
}

#[tokio::test]
async fn room_fanout_and_unsubscribe() {
    for mode in [onecable::routing::RoutingMode::Global, onecable::routing::RoutingMode::Indexed, onecable::routing::RoutingMode::IndexedCompact, onecable::routing::RoutingMode::IndexedLazy, onecable::routing::RoutingMode::IndexedSmallRegistry, onecable::routing::RoutingMode::IndexedLowMemory] {
    let (url, task) = start_with_mode(mode).await;
    let mut a = connect(&url).await;
    let mut b = connect(&url).await;
    let mut c = connect(&url).await;
    let room = r#"{"channel":"DemoChannel","room":"a"}"#;
    let other = r#"{"channel":"DemoChannel","room":"b"}"#;
    subscribe(&mut a, room).await;
    subscribe(&mut b, room).await;
    subscribe(&mut c, other).await;
    let speak = json!({"command":"message","identifier":room,"data":"{\"action\":\"speak\",\"text\":\"hello\"}"});
    transmit(&mut a, speak.clone()).await;
    let expected = json!({"identifier":room,"message":{"text":"hello"}});
    assert_eq!(receive(&mut a).await, expected);
    assert_eq!(receive(&mut b).await, expected);
    assert!(timeout(Duration::from_millis(150), c.next()).await.is_err());

    transmit(&mut b, json!({"command":"unsubscribe","identifier":room})).await;
    // A confirmation on the same socket proves the unsubscribe was processed.
    subscribe(&mut b, other).await;
    transmit(&mut a, speak).await;
    assert_eq!(receive(&mut a).await, expected);
    assert!(timeout(Duration::from_millis(150), b.next()).await.is_err());
    task.abort();
    }
}

#[tokio::test]
async fn rejects_unknown_channel_and_sends_heartbeat() {
    let (url, task) = start().await;
    let mut client = connect(&url).await;
    let id = r#"{"channel":"PrivateChannel","room":"a"}"#;
    transmit(&mut client, json!({"command":"subscribe","identifier":id})).await;
    assert_eq!(receive(&mut client).await, json!({"type":"reject_subscription","identifier":id}));
    let heartbeat = receive(&mut client).await;
    assert_eq!(heartbeat["type"], "ping");
    assert!(heartbeat["message"].is_u64());
    task.abort();
}

#[tokio::test]
async fn rejects_unsupported_protocol_and_foreign_origin() {
    let (url, task) = start().await;
    assert!(connect_async(url.as_str()).await.is_err());
    let mut request = url.as_str().into_client_request().unwrap();
    request.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
    request.headers_mut().insert("Origin", "https://foreign.example".parse().unwrap());
    assert!(connect_async(request).await.is_err());
    task.abort();
}

#[tokio::test]
async fn accepts_same_origin_on_custom_port() {
    let (url, task) = start().await;
    let mut request = url.as_str().into_client_request().unwrap();
    let origin = url.replace("ws://", "http://").replace("/cable", "");
    request.headers_mut().insert("Sec-WebSocket-Protocol", "actioncable-v1-json".parse().unwrap());
    request.headers_mut().insert("Origin", origin.parse().unwrap());
    let (mut client, _) = connect_async(request).await.unwrap();
    assert_eq!(receive(&mut client).await, json!({"type":"welcome"}));
    task.abort();
}

#[tokio::test]
async fn serves_playground() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let (url, task) = start().await;
    let address = url.trim_start_matches("ws://").trim_end_matches("/cable");
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream.write_all(format!("GET /playground HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
    let mut response = String::new();
    timeout(Duration::from_secs(5), stream.read_to_string(&mut response)).await.unwrap().unwrap();
    assert!(response.starts_with("HTTP/1.1 200"));
    assert!(response.contains("Onecable Playground"));
    task.abort();
}

#[tokio::test]
async fn accepts_message_larger_than_default_read_buffer() {
    let (url, task) = start().await;
    let mut a = connect(&url).await;
    let mut b = connect(&url).await;
    let room = r#"{"channel":"DemoChannel","room":"large"}"#;
    subscribe(&mut a, room).await;
    subscribe(&mut b, room).await;
    // The read buffer is not the maximum frame size.
    for size in [4096, 8192, 15000] {
        let payload = "x".repeat(size);
        let data = json!({"action":"speak","text":payload}).to_string();
        transmit(&mut a, json!({"command":"message","identifier":room,"data":data})).await;
        let expected = json!({"identifier":room,"message":{"text":payload}});
        assert_eq!(receive(&mut a).await, expected);
        assert_eq!(receive(&mut b).await, expected);
    }
    task.abort();
}

#[tokio::test]
async fn shared_delivery_preserves_distinct_identifiers_and_large_messages() {
    for mode in [onecable::routing::RoutingMode::Global, onecable::routing::RoutingMode::Indexed, onecable::routing::RoutingMode::IndexedCompact, onecable::routing::RoutingMode::IndexedLazy, onecable::routing::RoutingMode::IndexedSmallRegistry, onecable::routing::RoutingMode::IndexedLowMemory] {
        let (url, task) = start_with_delivery(mode, onecable::delivery::DeliveryMode::Shared).await;
        let mut a = connect(&url).await;
        let mut b = connect(&url).await;
        let first = r#"{"channel":"DemoChannel","room":"shared"}"#;
        let second = r#"{ "room":"shared", "channel":"DemoChannel" }"#;
        subscribe(&mut a, first).await;
        subscribe(&mut b, second).await;
        let payload = "x".repeat(8192) + " ☃";
        let data = json!({"action":"speak","text":payload}).to_string();
        transmit(&mut a, json!({"command":"message","identifier":first,"data":data})).await;
        assert_eq!(receive(&mut a).await, json!({"identifier":first,"message":{"text":payload}}));
        assert_eq!(receive(&mut b).await, json!({"identifier":second,"message":{"text":payload}}));
        task.abort();
    }
}

#[test]
fn benchmark_validated_modes_are_defaults() {
    assert!(matches!(onecable::routing::RoutingMode::default(), onecable::routing::RoutingMode::Indexed));
    assert!(matches!(onecable::delivery::DeliveryMode::default(), onecable::delivery::DeliveryMode::Shared));
}

#[tokio::test]
async fn write_buffer_override_preserves_large_frames_and_order() {
    for size in [None, Some(0), Some(4096), Some(131072)] {
        let (url, task) = start_with_write_buffer(
            onecable::routing::RoutingMode::Indexed,
            onecable::delivery::DeliveryMode::Shared,
            size,
        ).await;
        let mut a = connect(&url).await;
        let mut b = connect(&url).await;
        let room = r#"{"channel":"DemoChannel","room":"write-buffer"}"#;
        subscribe(&mut a, room).await;
        subscribe(&mut b, room).await;
        for seq in 0..3 {
            let payload = format!("{seq}:{}", "x".repeat(12000));
            let data = json!({"action":"speak","text":payload}).to_string();
            transmit(&mut a, json!({"command":"message","identifier":room,"data":data})).await;
            let expected = json!({"identifier":room,"message":{"text":payload}});
            assert_eq!(receive(&mut a).await, expected);
            assert_eq!(receive(&mut b).await, expected);
        }
        task.abort();
    }
}

#[tokio::test]
async fn interned_subscriptions_preserve_distinct_identifiers_and_unsubscribe() {
    let (url, task) = start_with_interning(
        onecable::routing::RoutingMode::Indexed,
        onecable::delivery::DeliveryMode::Shared,
        None,
        true,
    ).await;
    let mut a = connect(&url).await;
    let mut b = connect(&url).await;
    let first = r#"{"channel":"DemoChannel","room":"interned"}"#;
    let second = r#"{ "room":"interned", "channel":"DemoChannel" }"#;
    subscribe(&mut a, first).await;
    subscribe(&mut a, second).await;
    subscribe(&mut a, first).await;
    subscribe(&mut b, first).await;
    let message = json!({"command":"message","identifier":first,"data":"{\"action\":\"speak\",\"text\":\"hello\"}"});
    transmit(&mut b, message.clone()).await;
    let mut ids = vec![receive(&mut a).await["identifier"].as_str().unwrap().to_owned(), receive(&mut a).await["identifier"].as_str().unwrap().to_owned()];
    ids.sort();
    let mut expected = vec![first.to_owned(), second.to_owned()];
    expected.sort();
    assert_eq!(ids, expected);
    assert_eq!(receive(&mut b).await["identifier"], first);
    transmit(&mut a, json!({"command":"unsubscribe","identifier":first})).await;
    subscribe(&mut a, second).await;
    transmit(&mut b, message).await;
    assert_eq!(receive(&mut a).await["identifier"], second);
    assert_eq!(receive(&mut b).await["identifier"], first);
    assert!(timeout(Duration::from_millis(150), a.next()).await.is_err());
    task.abort();
}

#[tokio::test]
async fn lazy_queue_preserves_welcome_heartbeat_and_first_subscription() {
    let (url, task) = start_with_mode(onecable::routing::RoutingMode::IndexedLazy).await;
    let mut client = connect(&url).await;
    assert_eq!(receive(&mut client).await["type"], "ping");
    let id = r#"{"channel":"DemoChannel","room":"lazy"}"#;
    subscribe(&mut client, id).await;
    let data = json!({"action":"speak","text":"first"}).to_string();
    transmit(&mut client, json!({"command":"message","identifier":id,"data":data})).await;
    assert_eq!(receive(&mut client).await, json!({"identifier":id,"message":{"text":"first"}}));
    task.abort();
}

#[tokio::test]
async fn shared_heartbeat_preserves_timestamp_and_subscription() {
    let (url, task) = start_with_heartbeat(onecable::routing::RoutingMode::Indexed,
        onecable::delivery::DeliveryMode::Shared, None, false, true).await;
    let mut a = connect(&url).await;
    let mut b = connect(&url).await;
    for client in [&mut a, &mut b] {
        let ping = receive(client).await;
        assert_eq!(ping["type"], "ping");
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
        assert!(ping["message"].as_u64().unwrap().abs_diff(now) <= 5);
    }
    let id = r#"{"channel":"DemoChannel","room":"heartbeat"}"#;
    subscribe(&mut a, id).await;
    let data = json!({"action":"speak","text":"ok"}).to_string();
    transmit(&mut a, json!({"command":"message","identifier":id,"data":data})).await;
    assert_eq!(receive(&mut a).await, json!({"identifier":id,"message":{"text":"ok"}}));
    task.abort();
}

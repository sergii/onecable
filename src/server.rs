use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{
        ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{header, HeaderMap, StatusCode},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{delivery::{DeliveryMode, Payload}, protocol::{self, Command}, routing::{Bus, Event, ReceiveError, RoutingMode}};

use crate::subscriptions::{Pool, Subscriptions};
use crate::heartbeat::Heartbeat;

pub const DEFAULT_READ_BUFFER_BYTES: usize = 4 * 1024;
const MAX_SUBSCRIPTIONS: usize = 64;
const MAX_FRAME_BYTES: usize = 16 * 1024;
const SEND_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
struct AppState {
    events: Bus,
    read_buffer_size: Option<usize>,
    write_buffer_size: Option<usize>,
    delivery_mode: DeliveryMode,
    subscription_pool: Option<Arc<Pool>>,
    small_registry: bool,
    heartbeat_cache: Option<Arc<Heartbeat>>,
}

pub fn app() -> Router {
    app_with_read_buffer(None)
}

pub fn app_with_read_buffer(read_buffer_size: Option<usize>) -> Router {
    app_with_config(read_buffer_size, RoutingMode::default())
}

pub fn app_with_config(read_buffer_size: Option<usize>, routing_mode: RoutingMode) -> Router {
    app_with_delivery(read_buffer_size, routing_mode, DeliveryMode::default())
}

pub fn app_with_delivery(read_buffer_size: Option<usize>, routing_mode: RoutingMode, delivery_mode: DeliveryMode) -> Router {
    app_with_buffers(read_buffer_size, None, routing_mode, delivery_mode)
}

pub fn app_with_buffers(read_buffer_size: Option<usize>, write_buffer_size: Option<usize>, routing_mode: RoutingMode, delivery_mode: DeliveryMode) -> Router {
    app_with_subscription_interning(read_buffer_size, write_buffer_size, routing_mode, delivery_mode, false)
}

pub fn app_with_subscription_interning(read_buffer_size: Option<usize>, write_buffer_size: Option<usize>, routing_mode: RoutingMode, delivery_mode: DeliveryMode, intern: bool) -> Router {
    app_with_heartbeat(read_buffer_size, write_buffer_size, routing_mode, delivery_mode, intern, false)
}

pub fn app_with_heartbeat(read_buffer_size: Option<usize>, write_buffer_size: Option<usize>, routing_mode: RoutingMode, delivery_mode: DeliveryMode, intern: bool, shared_heartbeat: bool) -> Router {
    let events = Bus::new(routing_mode);
    let heartbeat_cache = shared_heartbeat.then(|| Arc::new(Heartbeat::default()));
    let subscription_pool = intern.then(|| Arc::new(Pool::default()));
    let small_registry = routing_mode.small_registry();
    Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/cable", get(upgrade))
        .route("/_broadcast", post(publish))
        .route("/playground", get(|| async { Html(include_str!("../assets/playground.html")) }))
        .with_state(AppState { events, read_buffer_size, write_buffer_size, delivery_mode, subscription_pool, small_registry, heartbeat_cache })
}

fn allowed_origin(headers: &HeaderMap) -> bool {
    match headers.get(header::ORIGIN) {
        None => true, // Local command-line clients do not send an Origin.
        Some(value) => {
            let Ok(origin) = value.to_str() else { return false; };
            if matches!(origin, "http://localhost:3000" | "http://127.0.0.1:3000") {
                return true;
            }
            let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
                return false;
            };
            let Ok(authority) = host.parse::<axum::http::uri::Authority>() else {
                return false;
            };
            matches!(authority.host(), "localhost" | "127.0.0.1")
                && origin == format!("http://{host}")
        },
    }
}

async fn upgrade(
    State(state): State<AppState>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    if !allowed_origin(&headers) {
        return StatusCode::FORBIDDEN.into_response();
    }
    let supported = headers
        .get(header::SEC_WEBSOCKET_PROTOCOL)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|p| p.trim() == protocol::SUBPROTOCOL));
    if !supported {
        return StatusCode::BAD_REQUEST.into_response();
    }

    let ws = ws.read_buffer_size(state.read_buffer_size.unwrap_or(DEFAULT_READ_BUFFER_BYTES));
    let ws = match state.write_buffer_size {
        Some(size) => ws.write_buffer_size(size),
        None => ws,
    };
    ws.protocols([protocol::SUBPROTOCOL])
        .max_message_size(MAX_FRAME_BYTES)
        .max_frame_size(MAX_FRAME_BYTES)
        .on_upgrade(move |socket| connection(socket, state))
}

async fn send(socket: &mut WebSocket, value: Value) -> bool {
    send_encoded(socket, value.to_string().into()).await
}

async fn send_encoded(socket: &mut WebSocket, frame: Utf8Bytes) -> bool {
    matches!(
        tokio::time::timeout(
            SEND_TIMEOUT,
            socket.send(Message::Text(frame))
        )
        .await,
        Ok(Ok(()))
    )
}

async fn connection(mut socket: WebSocket, state: AppState) {
    let mut events = state.events.connect();
    let mut subscriptions = if state.small_registry && state.subscription_pool.is_none() {
        Subscriptions::compact()
    } else {
        Subscriptions::new(state.subscription_pool.clone())
    };
    if !send(&mut socket, protocol::welcome()).await {
        return;
    }
    let mut heartbeat = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(3),
        Duration::from_secs(3),
    );
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                let epoch = SystemTime::now().duration_since(UNIX_EPOCH)
                    .unwrap_or_default().as_secs();
                let sent = if let Some(cache) = &state.heartbeat_cache {
                    send_encoded(&mut socket, cache.frame(epoch)).await
                } else {
                    send(&mut socket, protocol::ping(epoch)).await
                };
                if !sent { break; }
            }
            incoming = socket.recv() => {
                match incoming {
                    Some(Ok(Message::Text(raw))) => {
                        let Ok(command) = serde_json::from_str::<Command>(&raw) else {
                            continue;
                        };
                        match command {
                            Command::Subscribe { identifier } => {
                                let response = if subscriptions.get(&identifier).is_some() {
                                    protocol::confirm(&identifier)
                                } else if subscriptions.len() < MAX_SUBSCRIPTIONS {
                                    match protocol::demo_room(&identifier).or_else(|| protocol::pubsub_room(&identifier)) {
                                        Some(room) => {
                                            events.subscribe(&room);
                                            subscriptions.insert(identifier.clone(), room);
                                            protocol::confirm(&identifier)
                                        }
                                        None => protocol::reject(&identifier),
                                    }
                                } else {
                                    protocol::reject(&identifier)
                                };
                                if !send(&mut socket, response).await { break; }
                            }
                            Command::Unsubscribe { identifier } => {
                                if let Some(room) = subscriptions.get(&identifier) {
                                    events.unsubscribe(room);
                                    subscriptions.remove(&identifier);
                                }
                            }
                            Command::Message { identifier, data } => {
                                if let (Some(room), Ok(payload)) =
                                    (subscriptions.get(&identifier), serde_json::from_str::<Value>(&data))
                                {
                                    if protocol::demo_room(&identifier).is_some() && payload.get("action").and_then(Value::as_str) == Some("speak") {
                                        let _ = state.events.publish(Event {
                                            room: room.to_owned(),
                                            payload: Payload::new(json!({"text": payload.get("text").cloned().unwrap_or(Value::Null)}), state.delivery_mode),
                                        });
                                    }
                                }
                            }
                        }
                    }
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => break,
                    Some(Ok(_)) => {}
                }
            }
            event = events.recv() => {
                match event {
                    Ok(event) => {
                        for (identifier, room) in subscriptions.iter() {
                            if room == event.room.as_str()
                                && !send_encoded(&mut socket, event.payload.encode(identifier)).await
                            {
                                return;
                            }
                        }
                    }
                    Err(ReceiveError::Lagged | ReceiveError::GlobalOverload) => {
                        let _ = send(&mut socket, protocol::disconnect("server_restart")).await;
                        break;
                    }
                    Err(ReceiveError::Closed) => break,
                }
            }
        }
    }
}

#[derive(Deserialize)]
struct Publication {
    stream: String,
    data: String,
}

async fn publish(
    State(state): State<AppState>,
    Json(publication): Json<Publication>,
) -> StatusCode {
    if !protocol::valid_room(&publication.stream) || publication.data.len() > MAX_FRAME_BYTES {
        return StatusCode::BAD_REQUEST;
    }
    let Ok(payload) = serde_json::from_str::<Value>(&publication.data) else {
        return StatusCode::BAD_REQUEST;
    };
    let _ = state.events.publish(Event { room: publication.stream, payload: Payload::new(payload, state.delivery_mode) });
    StatusCode::CREATED
}

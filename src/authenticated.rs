//! Isolated authenticated transport experiment. No demo publisher routes.
use std::{sync::{Arc, atomic::{AtomicU64, Ordering}}, time::{Duration, SystemTime, UNIX_EPOCH}};
use axum::{
    extract::{State as AxumState, ws::{Message, WebSocket, WebSocketUpgrade}},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get, Router,
};
use serde_json::Value;
use crate::{
    backend::{Backend, CommandKind, ConnectRequest, Environment, Session, SessionError, State, Status},
    delivery::{DeliveryMode, Payload},
    protocol::{self, Command},
    routing::{Bus, Event, RoutingMode},
};

const RPC_TIMEOUT: Duration = Duration::from_secs(5);
const SEND_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_FRAME: usize = 16 * 1024;
const DEFAULT_PENDING_AUTH_LIMIT: usize = 128;

#[derive(Clone)]
pub struct AuthConfig {
    // These values are explicitly configured by the embedding server, not derived from Host.
    pub cable_url: String,
    pub allowed_origin: String,
    pub allow_missing_origin: bool,
}

#[derive(Debug, Clone, Copy)]
pub enum DisconnectReason {
    QueueOverflow,
    SendTimeout,
    SendBatchTimeout,
    SocketSendError,
    RoutingClosed,
    AdmissionRejected,
    AuthenticationAdmissionRejected,
    GlobalQueueOverflow,
}

#[derive(Default)]
struct Diagnostics {
    counts: [AtomicU64; 8],
}

impl Diagnostics {
    fn record(&self, reason: DisconnectReason) {
        self.counts[reason as usize].fetch_add(1, Ordering::Relaxed);
        tracing::debug!(?reason, "authenticated transport failure");
    }
}

#[derive(Clone)]
struct AppState {
    limits: crate::config::ResourceLimits,
    backend: Arc<dyn Backend>,
    events: Bus,
    config: AuthConfig,
    diagnostics: Arc<Diagnostics>,
    admission: Arc<tokio::sync::Semaphore>,
    pending_auth: Arc<tokio::sync::Semaphore>,
}

// Trusted in-process producer only; no HTTP publish endpoint is exposed.
#[derive(Clone)]
pub struct Publisher {
    events: Bus,
    diagnostics: Arc<Diagnostics>,
}

pub use crate::routing::QueueMetricsSnapshot;

impl Publisher {
    /// Observed aggregate metrics for the authenticated indexed router.
    pub fn queue_metrics(&self) -> QueueMetricsSnapshot {
        self.events.queue_metrics().expect("authenticated routing is indexed")
    }

    pub fn failure_count(&self, reason: DisconnectReason) -> u64 {
        self.diagnostics.counts[reason as usize].load(Ordering::Relaxed)
    }

    pub fn publish(&self, stream: String, payload: Value) -> Result<usize, &'static str> {
        if stream.is_empty() || stream.len() > MAX_FRAME || payload.to_string().len() > MAX_FRAME {
            return Err("publication exceeds limits");
        }
        Ok(self.events.publish(Event { room: stream, payload: Payload::new(payload, DeliveryMode::Shared) }))
    }
}

pub async fn serve(listener: tokio::net::TcpListener, backend: Arc<dyn Backend>, config: AuthConfig) -> std::io::Result<()> {
    let limits = crate::config::ResourceLimits::from_env().map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    let (router, _publisher) = app_with_resources(backend, config, limits).map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?;
    axum::serve(listener, router).await
}

pub fn app(backend: Arc<dyn Backend>, config: AuthConfig) -> (Router, Publisher) {
    app_with_resources(backend, config, crate::config::ResourceLimits::default())
        .expect("default resource limits are valid")
}

/// Validate resource configuration before constructing the authenticated router.
pub fn app_with_resources(
    backend: Arc<dyn Backend>,
    config: AuthConfig,
    limits: crate::config::ResourceLimits,
) -> Result<(Router, Publisher), String> {
    limits.validate()?;
    Ok(build_app(backend, config, limits))
}

pub fn app_with_connection_limit(backend: Arc<dyn Backend>, config: AuthConfig, limit: usize) -> (Router, Publisher) {
    app_with_limits(backend, config, limit, DEFAULT_PENDING_AUTH_LIMIT)
}

pub fn app_with_limits(backend: Arc<dyn Backend>, config: AuthConfig, limit: usize, pending_auth_limit: usize) -> (Router, Publisher) {
    build_app(backend, config, crate::config::ResourceLimits { max_connections: limit, max_pending_auth: pending_auth_limit, ..Default::default() })
}

fn build_app(backend: Arc<dyn Backend>, config: AuthConfig, limits: crate::config::ResourceLimits) -> (Router, Publisher) {
    let admission = Arc::new(tokio::sync::Semaphore::new(limits.max_connections));
    let pending_auth = Arc::new(tokio::sync::Semaphore::new(limits.max_pending_auth));
    let events = Bus::with_resources(RoutingMode::Indexed, limits);
    let diagnostics = Arc::new(Diagnostics::default());
    let publisher = Publisher { events: events.clone(), diagnostics: diagnostics.clone() };
    let router = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/cable", get(upgrade))
        .with_state(AppState { backend, events, config, diagnostics, admission, pending_auth, limits });
    (router, publisher)
}

fn forward_headers(headers: &HeaderMap) -> Option<State> {
    let mut result = State::new();
    let mut bytes = 0;
    // Explicit local fixture allowlist; never forward arbitrary proxy headers.
    for name in ["cookie", "authorization", "origin", "user-agent", "x-reference-token"] {
        let mut values = headers.get_all(name).iter();
        if let Some(value) = values.next() {
            if values.next().is_some() { return None; }
            let value = value.to_str().ok()?;
            bytes += name.len() + value.len();
            if bytes > MAX_FRAME { return None; }
            result.insert(name.to_owned(), value.to_owned());
        }
    }
    Some(result)
}

async fn upgrade(AxumState(state): AxumState<AppState>, headers: HeaderMap, ws: WebSocketUpgrade) -> Response {
    let origin_ok = match headers.get(header::ORIGIN) {
        Some(origin) => origin.to_str().is_ok_and(|value| value == state.config.allowed_origin),
        None => state.config.allow_missing_origin,
    };
    if !origin_ok { return StatusCode::FORBIDDEN.into_response(); }
    let supported = headers.get(header::SEC_WEBSOCKET_PROTOCOL).and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|p| p.trim() == protocol::SUBPROTOCOL));
    if !supported { return StatusCode::BAD_REQUEST.into_response(); }
    let Some(headers) = forward_headers(&headers) else { return StatusCode::BAD_REQUEST.into_response(); };
    let Ok(permit) = state.admission.clone().try_acquire_owned() else {
        state.diagnostics.record(DisconnectReason::AdmissionRejected);
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let Ok(auth_permit) = state.pending_auth.clone().try_acquire_owned() else {
        state.diagnostics.record(DisconnectReason::AuthenticationAdmissionRejected);
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    ws.protocols([protocol::SUBPROTOCOL])
        .read_buffer_size(crate::server::DEFAULT_READ_BUFFER_BYTES)
        .max_message_size(MAX_FRAME).max_frame_size(MAX_FRAME)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            connection(socket, state, headers, auth_permit).await;
        })
}

async fn send_message(diagnostics: &Diagnostics, socket: &mut WebSocket, message: Message) -> bool {
    match tokio::time::timeout(SEND_TIMEOUT, socket.send(message)).await {
        Ok(Ok(())) => true,
        Ok(Err(_)) => {
            diagnostics.record(DisconnectReason::SocketSendError);
            false
        }
        Err(_) => {
            diagnostics.record(DisconnectReason::SendTimeout);
            false
        }
    }
}

async fn send(diagnostics: &Diagnostics, socket: &mut WebSocket, frame: String) -> bool {
    send_message(diagnostics, socket, Message::Text(frame.into())).await
}

async fn send_frames(diagnostics: &Diagnostics, socket: &mut WebSocket, frames: Vec<String>) -> bool {
    // Bound total send time, not just each individual frame.
    match tokio::time::timeout(SEND_TIMEOUT, async {
        for frame in frames {
            if !send(diagnostics, socket, frame).await { return false; }
        }
        true
    }).await {
        Ok(result) => result,
        Err(_) => { diagnostics.record(DisconnectReason::SendBatchTimeout); false }
    }
}

fn valid_rejection(frames: &[String], identifier: &str) -> bool {
    frames.len() <= 1 && frames.iter().all(|frame| frame.len() <= MAX_FRAME &&
        serde_json::from_str::<Value>(frame).is_ok_and(|value|
            value["type"] == "reject_subscription" && value["identifier"] == identifier))
}

async fn connection(mut socket: WebSocket, state: AppState, headers: State, auth_permit: tokio::sync::OwnedSemaphorePermit) {
    let mut session = Session::with_resources(state.limits);
    let url = state.config.cable_url.clone();
    let request = ConnectRequest { environment: Environment {
        url: url.clone(), headers: headers.clone(), connection_state: State::new(), subscription_state: State::new(),
    }};
    let result = tokio::time::timeout(RPC_TIMEOUT, state.backend.connect(request)).await;
    drop(auth_permit);
    let response = match result {
        Ok(Ok(response)) => response,
        _ => {
            let _ = send(&state.diagnostics, &mut socket, protocol::disconnect("server_restart").to_string()).await;
            return;
        }
    };
    if response.status != Status::Success {
        let _ = send(&state.diagnostics, &mut socket, serde_json::json!({"type":"disconnect","reason":"unauthorized","reconnect":false}).to_string()).await;
        return;
    }
    if let Ok(frames) = session.authenticate(response) {
        // Do not fabricate a second welcome frame; the backend owns the protocol reply.
        let mut events = state.events.connect();
        if send_frames(&state.diagnostics, &mut socket, frames).await {
            run_session(&mut socket, &state, &mut session, &mut events, &url, &headers).await;
        }
        // Release routing memberships before running a potentially slow disconnect callback.
        drop(events);
    }
    // Close the wire before waiting for backend cleanup.
    let _ = tokio::time::timeout(SEND_TIMEOUT, socket.send(Message::Close(None))).await;
    if let Some(request) = session.disconnect(url, headers) {
        if !matches!(tokio::time::timeout(RPC_TIMEOUT, state.backend.disconnect(request)).await, Ok(Ok(()))) {
            tracing::warn!("authenticated backend disconnect failed");
        }
    }
}

async fn run_session(socket: &mut WebSocket, state: &AppState, session: &mut Session, events: &mut crate::routing::Receiver, url: &str, headers: &State) {
    let mut heartbeat = tokio::time::interval_at(tokio::time::Instant::now() + Duration::from_secs(3), Duration::from_secs(3));
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                let epoch = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
                if !send(&state.diagnostics, socket, protocol::ping(epoch).to_string()).await { return; }
            }
            incoming = socket.recv() => {
                let raw = match incoming {
                    Some(Ok(Message::Text(raw))) => raw,
                    Some(Ok(Message::Close(_))) | Some(Err(_)) | None => return,
                    Some(Ok(_)) => continue,
                };
                let Ok(command) = serde_json::from_str::<Command>(&raw) else { continue; };
                let (kind, identifier, data) = match command {
                    Command::Subscribe { identifier } => (CommandKind::Subscribe, identifier, String::new()),
                    Command::Unsubscribe { identifier } => (CommandKind::Unsubscribe, identifier, String::new()),
                    Command::Message { identifier, data } => (CommandKind::Perform, identifier, data),
                };
                let request = match session.request(kind, identifier.clone(), data, url.to_owned(), headers.clone()) {
                    Ok(request) => request,
                    Err(SessionError::DuplicateSubscription) => {
                        if !send(&state.diagnostics, socket, protocol::confirm(&identifier).to_string()).await { return; }
                        continue;
                    }
                    Err(SessionError::UnknownSubscription) => continue,
                    Err(SessionError::LimitExceeded) if kind == CommandKind::Subscribe => {
                        if !send(&state.diagnostics, socket, protocol::reject(&identifier).to_string()).await { return; }
                        continue;
                    }
                    Err(_) => return,
                };
                let response = match tokio::time::timeout(RPC_TIMEOUT, state.backend.command(request.clone())).await {
                    Ok(Ok(response)) => response,
                    _ => {
                        let _ = send(&state.diagnostics, socket, protocol::disconnect("server_restart").to_string()).await;
                        return;
                    }
                };
                if response.disconnect {
                    // Conservative close: do not apply stream changes after a disconnect decision.
                    let _ = send(&state.diagnostics, socket, protocol::disconnect("remote").to_string()).await;
                    return;
                }
                if response.status == Status::Rejected && kind == CommandKind::Subscribe {
                    if !valid_rejection(&response.transmissions, &identifier) { return; }
                    let frames = if response.transmissions.is_empty() { vec![protocol::reject(&identifier).to_string()] } else { response.transmissions };
                    if !send_frames(&state.diagnostics, socket, frames).await { return; }
                    continue;
                }
                let delta = match session.apply(&request, response) {
                    Ok(delta) => delta,
                    Err(_) => return,
                };
                for stream in delta.removed { events.unsubscribe(&stream); }
                for stream in delta.added { events.subscribe(&stream); }
                if !send_frames(&state.diagnostics, socket, delta.transmissions).await { return; }
            }
            event = events.recv() => {
                let Ok(event) = event else {
                    let reason = match event {
                        Err(crate::routing::ReceiveError::Lagged) => DisconnectReason::QueueOverflow,
                        Err(crate::routing::ReceiveError::GlobalOverload) => DisconnectReason::GlobalQueueOverflow,
                        Err(crate::routing::ReceiveError::Closed) => DisconnectReason::RoutingClosed,
                        Ok(_) => unreachable!(),
                    };
                    state.diagnostics.record(reason);
                    let _ = send(&state.diagnostics, socket, protocol::disconnect("server_restart").to_string()).await;
                    return;
                };
                for identifier in session.identifiers_for_stream(&event.room) {
                    if !send_message(&state.diagnostics, socket, Message::Text(event.payload.encode(identifier))).await {
                        return;
                    }
                }
            }
        }
    }
}

use std::{sync::{Arc, atomic::{AtomicUsize, Ordering}}, time::Duration};
use onecable::backend::*;
use onecable_grpc::{GrpcBackend, wire::{self, rpc_server::{Rpc, RpcServer}}};
use tonic::{Request, Response, Status as GrpcStatus};
use tokio_stream::wrappers::TcpListenerStream;

#[derive(Clone, Default)]
struct Mock {
    disconnects: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl Rpc for Mock {
    async fn connect(&self, request: Request<wire::ConnectionRequest>) -> Result<Response<wire::ConnectionResponse>, GrpcStatus> {
        assert_eq!(request.metadata().get("protov").unwrap().to_str().unwrap(), "v1");
        let env = request.into_inner().env.unwrap();
        if env.url == "slow" {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        if env.url == "invalid-status" {
            return Ok(Response::new(wire::ConnectionResponse { status: 99, ..Default::default() }));
        }
        let accepted = env.headers.get("cookie").is_some_and(|v| v == "session=valid");
        Ok(Response::new(wire::ConnectionResponse {
            status: if accepted { 1 } else { 2 },
            identifiers: if accepted { "user-42".into() } else { String::new() },
            transmissions: if accepted { vec![r#"{"type":"welcome"}"#.into()] } else { vec![] },
            env: Some(wire::EnvResponse { cstate: [("tenant".into(), "42".into())].into(), ..Default::default() }),
            ..Default::default()
        }))
    }

    async fn command(&self, request: Request<wire::CommandMessage>) -> Result<Response<wire::CommandResponse>, GrpcStatus> {
        assert_eq!(request.metadata().get("protov").unwrap().to_str().unwrap(), "v1");
        let req = request.into_inner();
        assert_eq!(req.connection_identifiers, "user-42");
        assert_eq!(req.env.unwrap().cstate.get("tenant").map(String::as_str), Some("42"));
        let mut output = wire::CommandResponse { status: 1, ..Default::default() };
        match req.command.as_str() {
            "subscribe" => { output.streams = vec!["orders:42".into(), "private:42".into()]; }
            "message" => { assert_eq!(req.data, r#"{"action":"read"}"#); output.stopped_streams.push("private:42".into()); }
            "unsubscribe" => { output.stop_streams = true; }
            _ => return Err(GrpcStatus::invalid_argument("command")),
        }
        Ok(Response::new(output))
    }

    async fn disconnect(&self, request: Request<wire::DisconnectRequest>) -> Result<Response<wire::DisconnectResponse>, GrpcStatus> {
        assert_eq!(request.metadata().get("protov").unwrap().to_str().unwrap(), "v1");
        assert_eq!(request.into_inner().identifiers, "user-42");
        self.disconnects.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(wire::DisconnectResponse { status: 1, ..Default::default() }))
    }
}

async fn server() -> (GrpcBackend, Mock, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let mock = Mock::default();
    let service = mock.clone();
    let task = tokio::spawn(async move {
        tonic::transport::Server::builder().add_service(RpcServer::new(service))
            .serve_with_incoming(TcpListenerStream::new(listener)).await.unwrap();
    });
    let backend = GrpcBackend::connect_endpoint(uri, 4, Duration::from_millis(500)).await.unwrap();
    (backend, mock, task)
}

fn env(url: &str, accepted: bool) -> Environment {
    let mut headers = State::new();
    if accepted { headers.insert("cookie".into(), "session=valid".into()); }
    Environment { url: url.into(), headers, connection_state: State::new(), subscription_state: State::new() }
}

#[tokio::test]
async fn roundtrip_connect_subscribe_perform_unsubscribe_disconnect() {
    let (backend, mock, task) = server().await;
    let mut session = Session::default();
    let connected = backend.connect(ConnectRequest { environment: env("http://localhost/cable", true) }).await.unwrap();
    assert_eq!(session.authenticate(connected).unwrap(), vec![r#"{"type":"welcome"}"#.to_string()]);
    let identifier = r#"{ "channel":"OrdersChannel", "room":"untrusted" }"#;
    for (kind, data) in [(CommandKind::Subscribe, ""), (CommandKind::Perform, r#"{"action":"read"}"#), (CommandKind::Unsubscribe, "")] {
        let req = session.request(kind, identifier.into(), data.into(), "http://localhost/cable".into(), State::new()).unwrap();
        let outgoing = session.request(kind, identifier.into(), data.into(), "http://localhost/cable".into(), State::new()).unwrap();
        let reply = backend.command(outgoing).await.unwrap();
        session.apply(&req, reply).unwrap();
        assert_eq!(session.identifiers_for_stream("untrusted").count(), 0);
        match kind {
            CommandKind::Subscribe => assert_eq!(session.identifiers_for_stream("private:42").count(), 1),
            CommandKind::Perform => assert_eq!(session.identifiers_for_stream("private:42").count(), 0),
            CommandKind::Unsubscribe => assert_eq!(session.identifiers_for_stream("orders:42").count(), 0),
        }
    }
    backend.disconnect(session.disconnect("".into(), State::new()).unwrap()).await.unwrap();
    assert_eq!(mock.disconnects.load(Ordering::SeqCst), 1);
    task.abort();
}

#[tokio::test]
async fn rejects_unknown_status_and_enforces_deadline() {
    let (backend, _, task) = server().await;
    let rejected = backend.connect(ConnectRequest { environment: env("http://localhost/cable", false) }).await.unwrap();
    assert_eq!(rejected.status, Status::Rejected);
    assert!(matches!(backend.connect(ConnectRequest { environment: env("invalid-status", true) }).await, Err(BackendError::InvalidResponse)));
    assert!(matches!(backend.connect(ConnectRequest { environment: env("slow", true) }).await, Err(BackendError::Timeout)));
    task.abort();
}

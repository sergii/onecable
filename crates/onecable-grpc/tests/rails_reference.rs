use std::{time::Duration, path::PathBuf};
use onecable::backend::*;
use onecable_grpc::GrpcBackend;
use serde_json::Value;

fn environment(token: &str) -> Environment {
    let headers = [("x-reference-token".to_owned(), token.to_owned()), ("origin".to_owned(), "http://localhost".to_owned())].into();
    Environment {
        url: "http://localhost/cable".into(), headers,
        connection_state: State::new(), subscription_state: State::new(),
    }
}

async fn command(backend: &GrpcBackend, session: &Session, kind: CommandKind, identifier: &str, data: &str, token: &str) -> (CommandRequest, CommandResponse) {
    let env = environment(token);
    let request = session.request(kind, identifier.into(), data.into(), env.url, env.headers).unwrap();
    let env = environment(token);
    let outgoing = session.request(kind, identifier.into(), data.into(), env.url, env.headers).unwrap();
    let response = backend.command(outgoing).await.unwrap();
    (request, response)
}

fn frames(response: &CommandResponse) -> Vec<Value> {
    response.transmissions.iter().map(|frame| serde_json::from_str(frame).unwrap()).collect()
}

#[tokio::test]
#[ignore = "Requires the real Rails reference RPC server"]
async fn real_rails_authorization_and_channel_lifecycle() {
    let uri = std::env::var("ONECABLE_RAILS_RPC_URL").expect("RPC URL");
    let events = PathBuf::from(std::env::var("REFERENCE_EVENTS_PATH").expect("callback log"));
    let baseline = std::fs::read_to_string(&events).unwrap_or_default().lines().count();
    let backend = GrpcBackend::connect_endpoint(uri, 4, Duration::from_secs(5)).await.unwrap();

    let rejected = backend.connect(ConnectRequest { environment: environment("invalid") }).await.unwrap();
    assert_eq!(rejected.status, Status::Rejected);
    let mut session = Session::default();
    let connected = backend.connect(ConnectRequest { environment: environment("fixture-alice") }).await.unwrap();
    assert_eq!(connected.status, Status::Success);
    session.authenticate(connected).unwrap();

    let denied = r#"{"channel":"OrdersChannel","owner":"bob"}"#;
    let (request, denied_reply) = command(&backend, &session, CommandKind::Subscribe, denied, "", "fixture-alice").await;
    assert_eq!(denied_reply.status, Status::Rejected);
    assert!(denied_reply.streams.is_empty());
    assert!(matches!(session.apply(&request, denied_reply), Err(SessionError::Rejected)));

    let identifier = r#"{ "channel":"OrdersChannel", "owner":"alice" }"#;
    let (request, reply) = command(&backend, &session, CommandKind::Subscribe, identifier, "", "fixture-alice").await;
    assert_eq!(reply.status, Status::Success);
    assert!(frames(&reply).iter().any(|f| f["type"] == "confirm_subscription" && f["identifier"] == identifier));
    session.apply(&request, reply).unwrap();
    assert_eq!(session.identifiers_for_stream("orders:alice").collect::<Vec<_>>(), vec![identifier]);
    assert_eq!(session.identifiers_for_stream("notifications:alice").count(), 1);
    assert_eq!(session.identifiers_for_stream("orders:bob").count(), 0);

    let (request, reply) = command(&backend, &session, CommandKind::Perform, identifier, r#"{"action":"read","id":"order-1"}"#, "fixture-alice").await;
    assert_eq!(reply.status, Status::Success);
    assert!(frames(&reply).iter().any(|f| f["identifier"] == identifier && f["message"]["owner"] == "alice" && f["message"]["id"] == "order-1"));
    session.apply(&request, reply).unwrap();

    let (request, reply) = command(&backend, &session, CommandKind::Unsubscribe, identifier, "", "fixture-alice").await;
    assert_eq!(reply.status, Status::Success);
    session.apply(&request, reply).unwrap();
    assert_eq!(session.identifiers_for_stream("orders:alice").count(), 0);

    let env = environment("fixture-alice");
    backend.disconnect(session.disconnect(env.url, env.headers).unwrap()).await.unwrap();
    let log = std::fs::read_to_string(events).unwrap();
    let actions: Vec<Value> = log.lines().skip(baseline).map(|line| serde_json::from_str(line).unwrap()).collect();
    for action in ["connect", "subscribe", "read", "unsubscribe", "disconnect"] {
        assert!(actions.iter().any(|entry| entry["action"] == action && entry["user"] == "alice"), "missing callback: {action}");
    }
    assert!(!actions.iter().any(|entry| entry["user"] == "bob"));
}

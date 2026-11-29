use onecable::backend::*;

fn accepted() -> ConnectResponse {
    ConnectResponse { status: Status::Success, identifiers: "user-42".into(), transmissions: vec![], connection_state: State::new() }
}

fn response(status: Status, streams: &[&str]) -> CommandResponse {
    CommandResponse { status, disconnect: false, stop_all_streams: false, streams: streams.iter().map(|s| s.to_string()).collect(),
        stopped_streams: vec![], transmissions: vec![], connection_state: State::new(), subscription_state: State::new() }
}

fn request(session: &Session, kind: CommandKind, id: &str) -> CommandRequest {
    session.request(kind, id.into(), String::new(), "http://localhost/cable".into(), State::new()).unwrap()
}

#[test]
fn rejected_connect_does_not_authorize_commands() {
    let mut session = Session::default();
    let mut result = accepted();
    result.status = Status::Rejected;
    assert!(matches!(session.authenticate(result), Err(SessionError::Rejected)));
    assert!(matches!(session.request(CommandKind::Subscribe, "a".into(), "".into(), "".into(), State::new()), Err(SessionError::NotAuthenticated)));
}

#[test]
fn only_backend_authorized_streams_are_added() {
    let mut session = Session::default();
    session.authenticate(accepted()).unwrap();
    let id = r#"{"channel":"OrdersChannel","room":"attacker-selected"}"#;
    let req = request(&session, CommandKind::Subscribe, id);
    let delta = session.apply(&req, response(Status::Success, &["orders:42", "private:42"])).unwrap();
    assert_eq!(delta.added.len(), 2);
    assert_eq!(session.identifiers_for_stream("attacker-selected").count(), 0);
    assert_eq!(session.identifiers_for_stream("orders:42").collect::<Vec<_>>(), vec![id]);
    assert!(matches!(session.request(CommandKind::Subscribe, id.into(), "".into(), "".into(), State::new()), Err(SessionError::DuplicateSubscription)));
}

#[test]
fn rejection_and_invalid_result_do_not_mutate_memberships() {
    let mut session = Session::default();
    session.authenticate(accepted()).unwrap();
    let req = request(&session, CommandKind::Subscribe, "a");
    assert!(matches!(session.apply(&req, response(Status::Rejected, &["private"])), Err(SessionError::Rejected)));
    assert!(matches!(session.apply(&req, response(Status::Success, &[""])), Err(SessionError::InvalidResponse)));
    assert_eq!(session.identifiers_for_stream("private").count(), 0);
    assert!(matches!(session.request(CommandKind::Perform, "a".into(), "".into(), "".into(), State::new()), Err(SessionError::UnknownSubscription)));
}

#[test]
fn shared_stream_retains_other_identifiers_and_disconnect_clears_state() {
    let mut session = Session::default();
    session.authenticate(accepted()).unwrap();
    for id in ["a", "b"] {
        let req = request(&session, CommandKind::Subscribe, id);
        session.apply(&req, response(Status::Success, &["shared"])).unwrap();
    }
    let req = request(&session, CommandKind::Unsubscribe, "a");
    let delta = session.apply(&req, response(Status::Success, &[])).unwrap();
    assert_eq!(delta.removed, vec!["shared".to_string()]);
    assert_eq!(session.identifiers_for_stream("shared").collect::<Vec<_>>(), vec!["b"]);
    let disconnect = session.disconnect("http://localhost/cable".into(), State::new()).unwrap();
    assert_eq!(disconnect.subscriptions, vec!["b".to_string()]);
    assert_eq!(session.identifiers_for_stream("shared").count(), 0);
    assert!(session.disconnect("".into(), State::new()).is_none());
}

#[test]
fn state_and_stream_deltas_apply_transactionally() {
    let mut session = Session::default();
    session.authenticate(accepted()).unwrap();
    let req = request(&session, CommandKind::Subscribe, "a");
    let mut initial = response(Status::Success, &["old", "keep"]);
    initial.subscription_state.insert("counter".into(), "1".into());
    session.apply(&req, initial).unwrap();
    let req = request(&session, CommandKind::Perform, "a");
    assert_eq!(req.environment.subscription_state.get("counter").map(String::as_str), Some("1"));
    let mut update = response(Status::Success, &["new"]);
    update.stopped_streams.push("old".into());
    update.subscription_state.insert("counter".into(), "2".into());
    let delta = session.apply(&req, update).unwrap();
    assert_eq!(delta.added, vec!["new".to_string()]);
    assert_eq!(delta.removed, vec!["old".to_string()]);
    assert_eq!(session.identifiers_for_stream("keep").count(), 1);
    let req = request(&session, CommandKind::Perform, "a");
    assert_eq!(req.environment.subscription_state.get("counter").map(String::as_str), Some("2"));
    let mut invalid = response(Status::Success, &["bad"]);
    invalid.subscription_state.insert("oversize".into(), "x".repeat(65536));
    assert!(matches!(session.apply(&req, invalid), Err(SessionError::LimitExceeded)));
    assert_eq!(session.identifiers_for_stream("bad").count(), 0);
}

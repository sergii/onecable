//! Transport-independent application backend contract.
//! No network adapter is connected to the demo server yet.
use std::{collections::{BTreeMap, BTreeSet}, future::Future, pin::Pin};

pub type State = BTreeMap<String, String>;
pub type BackendFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, BackendError>> + Send + 'a>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackendError {
    Unavailable,
    Timeout,
    InvalidResponse,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Success,
    Rejected,
    Error,
}

// Do not derive Debug: headers, identifiers and state may contain credentials.
#[derive(Clone)]
pub struct Environment {
    pub url: String,
    pub headers: State,
    pub connection_state: State,
    pub subscription_state: State,
}

pub struct ConnectRequest {
    pub environment: Environment,
}

pub struct ConnectResponse {
    pub status: Status,
    pub identifiers: String,
    pub transmissions: Vec<String>,
    pub connection_state: State,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandKind {
    Subscribe,
    Unsubscribe,
    Perform,
}

#[derive(Clone)]
pub struct CommandRequest {
    pub kind: CommandKind,
    pub identifier: String,
    pub connection_identifiers: String,
    pub data: String,
    pub environment: Environment,
}

pub struct CommandResponse {
    pub status: Status,
    pub disconnect: bool,
    pub stop_all_streams: bool,
    pub streams: Vec<String>,
    pub stopped_streams: Vec<String>,
    pub transmissions: Vec<String>,
    pub connection_state: State,
    pub subscription_state: State,
}

pub struct DisconnectRequest {
    pub identifiers: String,
    pub subscriptions: Vec<String>,
    pub environment: Environment,
    pub subscription_states: BTreeMap<String, State>,
}

pub trait Backend: Send + Sync {
    fn connect(&self, request: ConnectRequest) -> BackendFuture<'_, ConnectResponse>;
    fn command(&self, request: CommandRequest) -> BackendFuture<'_, CommandResponse>;
    fn disconnect(&self, request: DisconnectRequest) -> BackendFuture<'_, ()>;
}

const MAX_SUBSCRIPTIONS: usize = 64;
const MAX_STREAMS_PER_SUBSCRIPTION: usize = 64;
const MAX_STRING_BYTES: usize = 16 * 1024;
const MAX_STATE_BYTES: usize = 64 * 1024;
const MAX_TRANSMISSIONS: usize = 64;
// Logical retained bytes, not allocator RSS or transient RPC allocations.

#[derive(Default)]
struct Subscription {
    streams: BTreeSet<String>,
    state: State,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionError {
    NotAuthenticated,
    AlreadyAuthenticated,
    Rejected,
    BackendFailure,
    DisconnectRequested,
    DuplicateSubscription,
    UnknownSubscription,
    LimitExceeded,
    InvalidResponse,
}

pub struct MembershipDelta {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub transmissions: Vec<String>,
}

// Connection-local state. Callers must serialize operations for each session.
#[derive(Default)]
pub struct Session {
    limits: crate::config::ResourceLimits,
    identifiers: Option<String>,
    state: State,
    subscriptions: BTreeMap<String, Subscription>,
}

fn state_bytes(state: &State) -> usize {
    state.iter().map(|(k, v)| k.len() + v.len()).sum()
}

fn bounded_state(state: &State) -> bool {
    state.len() <= 256 && state.iter().try_fold(0usize, |n, (k, v)| {
        n.checked_add(k.len())?.checked_add(v.len())
    }).is_some_and(|n| n <= MAX_STATE_BYTES)
}

fn valid_transmissions(frames: &[String]) -> bool {
    frames.len() <= MAX_TRANSMISSIONS && frames.iter().all(|frame| {
        frame.len() <= MAX_STRING_BYTES && serde_json::from_str::<serde_json::Value>(frame).is_ok_and(|v| v.is_object())
    })
}

impl Session {
    pub(crate) fn with_resources(limits: crate::config::ResourceLimits) -> Self {
        Self { limits, ..Self::default() }
    }

    pub fn authenticate(&mut self, response: ConnectResponse) -> Result<Vec<String>, SessionError> {
        if self.identifiers.is_some() {
            return Err(SessionError::AlreadyAuthenticated);
        }
        match response.status {
            Status::Success => {},
            Status::Rejected => return Err(SessionError::Rejected),
            Status::Error => return Err(SessionError::BackendFailure),
        }
        if response.identifiers.len() > MAX_STRING_BYTES || !bounded_state(&response.connection_state)
            || !valid_transmissions(&response.transmissions) {
            return Err(SessionError::InvalidResponse);
        }
        if response.identifiers.len() + state_bytes(&response.connection_state) > self.limits.session_max_bytes {
            return Err(SessionError::LimitExceeded);
        }
        self.identifiers = Some(response.identifiers);
        self.state = response.connection_state;
        Ok(response.transmissions)
    }

    pub fn request(&self, kind: CommandKind, identifier: String, data: String, url: String, headers: State)
        -> Result<CommandRequest, SessionError>
    {
        let identifiers = self.identifiers.as_ref().ok_or(SessionError::NotAuthenticated)?;
        if identifier.is_empty() || identifier.len() > MAX_STRING_BYTES || data.len() > MAX_STRING_BYTES {
            return Err(SessionError::LimitExceeded);
        }
        let subscription = self.subscriptions.get(&identifier);
        match kind {
            CommandKind::Subscribe if subscription.is_some() => return Err(SessionError::DuplicateSubscription),
            CommandKind::Subscribe if self.subscriptions.len() >= MAX_SUBSCRIPTIONS => return Err(SessionError::LimitExceeded),
            CommandKind::Subscribe => {},
            _ if subscription.is_none() => return Err(SessionError::UnknownSubscription),
            _ => {},
        }
        Ok(CommandRequest {
            kind, identifier, connection_identifiers: identifiers.clone(), data,
            environment: Environment {
                url, headers, connection_state: self.state.clone(),
                subscription_state: subscription.map(|s| s.state.clone()).unwrap_or_default(),
            },
        })
    }

    // Apply only a successful, validated response to an existing request.
    // The adapter must close on backend errors/invalid responses and handle rejection
    // transmissions separately. This model is not a complete wire adapter.
    pub fn apply(&mut self, request: &CommandRequest, response: CommandResponse) -> Result<MembershipDelta, SessionError> {
        if self.identifiers.as_ref() != Some(&request.connection_identifiers) {
            return Err(SessionError::NotAuthenticated);
        }
        if response.disconnect { return Err(SessionError::DisconnectRequested); }
        match response.status {
            Status::Success => {},
            Status::Rejected => return Err(SessionError::Rejected),
            Status::Error => return Err(SessionError::BackendFailure),
        }
        let previous = self.subscriptions.get(&request.identifier);
        match request.kind {
            CommandKind::Subscribe if previous.is_some() => return Err(SessionError::DuplicateSubscription),
            CommandKind::Subscribe if self.subscriptions.len() >= MAX_SUBSCRIPTIONS => return Err(SessionError::LimitExceeded),
            CommandKind::Subscribe => {},
            _ if previous.is_none() => return Err(SessionError::UnknownSubscription),
            _ => {},
        }
        if request.identifier.is_empty() || request.identifier.len() > MAX_STRING_BYTES
            || response.streams.len() > MAX_STREAMS_PER_SUBSCRIPTION
            || response.stopped_streams.len() > MAX_STREAMS_PER_SUBSCRIPTION
            || response.streams.iter().chain(&response.stopped_streams).any(|s| s.is_empty() || s.len() > MAX_STRING_BYTES)
            || !valid_transmissions(&response.transmissions) {
            return Err(SessionError::InvalidResponse);
        }
        let old = previous.map(|s| s.streams.clone()).unwrap_or_default();
        let mut next = old.clone();
        let mut state = previous.map(|s| s.state.clone()).unwrap_or_default();
        let mut connection_state = self.state.clone();
        connection_state.extend(response.connection_state);
        state.extend(response.subscription_state);
        if response.stop_all_streams || request.kind == CommandKind::Unsubscribe { next.clear(); }
        for stream in response.stopped_streams { next.remove(&stream); }
        if request.kind != CommandKind::Unsubscribe { next.extend(response.streams); }
        if next.len() > MAX_STREAMS_PER_SUBSCRIPTION || !bounded_state(&state) || !bounded_state(&connection_state) {
            return Err(SessionError::LimitExceeded);
        }
        // Validate the prospective aggregate before committing any state or routing delta.
        let mut bytes = request.connection_identifiers.len() + state_bytes(&connection_state);
        let mut streams = 0;
        for (id, subscription) in &self.subscriptions {
            if id == &request.identifier { continue; }
            bytes += id.len() + state_bytes(&subscription.state)
                + subscription.streams.iter().map(String::len).sum::<usize>();
            streams += subscription.streams.len();
        }
        if request.kind != CommandKind::Unsubscribe {
            bytes += request.identifier.len() + state_bytes(&state)
                + next.iter().map(String::len).sum::<usize>();
            streams += next.len();
        }
        if bytes > self.limits.session_max_bytes || streams > self.limits.session_max_streams {
            return Err(SessionError::LimitExceeded);
        }
        let delta = MembershipDelta {
            added: next.difference(&old).cloned().collect(),
            removed: old.difference(&next).cloned().collect(),
            transmissions: response.transmissions,
        };
        self.state = connection_state;
        if request.kind == CommandKind::Unsubscribe {
            self.subscriptions.remove(&request.identifier);
        } else {
            self.subscriptions.insert(request.identifier.clone(), Subscription { streams: next, state });
        }
        Ok(delta)
    }

    pub fn identifiers_for_stream<'a>(&'a self, stream: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.subscriptions.iter().filter(move |(_, s)| s.streams.contains(stream)).map(|(id, _)| id.as_str())
    }

    pub fn disconnect(&mut self, url: String, headers: State) -> Option<DisconnectRequest> {
        let identifiers = self.identifiers.take()?;
        let subscriptions = std::mem::take(&mut self.subscriptions);
        let ids = subscriptions.keys().cloned().collect();
        let subscription_states = subscriptions.into_iter().map(|(id, s)| (id, s.state)).collect();
        Some(DisconnectRequest {
            identifiers, subscriptions: ids,
            environment: Environment { url, headers, connection_state: std::mem::take(&mut self.state), subscription_state: State::new() },
            subscription_states,
        })
    }
}

#[cfg(test)]
mod aggregate_budget_tests {
    use super::*;

    fn session() -> Session {
        let mut session = Session::default();
        session.authenticate(ConnectResponse {
            status: Status::Success, identifiers: "alice".into(),
            transmissions: vec![], connection_state: State::new(),
        }).unwrap();
        session
    }

    fn subscribe(session: &mut Session, id: &str, streams: Vec<String>) -> Result<MembershipDelta, SessionError> {
        let request = session.request(CommandKind::Subscribe, id.into(), String::new(), String::new(), State::new()).unwrap();
        session.apply(&request, CommandResponse {
            status: Status::Success, disconnect: false, stop_all_streams: false,
            streams, stopped_streams: vec![], transmissions: vec![],
            connection_state: State::new(), subscription_state: State::new(),
        })
    }

    #[test]
    fn aggregate_stream_limit_rejects_without_mutation() {
        let mut session = session();
        for i in 0..4 {
            subscribe(&mut session, &format!("sub{i}"), (0..64).map(|j| format!("stream{i}-{j}")).collect()).unwrap();
        }
        assert!(matches!(subscribe(&mut session, "extra", vec!["extra-stream".into()]), Err(SessionError::LimitExceeded)));
        assert_eq!(session.subscriptions.len(), 4);
        assert_eq!(session.identifiers_for_stream("extra-stream").count(), 0);
        assert_eq!(session.identifiers_for_stream("stream0-0").count(), 1);
    }

    #[test]
    fn aggregate_byte_limit_rejects_without_mutation() {
        let mut session = session();
        let streams = (0..63).map(|i| format!("{i:02}{}", "x".repeat(MAX_STRING_BYTES - 2))).collect();
        subscribe(&mut session, "first", streams).unwrap();
        assert!(matches!(subscribe(&mut session, "extra", vec!["y".repeat(MAX_STRING_BYTES)]), Err(SessionError::LimitExceeded)));
        assert_eq!(session.subscriptions.len(), 1);
        assert_eq!(session.subscriptions["first"].streams.len(), 63);
    }
    #[test]
    fn custom_session_byte_limit_applies_at_authentication() {
        let mut session = Session::with_resources(crate::config::ResourceLimits {
            session_max_bytes: 5, ..Default::default()
        });
        for (identifiers, accepted) in [("abcdef", false), ("alice", true)] {
            let result = session.authenticate(ConnectResponse {
                status: Status::Success, identifiers: identifiers.into(),
                transmissions: vec![], connection_state: State::new(),
            });
            if accepted {
                assert!(result.is_ok());
            } else {
                assert!(matches!(result, Err(SessionError::LimitExceeded)));
                assert!(session.identifiers.is_none());
            }
        }
        assert!(matches!(subscribe(&mut session, "s", vec!["x".into()]), Err(SessionError::LimitExceeded)));
        assert!(session.subscriptions.is_empty());
    }

    #[test]
    fn custom_session_stream_limit_preserves_existing_memberships() {
        let mut session = session();
        session.limits.session_max_streams = 2;
        subscribe(&mut session, "first", vec!["a".into(), "b".into()]).unwrap();
        assert!(matches!(subscribe(&mut session, "extra", vec!["c".into()]), Err(SessionError::LimitExceeded)));
        assert_eq!(session.identifiers_for_stream("a").count(), 1);
        assert_eq!(session.identifiers_for_stream("c").count(), 0);
        assert_eq!(session.subscriptions.len(), 1);
    }
}

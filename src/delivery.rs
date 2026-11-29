//! Delivery encoding strategies used for controlled A/B testing.
use std::{collections::HashMap, sync::{Arc, Mutex}};
use axum::extract::ws::Utf8Bytes;
use serde_json::Value;

use crate::protocol;

// Limit cache cardinality: clients can supply distinct opaque identifiers.
const MAX_CACHED_IDENTIFIERS: usize = 16;

#[derive(Clone, Copy, Debug, Default)]
pub enum DeliveryMode {
    Individual,
    #[default]
    Shared,
}

#[derive(Clone, Debug)]
pub(crate) enum Payload {
    Individual(Value),
    Shared(Arc<SharedPayload>),
}

#[derive(Debug)]
pub(crate) struct SharedPayload {
    value: Value,
    frames: Mutex<HashMap<String, Utf8Bytes>>,
}

impl Payload {
    pub(crate) fn new(value: Value, mode: DeliveryMode) -> Self {
        match mode {
            DeliveryMode::Individual => Self::Individual(value),
            DeliveryMode::Shared => Self::Shared(Arc::new(SharedPayload {
                value,
                frames: Mutex::new(HashMap::new()),
            })),
        }
    }

    pub(crate) fn logical_bytes(&self) -> usize {
        let value = match self { Self::Individual(value) => value, Self::Shared(shared) => &shared.value };
        // Count serialized bytes without allocating a temporary JSON string.
        struct ByteCounter(usize);
        impl std::io::Write for ByteCounter {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0 = self.0.saturating_add(bytes.len());
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
        }
        let mut counter = ByteCounter(0);
        serde_json::to_writer(&mut counter, value).expect("JSON value serialization");
        counter.0
    }

    pub(crate) fn encode(&self, identifier: &str) -> Utf8Bytes {
        match self {
            Self::Individual(value) => protocol::delivery(identifier, value).to_string().into(),
            Self::Shared(shared) => {
                let mut frames = shared.frames.lock().expect("frame cache lock poisoned");
                if let Some(frame) = frames.get(identifier) {
                    return frame.clone();
                }
                if frames.len() >= MAX_CACHED_IDENTIFIERS {
                    // Avoid unbounded memory growth when identifiers are unique.
                    drop(frames);
                    return protocol::delivery(identifier, &shared.value).to_string().into();
                }
                let frame: Utf8Bytes = protocol::delivery(identifier, &shared.value).to_string().into();
                frames.insert(identifier.to_owned(), frame.clone());
                frame
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn logical_bytes_matches_serialized_json() {
        for value in [json!(null), json!("hello \"world\" ☃"), json!({"nested":[1,true,null,"\n"]})] {
            let expected = value.to_string().len();
            for mode in [DeliveryMode::Individual, DeliveryMode::Shared] {
                assert_eq!(Payload::new(value.clone(), mode).logical_bytes(), expected);
            }
        }
    }

    #[test]
    fn shares_cache_across_clones_and_preserves_opaque_identifiers() {
        let value = json!({"text":"hello \"world\" ☃", "nested":[1,null,true]});
        let individual = Payload::new(value.clone(), DeliveryMode::Individual);
        let shared = Payload::new(value, DeliveryMode::Shared);
        let cloned = shared.clone();
        for id in [r#"{"channel":"DemoChannel","room":"a"}"#, r#"{ "room":"a", "channel":"DemoChannel" }"#] {
            assert_eq!(shared.encode(id).as_str(), individual.encode(id).as_str());
            assert_eq!(cloned.encode(id).as_str(), individual.encode(id).as_str());
        }
        if let Payload::Shared(inner) = shared {
            assert_eq!(inner.frames.lock().unwrap().len(), 2);
        } else { panic!("expected shared payload"); }
    }

    #[test]
    fn caps_cache_and_preserves_uncached_deliveries() {
        let value = json!({"text":"x"});
        let shared = Payload::new(value.clone(), DeliveryMode::Shared);
        for n in 0..100 {
            let id = format!("identifier-{n}");
            assert_eq!(shared.encode(&id).as_str(), protocol::delivery(&id, &value).to_string());
        }
        if let Payload::Shared(inner) = shared {
            assert_eq!(inner.frames.lock().unwrap().len(), MAX_CACHED_IDENTIFIERS);
        } else { panic!("expected shared payload"); }
    }
}

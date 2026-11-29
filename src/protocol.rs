use serde::Deserialize;
use serde_json::{json, Value};

pub const SUBPROTOCOL: &str = "actioncable-v1-json";

#[derive(Debug, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum Command {
    Subscribe { identifier: String },
    Unsubscribe { identifier: String },
    Message { identifier: String, data: String },
}

#[derive(Debug, Deserialize)]
struct DemoIdentifier {
    channel: String,
    room: String,
}

pub fn demo_room(identifier: &str) -> Option<String> {
    let parsed: DemoIdentifier = serde_json::from_str(identifier).ok()?;
    if parsed.channel != "DemoChannel"
        || !valid_room(&parsed.room)
    {
        return None;
    }
    Some(parsed.room)
}

pub fn welcome() -> Value {
    json!({"type": "welcome"})
}

pub fn ping(epoch_seconds: u64) -> Value {
    json!({"type": "ping", "message": epoch_seconds})
}

pub fn confirm(identifier: &str) -> Value {
    json!({"type": "confirm_subscription", "identifier": identifier})
}

pub fn reject(identifier: &str) -> Value {
    json!({"type": "reject_subscription", "identifier": identifier})
}

pub fn delivery(identifier: &str, payload: &Value) -> Value {
    json!({"identifier": identifier, "message": payload})
}

pub fn disconnect(reason: &str) -> Value {
    json!({"type": "disconnect", "reason": reason, "reconnect": true})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_opaque_identifier() {
        let id = r#"{ "channel":"DemoChannel", "room":"a" }"#;
        assert_eq!(demo_room(id).as_deref(), Some("a"));
        assert_eq!(confirm(id)["identifier"], id);
        assert_eq!(delivery(id, &json!({"ok": true}))["identifier"], id);
    }

    #[test]
    fn rejects_non_demo_channels_and_invalid_rooms() {
        for id in [
            "{}",
            r#"{"channel":"OrdersChannel","room":"a"}"#,
            r#"{"channel":"DemoChannel","room":""}"#,
            r#"{"channel":"DemoChannel","room":"a/b"}"#,
        ] {
            assert!(demo_room(id).is_none());
        }
    }

    #[test]
    fn action_cable_message_data_is_a_json_string() {
        let raw = json!({"command":"message","identifier":"id","data":"{\"action\":\"speak\"}"});
        assert!(matches!(
            serde_json::from_value::<Command>(raw),
            Ok(Command::Message { .. })
        ));
    }
}

pub fn valid_room(room: &str) -> bool {
    !room.is_empty() && room.len() <= 128
        && room.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

pub fn pubsub_room(identifier: &str) -> Option<String> {
    let value: Value = serde_json::from_str(identifier).ok()?;
    if value.get("channel")?.as_str()? != "$pubsub" {
        return None;
    }
    let room = value.get("stream_name")?.as_str()?;
    valid_room(room).then(|| room.to_owned())
}

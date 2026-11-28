//! Local AnyCable-compatible Redis Pub/Sub ingress. No history or replay.
use std::{net::IpAddr, time::Duration};
use futures_util::StreamExt;
use onecable::authenticated::Publisher;
use serde::Deserialize;
use serde_json::Value;

const MAX_ENVELOPE: usize = 1024 * 1024;
const MAX_FRAME: usize = 16 * 1024;
const MAX_BATCH: usize = 64;

#[derive(Deserialize)]
struct Publication {
    stream: String,
    data: String,
    #[serde(default)]
    meta: Option<Value>,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Envelope {
    One(Publication),
    Batch(Vec<Publication>),
}

fn decode(bytes: &[u8]) -> Result<Vec<(String, Value)>, &'static str> {
    if bytes.len() > MAX_ENVELOPE { return Err("oversize envelope"); }
    let entries = match serde_json::from_slice::<Envelope>(bytes).map_err(|_| "invalid envelope")? {
        Envelope::One(entry) => vec![entry],
        Envelope::Batch(entries) => entries,
    };
    if entries.is_empty() || entries.len() > MAX_BATCH { return Err("invalid batch size"); }
    entries.into_iter().map(|entry| {
        if entry.stream.is_empty() || entry.stream.len() > MAX_FRAME || entry.data.len() > MAX_FRAME {
            return Err("publication exceeds limits");
        }
        // Do not ignore routing/exclusion instructions which could leak data.
        if entry.meta.as_ref().is_some_and(|meta| !meta.as_object().is_some_and(|m| m.is_empty())) {
            return Err("unsupported publication metadata");
        }
        let value = serde_json::from_str::<Value>(&entry.data).unwrap_or_else(|_| Value::String(entry.data));
        if value.to_string().len() > MAX_FRAME { return Err("encoded payload exceeds limits"); }
        Ok((entry.stream, value))
    }).collect()
}

pub struct RedisIngress {
    subscriber: redis::aio::PubSub,
    channel: String,
}

impl RedisIngress {
    pub async fn connect(uri: &str, channel: String) -> Result<Self, &'static str> {
        if channel.is_empty() || channel.len() > 256 { return Err("invalid broadcast channel"); }
        let client = redis::Client::open(uri).map_err(|_| "invalid Redis URL")?;
        // The experimental executable is local-only, including its unencrypted broker.
        match &client.get_connection_info().addr {
            redis::ConnectionAddr::Tcp(host, _) if host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) => {},
            _ => return Err("Redis must use a literal loopback TCP address"),
        }
        let subscriber = tokio::time::timeout(Duration::from_secs(5), async {
            let mut subscriber = client.get_async_pubsub().await?;
            subscriber.subscribe(&channel).await?;
            Ok::<_, redis::RedisError>(subscriber)
        }).await.map_err(|_| "Redis subscribe timeout")?.map_err(|_| "Redis subscribe failed")?;
        Ok(Self { subscriber, channel })
    }

    pub async fn run(mut self, publisher: Publisher) -> Result<(), &'static str> {
        let mut messages = self.subscriber.on_message();
        while let Some(message) = messages.next().await {
            if message.get_channel_name() != self.channel { continue; }
            match decode(message.get_payload_bytes()) {
                Ok(publications) => {
                    for (stream, value) in publications {
                        if publisher.publish(stream, value).is_err() {
                            eprintln!("Redis publication rejected by router");
                        }
                    }
                }
                Err(reason) => eprintln!("Redis publication rejected: {reason}"),
            }
        }
        // Fail stop on loss of the broker rather than silently report a healthy server.
        Err("Redis subscription ended; restart required")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn single_batch_and_scalar_payloads() {
        let value = decode(br#"{"stream":"orders:alice","data":"{\"id\":1}"}"#).unwrap();
        assert_eq!(value, vec![("orders:alice".into(), json!({"id":1}))]);
        let batch = decode(br#"[{"stream":"a","data":"1"},{"stream":"b","data":"plain text","meta":{}}]"#).unwrap();
        assert_eq!(batch, vec![("a".into(), json!(1)), ("b".into(), json!("plain text"))]);
    }

    #[test]
    fn invalid_or_unsupported_batch_is_rejected_before_routing() {
        assert!(decode(br#"{"stream":"a","data":{} }"#).is_err());
        assert!(decode(br#"[{"stream":"a","data":"1"},{"stream":"","data":"2"}]"#).is_err());
        assert!(decode(br#"{"stream":"a","data":"1","meta":{"exclude_socket":"x"}}"#).is_err());
        assert!(decode(&vec![b' '; MAX_ENVELOPE + 1]).is_err());
    }
}

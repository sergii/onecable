use std::{
    collections::HashMap,
    sync::{atomic::{AtomicU64, Ordering}, Arc, Mutex},
};

use crate::delivery::Payload;
use tokio::sync::{broadcast, mpsc, Notify};

const QUEUE_CAPACITY: usize = 256;

#[derive(Clone, Debug)]
pub(crate) struct Event {
    pub room: String,
    pub payload: Payload,
}

#[derive(Clone, Copy, Debug, Default)]
pub enum RoutingMode {
    Global,
    #[default]
    Indexed,
}

#[derive(Clone)]
pub(crate) enum Bus {
    Global(broadcast::Sender<Event>),
    Indexed(Arc<Index>),
}

#[derive(Default)]
pub(crate) struct Index {
    next_id: AtomicU64,
    rooms: Mutex<HashMap<String, HashMap<u64, Subscriber>>>,
}

#[derive(Clone)]
struct Subscriber {
    sender: mpsc::Sender<Event>,
    lagged: Arc<Notify>,
}

pub(crate) enum Receiver {
    Global(broadcast::Receiver<Event>),
    Indexed(IndexedReceiver),
}

pub(crate) struct IndexedReceiver {
    index: Arc<Index>,
    id: u64,
    rooms: HashMap<String, usize>,
    subscriber: Subscriber,
    receiver: mpsc::Receiver<Event>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReceiveError {
    Lagged,
    Closed,
}

impl Bus {
    pub fn new(mode: RoutingMode) -> Self {
        match mode {
            RoutingMode::Global => Self::Global(broadcast::channel(QUEUE_CAPACITY).0),
            RoutingMode::Indexed => Self::Indexed(Arc::new(Index::default())),
        }
    }

    pub fn connect(&self) -> Receiver {
        match self {
            Self::Global(sender) => Receiver::Global(sender.subscribe()),
            Self::Indexed(index) => {
                let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
                Receiver::Indexed(IndexedReceiver {
                    index: index.clone(),
                    id: index.next_id.fetch_add(1, Ordering::Relaxed),
                    rooms: HashMap::new(),
                    subscriber: Subscriber { sender, lagged: Arc::new(Notify::new()) },
                    receiver,
                })
            }
        }
    }

    // Returns the number of connection queues targeted, for deterministic routing tests.
    pub fn publish(&self, event: Event) -> usize {
        match self {
            Self::Global(sender) => sender.send(event).unwrap_or(0),
            Self::Indexed(index) => {
                let rooms = index.rooms.lock().expect("routing lock poisoned");
                let Some(members) = rooms.get(&event.room) else { return 0; };
                for subscriber in members.values() {
                    match subscriber.sender.try_send(event.clone()) {
                        Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => subscriber.lagged.notify_one(),
                    }
                }
                members.len()
            }
        }
    }
}

impl Receiver {
    pub fn subscribe(&mut self, room: &str) {
        if let Self::Indexed(inner) = self {
            let count = inner.rooms.entry(room.to_owned()).or_default();
            *count += 1;
            if *count == 1 {
                inner.index.rooms.lock().expect("routing lock poisoned")
                    .entry(room.to_owned()).or_default()
                    .insert(inner.id, inner.subscriber.clone());
            }
        }
    }

    pub fn unsubscribe(&mut self, room: &str) {
        if let Self::Indexed(inner) = self {
            if let Some(count) = inner.rooms.get_mut(room) {
                *count -= 1;
                if *count == 0 {
                    inner.rooms.remove(room);
                    inner.remove_membership(room);
                }
            }
        }
    }

    pub async fn recv(&mut self) -> Result<Event, ReceiveError> {
        match self {
            Self::Global(receiver) => receiver.recv().await.map_err(|err| match err {
                broadcast::error::RecvError::Lagged(_) => ReceiveError::Lagged,
                broadcast::error::RecvError::Closed => ReceiveError::Closed,
            }),
            Self::Indexed(inner) => tokio::select! {
                biased;
                _ = inner.subscriber.lagged.notified() => Err(ReceiveError::Lagged),
                event = inner.receiver.recv() => event.ok_or(ReceiveError::Closed),
            },
        }
    }
}

impl IndexedReceiver {
    fn remove_membership(&self, room: &str) {
        let mut rooms = self.index.rooms.lock().expect("routing lock poisoned");
        if let Some(members) = rooms.get_mut(room) {
            members.remove(&self.id);
            if members.is_empty() {
                rooms.remove(room);
            }
        }
    }
}

impl Drop for IndexedReceiver {
    fn drop(&mut self) {
        for room in self.rooms.keys() {
            self.remove_membership(room);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::time::{timeout, Duration};

    fn event(room: &str) -> Event {
        Event { room: room.to_owned(), payload: Payload::new(json!({"text":"hello"}), crate::delivery::DeliveryMode::Individual) }
    }

    #[tokio::test]
    async fn targets_only_subscribed_connections() {
        let bus = Bus::new(RoutingMode::Indexed);
        let mut a = bus.connect();
        let mut b = bus.connect();
        let mut c = bus.connect();
        a.subscribe("a");
        b.subscribe("a");
        c.subscribe("b");
        assert_eq!(bus.publish(event("a")), 2);
        assert_eq!(a.recv().await.unwrap().room, "a");
        assert_eq!(b.recv().await.unwrap().room, "a");
        assert!(timeout(Duration::from_millis(20), c.recv()).await.is_err());
        assert_eq!(bus.publish(event("missing")), 0);
    }

    #[tokio::test]
    async fn tracks_multiple_identifiers_and_removes_empty_rooms() {
        let bus = Bus::new(RoutingMode::Indexed);
        let mut a = bus.connect();
        a.subscribe("a");
        a.subscribe("a");
        assert_eq!(bus.publish(event("a")), 1);
        a.recv().await.unwrap();
        a.unsubscribe("a");
        assert_eq!(bus.publish(event("a")), 1);
        a.recv().await.unwrap();
        a.unsubscribe("a");
        assert_eq!(bus.publish(event("a")), 0);
        a.subscribe("b");
        drop(a);
        assert_eq!(bus.publish(event("b")), 0);
        if let Bus::Indexed(index) = bus {
            assert!(index.rooms.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn disconnect_signal_on_queue_overflow_does_not_affect_other_rooms() {
        let bus = Bus::new(RoutingMode::Indexed);
        let mut slow = bus.connect();
        let mut other = bus.connect();
        slow.subscribe("a");
        other.subscribe("b");
        for _ in 0..=QUEUE_CAPACITY {
            bus.publish(event("a"));
        }
        assert!(matches!(slow.recv().await, Err(ReceiveError::Lagged)));
        bus.publish(event("b"));
        assert_eq!(other.recv().await.unwrap().room, "b");
    }
}

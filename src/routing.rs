use std::{
    collections::HashMap,
    sync::{atomic::{AtomicU64, Ordering}, Arc, Mutex},
};

use crate::delivery::Payload;
use tokio::sync::{broadcast, mpsc, Notify};

const QUEUE_CAPACITY: usize = 256;
const QUEUE_BYTE_CAPACITY: usize = 1024 * 1024;
const GLOBAL_QUEUE_BYTE_CAPACITY: usize = 256 * 1024 * 1024;

fn global_budget() -> Arc<tokio::sync::Semaphore> {
    Arc::new(tokio::sync::Semaphore::new(GLOBAL_QUEUE_BYTE_CAPACITY))
}

struct Reservations {
    _local: tokio::sync::OwnedSemaphorePermit,
    _global: tokio::sync::OwnedSemaphorePermit,
}

struct Queued<T> {
    event: T,
    _reservation: Reservations,
}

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
    IndexedCompact,
    IndexedLazy,
    IndexedSmallRegistry,
    IndexedLowMemory,
}

#[derive(Clone)]
pub(crate) enum Bus {
    Global(broadcast::Sender<Event>),
    Indexed(Arc<Index>),
}

pub(crate) struct Index {
    compact: bool,
    lazy: bool,
    small_registry: bool,
    next_id: AtomicU64,
    metrics: QueueMetrics,
    global_bytes: Arc<tokio::sync::Semaphore>,
    queue_capacity: usize,
    queue_bytes: usize,
    rooms: Mutex<HashMap<String, HashMap<u64, Subscriber>>>,
}

impl Default for Index {
    fn default() -> Self {
        Self { compact: false, lazy: false, small_registry: false,
            next_id: AtomicU64::new(0), metrics: QueueMetrics::default(),
            global_bytes: global_budget(), queue_capacity: QUEUE_CAPACITY, queue_bytes: QUEUE_BYTE_CAPACITY, rooms: Mutex::new(HashMap::new()) }
    }
}

#[derive(Default)]
struct QueueMetrics {
    enqueued: AtomicU64,
    full: AtomicU64,
    byte_full: AtomicU64,
    global_byte_full: AtomicU64,
    closed: AtomicU64,
    high_watermark: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueueMetricsSnapshot {
    pub enqueued: u64,
    pub full: u64,
    pub byte_full: u64,
    pub global_byte_full: u64,
    pub closed: u64,
    pub high_watermark: u64,
    pub capacity: usize,
}

#[derive(Clone)]
struct Subscriber {
    sender: QueueSender,
    lagged: Arc<Notify>,
    global_overloaded: Arc<Notify>,
    bytes: Arc<tokio::sync::Semaphore>,
}

pub(crate) enum Receiver {
    Global(broadcast::Receiver<Event>),
    Indexed(IndexedReceiver),
}

pub(crate) struct IndexedReceiver {
    index: Arc<Index>,
    id: u64,
    rooms: RoomCounts,
    queue: Option<(Subscriber, QueueReceiver)>,
}

// Keep the global room index hashed; only bounded per-connection membership is compact.
enum RoomCounts {
    Hashed(HashMap<String, usize>),
    Small(Vec<(String, usize)>),
}

impl RoomCounts {
    fn new(small: bool) -> Self {
        if small { Self::Small(Vec::new()) } else { Self::Hashed(HashMap::new()) }
    }

    // True only on the first membership in a room.
    fn add(&mut self, room: &str) -> bool {
        match self {
            Self::Hashed(rooms) => {
                let count = rooms.entry(room.to_owned()).or_default();
                *count += 1;
                *count == 1
            }
            Self::Small(rooms) => {
                if let Some((_, count)) = rooms.iter_mut().find(|(key, _)| key == room) {
                    *count += 1;
                    return false;
                }
                if rooms.capacity() == 0 { rooms.reserve_exact(1); }
                rooms.push((room.to_owned(), 1));
                true
            }
        }
    }

    // True only when the final membership is removed.
    fn remove(&mut self, room: &str) -> bool {
        match self {
            Self::Hashed(rooms) => {
                if let Some(count) = rooms.get_mut(room) {
                    *count -= 1;
                    if *count == 0 { rooms.remove(room); return true; }
                }
                false
            }
            Self::Small(rooms) => {
                if let Some(i) = rooms.iter().position(|(key, _)| key == room) {
                    rooms[i].1 -= 1;
                    if rooms[i].1 == 0 {
                        rooms.swap_remove(i);
                        if rooms.is_empty() { *rooms = Vec::new(); }
                        return true;
                    }
                }
                false
            }
        }
    }

    fn keys(&self) -> RoomKeys<'_> {
        match self {
            Self::Hashed(rooms) => RoomKeys::Hashed(rooms.keys()),
            Self::Small(rooms) => RoomKeys::Small(rooms.iter()),
        }
    }
}

enum RoomKeys<'a> {
    Hashed(std::collections::hash_map::Keys<'a, String, usize>),
    Small(std::slice::Iter<'a, (String, usize)>),
}

impl<'a> Iterator for RoomKeys<'a> {
    type Item = &'a str;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Hashed(keys) => keys.next().map(String::as_str),
            Self::Small(rooms) => rooms.next().map(|(room, _)| room.as_str()),
        }
    }
}

#[derive(Clone)]
enum QueueSender {
    Owned(mpsc::Sender<Queued<Event>>),
    Shared(mpsc::Sender<Queued<Arc<Event>>>),
}

enum QueueReceiver {
    Owned(mpsc::Receiver<Queued<Event>>),
    Shared(mpsc::Receiver<Queued<Arc<Event>>>),
}

pub(crate) enum ReceivedEvent {
    Owned(Event),
    Shared(Arc<Event>),
}

impl std::ops::Deref for ReceivedEvent {
    type Target = Event;

    fn deref(&self) -> &Event {
        match self {
            Self::Owned(event) => event,
            Self::Shared(event) => event.as_ref(),
        }
    }
}

impl QueueSender {
    // A full queue is a slow-consumer signal, not silent message loss.
    fn is_full(&self, event: &Event, shared: Option<&Arc<Event>>, metrics: &QueueMetrics, reservation: Reservations) -> bool {
        use mpsc::error::TrySendError;
        let (result, depth) = match self {
            Self::Owned(sender) => (sender.try_send(Queued { event: event.clone(), _reservation: reservation }).map_err(|err| match err {
                TrySendError::Full(_) => true, TrySendError::Closed(_) => false,
            }), sender.max_capacity() - sender.capacity()),
            Self::Shared(sender) => (sender.try_send(Queued { event: Arc::clone(shared.expect("compact event")), _reservation: reservation }).map_err(|err| match err {
                TrySendError::Full(_) => true, TrySendError::Closed(_) => false,
            }), sender.max_capacity() - sender.capacity()),
        };
        match result {
            Ok(()) => {
                metrics.enqueued.fetch_add(1, Ordering::Relaxed);
                metrics.high_watermark.fetch_max(depth as u64, Ordering::Relaxed);
                false
            }
            Err(true) => {
                metrics.full.fetch_add(1, Ordering::Relaxed);
                metrics.high_watermark.fetch_max(depth as u64, Ordering::Relaxed);
                true
            }
            Err(false) => {
                metrics.closed.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }
}

impl QueueReceiver {
    async fn recv(&mut self) -> Option<ReceivedEvent> {
        match self {
            Self::Owned(receiver) => receiver.recv().await.map(|queued| ReceivedEvent::Owned(queued.event)),
            Self::Shared(receiver) => receiver.recv().await.map(|queued| ReceivedEvent::Shared(queued.event)),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ReceiveError {
    Lagged,
    GlobalOverload,
    Closed,
}

impl RoutingMode {
    pub(crate) fn compact_queues(self) -> bool {
        matches!(self, Self::IndexedCompact | Self::IndexedLowMemory)
    }

    pub(crate) fn lazy_queues(self) -> bool {
        matches!(self, Self::IndexedLazy | Self::IndexedLowMemory)
    }

    pub(crate) fn small_registry(self) -> bool {
        matches!(self, Self::IndexedSmallRegistry | Self::IndexedLowMemory)
    }
}

impl Bus {
    pub(crate) fn queue_metrics(&self) -> Option<QueueMetricsSnapshot> {
        let Self::Indexed(index) = self else { return None; };
        let m = &index.metrics;
        Some(QueueMetricsSnapshot {
            enqueued: m.enqueued.load(Ordering::Relaxed),
            full: m.full.load(Ordering::Relaxed),
            byte_full: m.byte_full.load(Ordering::Relaxed),
            global_byte_full: m.global_byte_full.load(Ordering::Relaxed),
            closed: m.closed.load(Ordering::Relaxed),
            high_watermark: m.high_watermark.load(Ordering::Relaxed),
            capacity: index.queue_capacity,
        })
    }

    pub fn new(mode: RoutingMode) -> Self {
        Self::with_resources(mode, crate::config::ResourceLimits::default())
    }

    pub(crate) fn with_resources(mode: RoutingMode, limits: crate::config::ResourceLimits) -> Self {
        match mode {
            RoutingMode::Global => Self::Global(broadcast::channel(limits.queue_max_events).0),
            RoutingMode::Indexed | RoutingMode::IndexedCompact | RoutingMode::IndexedLazy | RoutingMode::IndexedSmallRegistry | RoutingMode::IndexedLowMemory => Self::Indexed(Arc::new(Index {
                compact: mode.compact_queues(),
                lazy: mode.lazy_queues(),
                small_registry: mode.small_registry(),
                queue_capacity: limits.queue_max_events,
                queue_bytes: limits.queue_max_bytes,
                global_bytes: Arc::new(tokio::sync::Semaphore::new(limits.global_queue_max_bytes)),
                ..Index::default()
            })),
        }
    }

    pub fn connect(&self) -> Receiver {
        match self {
            Self::Global(sender) => Receiver::Global(sender.subscribe()),
            Self::Indexed(index) => {
                let queue = (!index.lazy).then(|| new_queue(index.compact, index.queue_capacity, index.queue_bytes));
                Receiver::Indexed(IndexedReceiver {
                    index: index.clone(),
                    id: index.next_id.fetch_add(1, Ordering::Relaxed),
                    rooms: RoomCounts::new(index.small_registry),
                    queue,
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
                let bytes = event.room.len().saturating_add(event.payload.logical_bytes());
                let shared_reservation = |subscriber: &Subscriber| {
                    let permit = u32::try_from(bytes).ok().and_then(|n| subscriber.bytes.clone().try_acquire_many_owned(n).ok());
                    if permit.is_none() {
                        index.metrics.byte_full.fetch_add(1, Ordering::Relaxed);
                        subscriber.lagged.notify_one();
                    }
                    let local = permit?;
                    let global = index.global_bytes.clone().try_acquire_many_owned(bytes as u32).ok();
                    if global.is_none() {
                        index.metrics.global_byte_full.fetch_add(1, Ordering::Relaxed);
                        // A missed event requires reconnect; this is server overload, not proof of a slow client.
                        subscriber.global_overloaded.notify_one();
                    }
                    Some(Reservations { _local: local, _global: global? })
                };
                if index.compact {
                    let shared = Arc::new(event);
                    for subscriber in members.values() {
                        let Some(permit) = shared_reservation(subscriber) else { continue; };
                        if subscriber.sender.is_full(&shared, Some(&shared), &index.metrics, permit) {
                            subscriber.lagged.notify_one();
                        }
                    }
                } else {
                    for subscriber in members.values() {
                        let Some(permit) = shared_reservation(subscriber) else { continue; };
                        if subscriber.sender.is_full(&event, None, &index.metrics, permit) {
                            subscriber.lagged.notify_one();
                        }
                    }
                }
                members.len()
            }
        }
    }
}

fn new_queue(compact: bool, capacity: usize, bytes: usize) -> (Subscriber, QueueReceiver) {
    let (sender, receiver) = if compact {
        let (sender, receiver) = mpsc::channel(capacity);
        (QueueSender::Shared(sender), QueueReceiver::Shared(receiver))
    } else {
        let (sender, receiver) = mpsc::channel(capacity);
        (QueueSender::Owned(sender), QueueReceiver::Owned(receiver))
    };
    (Subscriber { sender, lagged: Arc::new(Notify::new()), global_overloaded: Arc::new(Notify::new()), bytes: Arc::new(tokio::sync::Semaphore::new(bytes)) }, receiver)
}

impl Receiver {
    pub fn subscribe(&mut self, room: &str) {
        if let Self::Indexed(inner) = self {
            let compact = inner.index.compact;
            let capacity = inner.index.queue_capacity;
            let bytes = inner.index.queue_bytes;
            let (subscriber, _) = inner.queue.get_or_insert_with(|| new_queue(compact, capacity, bytes));
            if inner.rooms.add(room) {
                inner.index.rooms.lock().expect("routing lock poisoned")
                    .entry(room.to_owned()).or_default()
                    .insert(inner.id, subscriber.clone());
            }
        }
    }

    pub fn unsubscribe(&mut self, room: &str) {
        if let Self::Indexed(inner) = self {
            if inner.rooms.remove(room) {
                inner.remove_membership(room);
            }
        }
    }

    pub async fn recv(&mut self) -> Result<ReceivedEvent, ReceiveError> {
        match self {
            Self::Global(receiver) => receiver.recv().await.map(ReceivedEvent::Owned).map_err(|err| match err {
                broadcast::error::RecvError::Lagged(_) => ReceiveError::Lagged,
                broadcast::error::RecvError::Closed => ReceiveError::Closed,
            }),
            Self::Indexed(inner) => {
                // This future is cancelled when an incoming subscription wins the select.
                // No queue is needed until the connection actually subscribes.
                let Some((subscriber, receiver)) = inner.queue.as_mut() else {
                    return std::future::pending().await;
                };
                tokio::select! {
                    biased;
                    _ = subscriber.global_overloaded.notified() => Err(ReceiveError::GlobalOverload),
                    _ = subscriber.lagged.notified() => Err(ReceiveError::Lagged),
                    event = receiver.recv() => event.ok_or(ReceiveError::Closed),
                }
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
    async fn compact_queues_share_the_same_event_allocation() {
        let bus = Bus::new(RoutingMode::IndexedCompact);
        let mut a = bus.connect();
        let mut b = bus.connect();
        a.subscribe("a");
        b.subscribe("a");
        assert_eq!(bus.publish(event("a")), 2);
        match (a.recv().await.unwrap(), b.recv().await.unwrap()) {
            (ReceivedEvent::Shared(a), ReceivedEvent::Shared(b)) => assert!(Arc::ptr_eq(&a, &b)),
            _ => panic!("expected shared events"),
        }
        drop(a);
        drop(b);
        assert_eq!(bus.publish(event("a")), 0);
    }

    #[tokio::test]
    async fn compact_queue_preserves_order_and_overflow_signal() {
        let bus = Bus::new(RoutingMode::IndexedCompact);
        let mut a = bus.connect();
        a.subscribe("a");
        a.subscribe("b");
        bus.publish(event("a"));
        bus.publish(event("b"));
        assert_eq!(a.recv().await.unwrap().room, "a");
        assert_eq!(a.recv().await.unwrap().room, "b");
        for _ in 0..=QUEUE_CAPACITY {
            bus.publish(event("a"));
        }
        assert!(matches!(a.recv().await, Err(ReceiveError::Lagged)));
    }

    #[tokio::test]
    async fn lazy_queue_allocates_only_on_first_subscription() {
        let bus = Bus::new(RoutingMode::IndexedLazy);
        let mut a = bus.connect();
        assert!(matches!(&a, Receiver::Indexed(inner) if inner.queue.is_none()));
        assert_eq!(bus.publish(event("a")), 0);
        assert!(timeout(Duration::from_millis(20), a.recv()).await.is_err());
        a.subscribe("a");
        assert!(matches!(&a, Receiver::Indexed(inner) if inner.queue.is_some()));
        assert_eq!(bus.publish(event("a")), 1);
        assert_eq!(a.recv().await.unwrap().room, "a");
        a.unsubscribe("a");
        assert_eq!(bus.publish(event("a")), 0);
        // Retain the existing queue and lag state until disconnect.
        assert!(matches!(&a, Receiver::Indexed(inner) if inner.queue.is_some()));
        a.subscribe("b");
        assert_eq!(bus.publish(event("b")), 1);
        assert_eq!(a.recv().await.unwrap().room, "b");
        for _ in 0..=QUEUE_CAPACITY {
            bus.publish(event("b"));
        }
        assert!(matches!(a.recv().await, Err(ReceiveError::Lagged)));
        drop(a);
        assert_eq!(bus.publish(event("b")), 0);
    }

    #[tokio::test]
    async fn small_registry_reference_counts_and_drop_cleanup() {
        let bus = Bus::new(RoutingMode::IndexedSmallRegistry);
        let mut a = bus.connect();
        a.subscribe("a");
        a.subscribe("a");
        a.subscribe("b");
        assert_eq!(bus.publish(event("a")), 1);
        a.recv().await.unwrap();
        a.unsubscribe("a");
        assert_eq!(bus.publish(event("a")), 1);
        a.recv().await.unwrap();
        a.unsubscribe("a");
        assert_eq!(bus.publish(event("a")), 0);
        a.unsubscribe("a");
        assert_eq!(bus.publish(event("b")), 1);
        a.recv().await.unwrap();
        drop(a);
        assert_eq!(bus.publish(event("b")), 0);
        if let Bus::Indexed(index) = bus {
            assert!(index.rooms.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn low_memory_combines_lazy_shared_queue_and_small_registry() {
        let bus = Bus::new(RoutingMode::IndexedLowMemory);
        let mut a = bus.connect();
        let mut b = bus.connect();
        assert!(matches!(&a, Receiver::Indexed(inner) if inner.queue.is_none() && matches!(&inner.rooms, RoomCounts::Small(_))));
        a.subscribe("a");
        a.subscribe("a");
        b.subscribe("a");
        assert_eq!(bus.publish(event("a")), 2);
        match (a.recv().await.unwrap(), b.recv().await.unwrap()) {
            (ReceivedEvent::Shared(a), ReceivedEvent::Shared(b)) => assert!(Arc::ptr_eq(&a, &b)),
            _ => panic!("expected shared events"),
        }
        a.unsubscribe("a");
        assert_eq!(bus.publish(event("a")), 2);
        a.recv().await.unwrap();
        b.recv().await.unwrap();
        a.unsubscribe("a");
        assert_eq!(bus.publish(event("a")), 1);
        b.recv().await.unwrap();
        a.subscribe("b");
        for _ in 0..=QUEUE_CAPACITY {
            bus.publish(event("b"));
        }
        assert!(matches!(a.recv().await, Err(ReceiveError::Lagged)));
        drop(a);
        drop(b);
        assert_eq!(bus.publish(event("a")), 0);
        assert_eq!(bus.publish(event("b")), 0);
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
        assert_eq!(bus.queue_metrics().unwrap(), QueueMetricsSnapshot {
            enqueued: QUEUE_CAPACITY as u64, full: 1, byte_full: 0, global_byte_full: 0, closed: 0,
            high_watermark: QUEUE_CAPACITY as u64, capacity: QUEUE_CAPACITY,
        });
        assert!(matches!(slow.recv().await, Err(ReceiveError::Lagged)));
        bus.publish(event("b"));
        assert_eq!(other.recv().await.unwrap().room, "b");
    }
    #[tokio::test]
    async fn byte_budget_isolates_slow_queue_and_releases_reservations() {
        for mode in [RoutingMode::Indexed, RoutingMode::IndexedLowMemory] {
            let bus = Bus::new(mode);
            let mut slow = bus.connect();
            let mut healthy = bus.connect();
            slow.subscribe("a");
            healthy.subscribe("a");
            let bytes = match &slow {
                Receiver::Indexed(inner) => inner.queue.as_ref().unwrap().0.bytes.clone(),
                _ => unreachable!(),
            };
            let large = || Event {
                room: "a".into(),
                payload: Payload::new(json!("x".repeat(QUEUE_BYTE_CAPACITY / 2)), crate::delivery::DeliveryMode::Shared),
            };
            bus.publish(large());
            healthy.recv().await.unwrap();
            bus.publish(large());
            healthy.recv().await.unwrap();
            assert_eq!(bus.queue_metrics().unwrap().byte_full, 1);
            assert_eq!(bus.queue_metrics().unwrap().full, 0);
            assert!(matches!(slow.recv().await, Err(ReceiveError::Lagged)));
            drop(slow);
            assert_eq!(bytes.available_permits(), QUEUE_BYTE_CAPACITY);
            let healthy_bytes = match &healthy {
                Receiver::Indexed(inner) => inner.queue.as_ref().unwrap().0.bytes.clone(),
                _ => unreachable!(),
            };
            assert_eq!(healthy_bytes.available_permits(), QUEUE_BYTE_CAPACITY);
            assert_eq!(bus.publish(event("a")), 1);
            healthy.recv().await.unwrap();
            assert_eq!(healthy_bytes.available_permits(), QUEUE_BYTE_CAPACITY);
        }
    }

    #[tokio::test]
    async fn global_budget_rejection_releases_local_and_global_permits() {
        let budget = Arc::new(tokio::sync::Semaphore::new(32));
        let bus = Bus::Indexed(Arc::new(Index { global_bytes: budget.clone(), ..Index::default() }));
        let mut a = bus.connect();
        let mut b = bus.connect();
        a.subscribe("a");
        b.subscribe("b");
        let large = |room: &str| Event { room: room.into(), payload: Payload::new(json!("x".repeat(20)), crate::delivery::DeliveryMode::Shared) };
        bus.publish(large("a"));
        bus.publish(large("b"));
        assert_eq!(bus.queue_metrics().unwrap().global_byte_full, 1);
        assert_eq!(bus.queue_metrics().unwrap().byte_full, 0);
        assert!(matches!(b.recv().await, Err(ReceiveError::GlobalOverload)));
        if let Receiver::Indexed(inner) = &b {
            assert_eq!(inner.queue.as_ref().unwrap().0.bytes.available_permits(), QUEUE_BYTE_CAPACITY);
        }
        drop(b);
        a.recv().await.unwrap();
        assert_eq!(budget.available_permits(), 32);
        bus.publish(large("a"));
        drop(a);
        assert_eq!(budget.available_permits(), 32);
    }

    #[tokio::test]
    async fn custom_routing_limits_enforce_boundaries_and_release_permits() {
        for mode in [RoutingMode::Indexed, RoutingMode::IndexedLowMemory] {
            for (capacity, local, global, expected) in [
                (1, 128, 256, (1, 0, 0)),
                (8, 32, 256, (0, 1, 0)),
                (8, 32, 32, (0, 0, 1)),
            ] {
                let bus = Bus::with_resources(mode, crate::config::ResourceLimits {
                    queue_max_events: capacity, queue_max_bytes: local,
                    global_queue_max_bytes: global, ..Default::default()
                });
                let mut a = bus.connect();
                let mut b = bus.connect();
                a.subscribe("a");
                b.subscribe("b");
                let large = |room: &str| Event {
                    room: room.into(),
                    payload: Payload::new(json!("x".repeat(20)), crate::delivery::DeliveryMode::Shared),
                };
                let (local_budget, global_budget) = match &a {
                    Receiver::Indexed(inner) => (inner.queue.as_ref().unwrap().0.bytes.clone(), inner.index.global_bytes.clone()),
                    _ => unreachable!(),
                };
                bus.publish(large("a"));
                bus.publish(large(if expected.2 == 1 { "b" } else { "a" }));
                let metrics = bus.queue_metrics().unwrap();
                assert_eq!(metrics.capacity, capacity);
                assert_eq!((metrics.full, metrics.byte_full, metrics.global_byte_full), expected);
                if expected.2 == 1 {
                    assert!(matches!(b.recv().await, Err(ReceiveError::GlobalOverload)));
                } else {
                    assert!(matches!(a.recv().await, Err(ReceiveError::Lagged)));
                }
                drop(a);
                assert_eq!(local_budget.available_permits(), local);
                assert_eq!(global_budget.available_permits(), global);
                drop(b);
                let mut fresh = bus.connect();
                fresh.subscribe("a");
                bus.publish(large("a"));
                assert_eq!(fresh.recv().await.unwrap().room, "a");
                assert_eq!(global_budget.available_permits(), global);
            }
        }
    }
}

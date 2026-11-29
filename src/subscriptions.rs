//! Optional active-subscription string interning. Wire identifiers stay opaque.
use std::{
    collections::{hash_map, HashMap, HashSet},
    sync::{Arc, Mutex},
};

#[derive(Default)]
pub(crate) struct Pool {
    values: Mutex<HashSet<Arc<str>>>,
}

impl Pool {
    fn acquire(&self, value: String) -> Arc<str> {
        let mut values = self.values.lock().expect("subscription pool poisoned");
        if let Some(existing) = values.get(value.as_str()) {
            return Arc::clone(existing);
        }
        let value: Arc<str> = Arc::from(value);
        values.insert(Arc::clone(&value));
        value
    }

    fn release(&self, value: Arc<str>) {
        let mut values = self.values.lock().expect("subscription pool poisoned");
        // Only the pool and the final subscription hold the allocation.
        // Drop the subscription reference before unlocking to avoid racing another release.
        if Arc::strong_count(&value) == 2 {
            values.remove(value.as_ref());
        }
        drop(value);
        if values.capacity() > 1024 && values.len() < values.capacity() / 4 {
            values.shrink_to_fit();
        }
    }
}

pub(crate) enum Subscriptions {
    Owned(HashMap<String, String>),
    Compact(Vec<(String, String)>),
    Interned(InternedSubscriptions),
}

pub(crate) struct InternedSubscriptions {
    pool: Arc<Pool>,
    entries: HashMap<Arc<str>, Arc<str>>,
}

pub(crate) enum Iter<'a> {
    Owned(hash_map::Iter<'a, String, String>),
    Compact(std::slice::Iter<'a, (String, String)>),
    Interned(hash_map::Iter<'a, Arc<str>, Arc<str>>),
}

impl<'a> Iterator for Iter<'a> {
    type Item = (&'a str, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Owned(iter) => iter.next().map(|(id, room)| (id.as_str(), room.as_str())),
            Self::Compact(iter) => iter.next().map(|(id, room)| (id.as_str(), room.as_str())),
            Self::Interned(iter) => iter.next().map(|(id, room)| (id.as_ref(), room.as_ref())),
        }
    }
}

impl Subscriptions {
    pub fn new(pool: Option<Arc<Pool>>) -> Self {
        match pool {
            Some(pool) => Self::Interned(InternedSubscriptions { pool, entries: HashMap::new() }),
            None => Self::Owned(HashMap::new()),
        }
    }

    pub fn compact() -> Self {
        Self::Compact(Vec::new())
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Owned(entries) => entries.len(),
            Self::Compact(entries) => entries.len(),
            Self::Interned(inner) => inner.entries.len(),
        }
    }

    pub fn get(&self, id: &str) -> Option<&str> {
        match self {
            Self::Owned(entries) => entries.get(id).map(String::as_str),
            Self::Compact(entries) => entries.iter().find(|(key, _)| key == id).map(|(_, room)| room.as_str()),
            Self::Interned(inner) => inner.entries.get(id).map(AsRef::as_ref),
        }
    }

    pub fn insert(&mut self, id: String, room: String) {
        // Duplicate subscriptions are confirmed without acquiring additional references.
        if self.get(&id).is_some() {
            return;
        }
        match self {
            Self::Owned(entries) => { entries.insert(id, room); }
            Self::Compact(entries) => {
                if entries.capacity() == 0 { entries.reserve_exact(1); }
                entries.push((id, room));
            }
            Self::Interned(inner) => {
                let id = inner.pool.acquire(id);
                let room = inner.pool.acquire(room);
                inner.entries.insert(id, room);
            }
        }
    }

    pub fn remove(&mut self, id: &str) {
        match self {
            Self::Owned(entries) => { entries.remove(id); }
            Self::Compact(entries) => {
                if let Some(index) = entries.iter().position(|(key, _)| key == id) {
                    entries.swap_remove(index);
                    if entries.is_empty() { *entries = Vec::new(); }
                }
            }
            Self::Interned(inner) => {
                if let Some((id, room)) = inner.entries.remove_entry(id) {
                    inner.pool.release(id);
                    inner.pool.release(room);
                }
            }
        }
    }

    pub fn iter(&self) -> Iter<'_> {
        match self {
            Self::Owned(entries) => Iter::Owned(entries.iter()),
            Self::Compact(entries) => Iter::Compact(entries.iter()),
            Self::Interned(inner) => Iter::Interned(inner.entries.iter()),
        }
    }
}

impl Drop for InternedSubscriptions {
    fn drop(&mut self) {
        for (id, room) in self.entries.drain() {
            self.pool.release(id);
            self.pool.release(room);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_registry_matches_owned_for_small_and_large_sets() {
        let mut compact = Subscriptions::compact();
        let mut owned = Subscriptions::new(None);
        for n in 0..64 {
            let id = format!("id-{n}");
            let room = format!("room-{}", n % 5);
            compact.insert(id.clone(), room.clone());
            owned.insert(id.clone(), room);
            compact.insert(id.clone(), "ignored".into());
            assert_eq!(compact.get(&id), owned.get(&id));
        }
        assert_eq!(compact.len(), 64);
        for n in (0..64).rev() {
            let id = format!("id-{n}");
            assert_eq!(compact.get(&id), owned.get(&id));
            compact.remove(&id);
            owned.remove(&id);
            assert_eq!(compact.len(), owned.len());
        }
        assert!(matches!(compact, Subscriptions::Compact(ref entries) if entries.capacity() == 0));
    }

    #[test]
    fn shares_exact_strings_and_reclaims_final_reference() {
        let pool = Arc::new(Pool::default());
        let mut first = Subscriptions::new(Some(pool.clone()));
        let mut second = Subscriptions::new(Some(pool.clone()));
        first.insert("identifier".into(), "room".into());
        second.insert("identifier".into(), "room".into());
        first.insert("identifier".into(), "ignored".into());
        assert_eq!(first.len(), 1);
        assert_eq!(first.get("identifier"), Some("room"));
        assert!(std::ptr::eq(first.get("identifier").unwrap(), second.get("identifier").unwrap()));
        assert_eq!(pool.values.lock().unwrap().len(), 2);
        first.remove("identifier");
        assert_eq!(pool.values.lock().unwrap().len(), 2);
        drop(second);
        assert!(pool.values.lock().unwrap().is_empty());
    }

    #[test]
    fn preserves_distinct_identifiers_for_one_room() {
        let pool = Arc::new(Pool::default());
        let mut subscriptions = Subscriptions::new(Some(pool.clone()));
        subscriptions.insert(r#"{"room":"a"}"#.into(), "a".into());
        subscriptions.insert(r#"{ "room":"a" }"#.into(), "a".into());
        assert_eq!(subscriptions.len(), 2);
        assert_eq!(subscriptions.iter().count(), 2);
        assert_eq!(pool.values.lock().unwrap().len(), 3);
        subscriptions.remove(r#"{"room":"a"}"#);
        assert_eq!(pool.values.lock().unwrap().len(), 2);
        drop(subscriptions);
        assert!(pool.values.lock().unwrap().is_empty());
    }

    #[test]
    fn concurrent_churn_does_not_retain_unused_strings() {
        let pool = Arc::new(Pool::default());
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let pool = pool.clone();
                scope.spawn(move || {
                    for n in 0..1000 {
                        let mut subscriptions = Subscriptions::new(Some(pool.clone()));
                        subscriptions.insert(format!("{worker}-{n}"), "shared".into());
                        subscriptions.insert("same".into(), "same".into());
                    }
                });
            }
        });
        assert!(pool.values.lock().unwrap().is_empty());
    }
}

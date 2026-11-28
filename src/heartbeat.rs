//! Share encoded heartbeat frames without changing connection-local scheduling.
use std::sync::Mutex;
use axum::extract::ws::Utf8Bytes;
use crate::protocol;

#[derive(Default)]
pub(crate) struct Heartbeat {
    cached: Mutex<Option<(u64, Utf8Bytes)>>,
}

impl Heartbeat {
    pub fn frame(&self, epoch: u64) -> Utf8Bytes {
        let mut cached = self.cached.lock().expect("heartbeat cache poisoned");
        if let Some((second, frame)) = cached.as_ref() {
            if *second == epoch {
                return frame.clone();
            }
        }
        let frame: Utf8Bytes = protocol::ping(epoch).to_string().into();
        *cached = Some((epoch, frame.clone()));
        frame
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preserves_protocol_and_refreshes_on_epoch_change() {
        let cache = Heartbeat::default();
        for epoch in [100, 100, 101, 99, 99] {
            let frame = cache.frame(epoch);
            assert_eq!(frame.as_str(), protocol::ping(epoch).to_string());
        }
        assert_eq!(cache.cached.lock().unwrap().as_ref().unwrap().0, 99);
    }

    #[test]
    fn concurrent_frames_match_requested_timestamp() {
        let cache = Heartbeat::default();
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let cache = &cache;
                scope.spawn(move || {
                    for n in 0..1000 {
                        let epoch = 100 + (worker + n) % 3;
                        assert_eq!(cache.frame(epoch).as_str(), protocol::ping(epoch).to_string());
                    }
                });
            }
        });
    }
}

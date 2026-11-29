//! Resource limits shared by server entry points and tests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResourceLimits {
    pub max_connections: usize,
    pub max_pending_auth: usize,
    pub queue_max_events: usize,
    pub queue_max_bytes: usize,
    pub global_queue_max_bytes: usize,
    pub session_max_bytes: usize,
    pub session_max_streams: usize,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_connections: 100000,
            max_pending_auth: 128,
            queue_max_events: 256,
            queue_max_bytes: 1048576,
            global_queue_max_bytes: 268435456,
            session_max_bytes: 1048576,
            session_max_streams: 256,
        }
    }
}

impl ResourceLimits {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| match std::env::var(key) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(err) => Err(format!("{key}: {err}")),
        })
    }

    fn from_lookup(mut lookup: impl FnMut(&str) -> Result<Option<String>, String>) -> Result<Self, String> {
        let mut limits = Self::default();
        if let Some(value) = lookup("ONECABLE_MAX_CONNECTIONS")? {
            limits.max_connections = value.parse().map_err(|_| "ONECABLE_MAX_CONNECTIONS must be a positive integer".to_owned())?;
        }
        if let Some(value) = lookup("ONECABLE_MAX_PENDING_AUTH")? {
            limits.max_pending_auth = value.parse().map_err(|_| "ONECABLE_MAX_PENDING_AUTH must be a positive integer".to_owned())?;
        }
        if let Some(value) = lookup("ONECABLE_QUEUE_MAX_EVENTS")? {
            limits.queue_max_events = value.parse().map_err(|_| "ONECABLE_QUEUE_MAX_EVENTS must be a positive integer".to_owned())?;
        }
        if let Some(value) = lookup("ONECABLE_QUEUE_MAX_BYTES")? {
            limits.queue_max_bytes = value.parse().map_err(|_| "ONECABLE_QUEUE_MAX_BYTES must be a positive integer".to_owned())?;
        }
        if let Some(value) = lookup("ONECABLE_GLOBAL_QUEUE_MAX_BYTES")? {
            limits.global_queue_max_bytes = value.parse().map_err(|_| "ONECABLE_GLOBAL_QUEUE_MAX_BYTES must be a positive integer".to_owned())?;
        }
        if let Some(value) = lookup("ONECABLE_SESSION_MAX_BYTES")? {
            limits.session_max_bytes = value.parse().map_err(|_| "ONECABLE_SESSION_MAX_BYTES must be a positive integer".to_owned())?;
        }
        if let Some(value) = lookup("ONECABLE_SESSION_MAX_STREAMS")? {
            limits.session_max_streams = value.parse().map_err(|_| "ONECABLE_SESSION_MAX_STREAMS must be a positive integer".to_owned())?;
        }
        limits.validate()?;
        Ok(limits)
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.max_connections == 0 || self.max_connections > (u32::MAX as usize).min(tokio::sync::Semaphore::MAX_PERMITS) {
            return Err("ONECABLE_MAX_CONNECTIONS outside supported range".into());
        }
        if self.max_pending_auth == 0 || self.max_pending_auth > (u32::MAX as usize).min(tokio::sync::Semaphore::MAX_PERMITS) {
            return Err("ONECABLE_MAX_PENDING_AUTH outside supported range".into());
        }
        if self.queue_max_events == 0 || self.queue_max_events > (u32::MAX as usize).min(tokio::sync::Semaphore::MAX_PERMITS) {
            return Err("ONECABLE_QUEUE_MAX_EVENTS outside supported range".into());
        }
        if self.queue_max_bytes == 0 || self.queue_max_bytes > (u32::MAX as usize).min(tokio::sync::Semaphore::MAX_PERMITS) {
            return Err("ONECABLE_QUEUE_MAX_BYTES outside supported range".into());
        }
        if self.global_queue_max_bytes == 0 || self.global_queue_max_bytes > (u32::MAX as usize).min(tokio::sync::Semaphore::MAX_PERMITS) {
            return Err("ONECABLE_GLOBAL_QUEUE_MAX_BYTES outside supported range".into());
        }
        if self.session_max_bytes == 0 || self.session_max_bytes > (u32::MAX as usize).min(tokio::sync::Semaphore::MAX_PERMITS) {
            return Err("ONECABLE_SESSION_MAX_BYTES outside supported range".into());
        }
        if self.session_max_streams == 0 || self.session_max_streams > (u32::MAX as usize).min(tokio::sync::Semaphore::MAX_PERMITS) {
            return Err("ONECABLE_SESSION_MAX_STREAMS outside supported range".into());
        }
        if self.max_pending_auth > self.max_connections {
            return Err("Pending authentication limit exceeds connection limit".into());
        }
        if self.queue_max_bytes > self.global_queue_max_bytes {
            return Err("Local queue byte limit exceeds global queue byte limit".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid() {
        assert_eq!(ResourceLimits::from_lookup(|_| Ok(None)).unwrap(), ResourceLimits::default());
    }

    #[test]
    fn rejects_invalid_and_inconsistent_limits() {
        for value in ["0", "-1", "invalid", "4294967296"] {
            assert!(ResourceLimits::from_lookup(|key| Ok((key == "ONECABLE_MAX_CONNECTIONS").then(|| value.to_owned()))).is_err());
        }
        assert!(ResourceLimits::from_lookup(|key| Ok((key == "ONECABLE_MAX_CONNECTIONS").then(|| "1".to_owned()))).is_err());
    }

    #[test]
    fn accepts_valid_override() {
        let limits = ResourceLimits::from_lookup(|key| Ok((key == "ONECABLE_MAX_CONNECTIONS").then(|| "200000".to_owned()))).unwrap();
        assert_eq!(limits.max_connections, 200000);
        assert_eq!(limits.max_pending_auth, 128);
    }
}

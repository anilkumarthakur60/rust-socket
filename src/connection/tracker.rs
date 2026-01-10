use dashmap::DashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

/// Tracks live WebSocket connection counts per app and globally.
///
/// Used to enforce per-app `max_connections` limits without a mutex on the
/// hot accept path — all operations use atomics.
#[derive(Clone)]
pub struct ConnectionTracker {
    counts: Arc<DashMap<String, Arc<AtomicUsize>>>,
    total:  Arc<AtomicUsize>,
}

impl Default for ConnectionTracker {
    fn default() -> Self {
        Self {
            counts: Arc::new(DashMap::new()),
            total:  Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl ConnectionTracker {
    /// Atomically check and increment the connection count for `app_id`.
    ///
    /// Returns `true` and bumps counters when under the limit.
    /// Returns `false` (caller should reject the connection) when at the limit.
    pub fn try_register(&self, app_id: &str, max_connections: usize) -> bool {
        let counter = self
            .counts
            .entry(app_id.to_string())
            .or_insert_with(|| Arc::new(AtomicUsize::new(0)))
            .clone();

        loop {
            let current = counter.load(Ordering::Relaxed);
            if current >= max_connections {
                return false;
            }
            if counter
                .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                self.total.fetch_add(1, Ordering::Relaxed);
                return true;
            }
        }
    }

    pub fn unregister(&self, app_id: &str) {
        if let Some(counter) = self.counts.get(app_id) {
            counter.fetch_sub(1, Ordering::Relaxed);
            self.total.fetch_sub(1, Ordering::Relaxed);
        }
    }

    pub fn count(&self, app_id: &str) -> usize {
        self.counts
            .get(app_id)
            .map(|c| c.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    pub fn total(&self) -> usize {
        self.total.load(Ordering::Relaxed)
    }
}

use dashmap::DashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

/// Reason a connection was refused at registration time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RejectReason {
    AppLimit,
    GlobalLimit,
}

/// Tracks live WebSocket connection counts per app and globally.
///
/// Used to enforce per-app `max_connections` and a process-wide hard cap
/// without a mutex on the hot accept path — all operations are CAS atomics.
#[derive(Clone)]
pub struct ConnectionTracker {
    counts:    Arc<DashMap<String, Arc<AtomicUsize>>>,
    total:     Arc<AtomicUsize>,
    /// Process-wide cap. `0` means unlimited.
    global_max: usize,
}

impl Default for ConnectionTracker {
    fn default() -> Self {
        Self::new(0)
    }
}

impl ConnectionTracker {
    pub fn new(global_max: usize) -> Self {
        Self {
            counts:    Arc::new(DashMap::new()),
            total:     Arc::new(AtomicUsize::new(0)),
            global_max,
        }
    }

    /// Atomically check and increment the connection count for `app_id`.
    ///
    /// Returns `Ok(())` on success. Returns `Err(reason)` so the caller can
    /// respond with the right Pusher error code and metric label.
    pub fn try_register(&self, app_id: &str, max_connections: usize) -> Result<(), RejectReason> {
        // Reserve a global slot first so a CAS race on the per-app counter
        // can't oversubscribe the process limit.
        if self.global_max > 0 {
            loop {
                let cur = self.total.load(Ordering::Relaxed);
                if cur >= self.global_max {
                    return Err(RejectReason::GlobalLimit);
                }
                if self
                    .total
                    .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
                {
                    break;
                }
            }
        } else {
            self.total.fetch_add(1, Ordering::Relaxed);
        }

        let counter = self
            .counts
            .entry(app_id.to_string())
            .or_insert_with(|| Arc::new(AtomicUsize::new(0)))
            .clone();

        loop {
            let current = counter.load(Ordering::Relaxed);
            if current >= max_connections {
                // Roll back the global reservation.
                self.total.fetch_sub(1, Ordering::Relaxed);
                return Err(RejectReason::AppLimit);
            }
            if counter
                .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return Ok(());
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

    pub fn global_max(&self) -> usize {
        self.global_max
    }
}

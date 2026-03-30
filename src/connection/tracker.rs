use dashmap::DashMap;
use std::net::IpAddr;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

/// Reason a connection was refused at registration time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
// Each variant genuinely is a "limit"; the shared suffix is the right name.
#[allow(clippy::enum_variant_names)]
pub enum RejectReason {
    AppLimit,
    GlobalLimit,
    PerIpLimit,
}

/// Tracks live WebSocket connection counts per app, per source IP, and globally.
///
/// Used to enforce per-app `max_connections`, per-IP `max_connections_per_ip`,
/// and a process-wide hard cap without a mutex on the hot accept path — all
/// operations are CAS atomics. The per-IP table prevents a single noisy client
/// (misconfigured loop, abuse) from exhausting an app's slot budget.
#[derive(Clone)]
pub struct ConnectionTracker {
    counts: Arc<DashMap<String, Arc<AtomicUsize>>>,
    /// Live connections per source IP. Entries are removed when they drop to
    /// zero so the map doesn't grow with every IP ever seen. All updates
    /// happen under the entry's shard lock, so check-and-increment and
    /// decrement-and-remove can't interleave.
    per_ip: Arc<DashMap<IpAddr, usize>>,
    total: Arc<AtomicUsize>,
    /// Process-wide cap. `0` means unlimited.
    global_max: usize,
    /// Per-IP cap. `0` means unlimited.
    per_ip_max: usize,
}

impl Default for ConnectionTracker {
    fn default() -> Self {
        Self::new(0, 0)
    }
}

impl ConnectionTracker {
    pub fn new(global_max: usize, per_ip_max: usize) -> Self {
        Self {
            counts: Arc::new(DashMap::new()),
            per_ip: Arc::new(DashMap::new()),
            total: Arc::new(AtomicUsize::new(0)),
            global_max,
            per_ip_max,
        }
    }

    /// Atomically check and increment the connection counts for `app_id` (and
    /// `remote_ip`, if a per-IP cap is set).
    ///
    /// Returns `Ok(())` on success. Returns `Err(reason)` so the caller can
    /// respond with the right Pusher error code and metric label.
    pub fn try_register(
        &self,
        app_id: &str,
        max_connections: usize,
        remote_ip: Option<IpAddr>,
    ) -> Result<(), RejectReason> {
        // 1. Global slot — reserve first so a CAS race on the per-app counter
        //    can't oversubscribe the process limit.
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

        // 2. Per-IP slot, if enabled. Done before app slot so a per-IP
        //    rejection doesn't have to roll back two counters. When no IP
        //    is available the check is skipped rather than failing closed.
        let ip_reserved = match remote_ip {
            Some(ip) if self.per_ip_max > 0 => {
                let mut count = self.per_ip.entry(ip).or_insert(0);
                if *count >= self.per_ip_max {
                    let new_entry = *count == 0;
                    drop(count);
                    if new_entry {
                        self.per_ip.remove_if(&ip, |_, c| *c == 0);
                    }
                    self.total.fetch_sub(1, Ordering::Relaxed);
                    return Err(RejectReason::PerIpLimit);
                }
                *count += 1;
                Some(ip)
            }
            _ => None,
        };

        // 3. Per-app slot.
        let counter = self
            .counts
            .entry(app_id.to_string())
            .or_insert_with(|| Arc::new(AtomicUsize::new(0)))
            .clone();

        loop {
            let current = counter.load(Ordering::Relaxed);
            if current >= max_connections {
                // Roll back global and per-IP reservations.
                self.total.fetch_sub(1, Ordering::Relaxed);
                if let Some(ip) = ip_reserved {
                    self.release_ip(ip);
                }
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

    pub fn unregister(&self, app_id: &str, remote_ip: Option<IpAddr>) {
        if let Some(counter) = self.counts.get(app_id) {
            counter.fetch_sub(1, Ordering::Relaxed);
            self.total.fetch_sub(1, Ordering::Relaxed);
        }
        if let Some(ip) = remote_ip {
            self.release_ip(ip);
        }
    }

    /// Drop one connection from `ip`'s count, removing the entry at zero.
    fn release_ip(&self, ip: IpAddr) {
        let now_zero = match self.per_ip.get_mut(&ip) {
            Some(mut count) => {
                *count = count.saturating_sub(1);
                *count == 0
            }
            None => false,
        };
        if now_zero {
            // Re-checked under the write lock: a connect may have raced in.
            self.per_ip.remove_if(&ip, |_, c| *c == 0);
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

    pub fn per_ip_max(&self) -> usize {
        self.per_ip_max
    }

    /// Count of live connections from one specific IP — useful for the
    /// dashboard's "abusive IP" debug view (not yet implemented).
    pub fn per_ip_count(&self, ip: &IpAddr) -> usize {
        self.per_ip.get(ip).map(|c| *c).unwrap_or(0)
    }

    /// Number of distinct source IPs with live connections.
    pub fn tracked_ips(&self) -> usize {
        self.per_ip.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn per_ip_entries_are_removed_at_zero() {
        let t = ConnectionTracker::new(0, 2);
        let a: IpAddr = "203.0.113.1".parse().unwrap();
        let b: IpAddr = "203.0.113.2".parse().unwrap();

        t.try_register("app", 10, Some(a)).unwrap();
        t.try_register("app", 10, Some(a)).unwrap();
        assert_eq!(
            t.try_register("app", 10, Some(a)),
            Err(RejectReason::PerIpLimit)
        );
        t.try_register("app", 10, Some(b)).unwrap();
        assert_eq!(t.tracked_ips(), 2);
        assert_eq!(t.total(), 3);

        t.unregister("app", Some(a));
        t.unregister("app", Some(a));
        t.unregister("app", Some(b));
        assert_eq!(t.tracked_ips(), 0);
        assert_eq!(t.total(), 0);
    }

    #[test]
    fn app_limit_rolls_back_ip_reservation() {
        let t = ConnectionTracker::new(0, 5);
        let a: IpAddr = "203.0.113.1".parse().unwrap();
        assert_eq!(
            t.try_register("app", 0, Some(a)),
            Err(RejectReason::AppLimit)
        );
        assert_eq!(t.tracked_ips(), 0);
        assert_eq!(t.total(), 0);
    }
}

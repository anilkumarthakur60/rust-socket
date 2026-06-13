//! Per-socket metadata registry.
//!
//! `ConnectionTracker` holds counts; this holds the *details* the dashboard's
//! "Active Connections" view needs: socket_id, app_id, IP, connect time,
//! current subscription count.
//!
//! At 1 M connections the registry holds ~150 MB of strings and atomics.
//! We accept that cost — operators expect the dashboard to show *who* is
//! connected, not just how many.

use crate::connection::writer::CloseReason;
use chrono::Utc;
use dashmap::DashMap;
use serde::Serialize;
use std::{
    net::IpAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::watch;

#[derive(Debug)]
pub struct ConnectionEntry {
    pub socket_id: Arc<str>,
    pub app_id: String,
    pub remote_ip: Option<IpAddr>,
    pub connected_at_ms: i64,
    pub subscription_count: AtomicUsize,
    /// Set after a successful `pusher:signin` (user authentication).
    pub user_id: Mutex<Option<String>>,
    /// Close this socket with a Pusher close code (see `CloseReason`).
    pub close: watch::Sender<Option<CloseReason>>,
}

impl ConnectionEntry {
    pub fn close_with(&self, reason: CloseReason) {
        let _ = self.close.send(Some(reason));
    }

    pub fn user_id(&self) -> Option<String> {
        self.user_id.lock().ok().and_then(|u| u.clone())
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectionView {
    pub socket_id: String,
    pub app_id: String,
    pub remote_ip: Option<String>,
    pub connected_at_ms: i64,
    /// Set when the socket signed in (`pusher:signin`).
    pub user_id: Option<String>,
    /// Convenience for the UI: server-current age in seconds.
    pub age_secs: i64,
    pub subscription_count: usize,
}

/// 64 shards keep insert/remove contention-free at high accept rates.
#[derive(Clone, Default)]
pub struct ConnectionRegistry {
    inner: Arc<DashMap<Arc<str>, Arc<ConnectionEntry>>>,
}

impl ConnectionRegistry {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(DashMap::with_shard_amount(64)),
        }
    }

    pub fn insert(&self, entry: ConnectionEntry) -> Arc<ConnectionEntry> {
        let arc = Arc::new(entry);
        self.inner.insert(arc.socket_id.clone(), arc.clone());
        arc
    }

    pub fn remove(&self, socket_id: &str) {
        // DashMap requires the key type, but `Arc<str>` keys can be looked up
        // with a borrow.
        self.inner.remove(socket_id);
    }

    pub fn count(&self) -> usize {
        self.inner.len()
    }

    /// Live sockets of `app_id` signed in as `user_id`.
    pub fn for_user(&self, app_id: &str, user_id: &str) -> Vec<Arc<ConnectionEntry>> {
        self.inner
            .iter()
            .filter(|r| r.app_id == app_id && r.user_id().as_deref() == Some(user_id))
            .map(|r| r.value().clone())
            .collect()
    }

    /// Paginated view, optionally filtered by app, newest first.
    ///
    /// Sorts cheap `Arc` handles and only builds display rows for the
    /// requested page, so a poll costs O(n) pointer copies plus a partial
    /// selection instead of allocating a view of every connection.
    pub fn list(&self, app_id: Option<&str>, limit: usize, offset: usize) -> Vec<ConnectionView> {
        let mut entries: Vec<Arc<ConnectionEntry>> = self
            .inner
            .iter()
            .filter(|r| app_id.is_none_or(|id| r.app_id == id))
            .map(|r| r.value().clone())
            .collect();

        let newest_first = |a: &Arc<ConnectionEntry>, b: &Arc<ConnectionEntry>| {
            b.connected_at_ms.cmp(&a.connected_at_ms)
        };
        let wanted = offset.saturating_add(limit);
        if wanted < entries.len() {
            // Keep only the newest `wanted`, unordered, then sort just those.
            entries.select_nth_unstable_by(wanted, newest_first);
            entries.truncate(wanted);
        }
        entries.sort_unstable_by(newest_first);

        let now_ms = Utc::now().timestamp_millis();
        entries
            .into_iter()
            .skip(offset)
            .take(limit)
            .map(|e| ConnectionView {
                socket_id: e.socket_id.as_ref().to_string(),
                app_id: e.app_id.clone(),
                remote_ip: e.remote_ip.map(|ip| ip.to_string()),
                connected_at_ms: e.connected_at_ms,
                user_id: e.user_id(),
                age_secs: ((now_ms - e.connected_at_ms) / 1000).max(0),
                subscription_count: e.subscription_count.load(Ordering::Relaxed),
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(id: &str, app: &str, at: i64) -> ConnectionEntry {
        ConnectionEntry {
            socket_id: Arc::from(id),
            app_id: app.to_string(),
            remote_ip: None,
            connected_at_ms: at,
            subscription_count: AtomicUsize::new(0),
            user_id: Mutex::new(None),
            close: watch::channel(None).0,
        }
    }

    #[test]
    fn list_pages_newest_first() {
        let reg = ConnectionRegistry::new();
        for (i, at) in [30, 10, 50, 20, 40].into_iter().enumerate() {
            reg.insert(entry(&format!("s{i}"), "a", at));
        }
        reg.insert(entry("other", "b", 60));
        let ids = |rows: Vec<ConnectionView>| {
            rows.into_iter()
                .map(|r| r.connected_at_ms)
                .collect::<Vec<_>>()
        };
        assert_eq!(ids(reg.list(Some("a"), 2, 0)), vec![50, 40]);
        assert_eq!(ids(reg.list(Some("a"), 2, 2)), vec![30, 20]);
        assert_eq!(ids(reg.list(Some("a"), 10, 4)), vec![10]);
        assert_eq!(ids(reg.list(None, 2, 0)), vec![60, 50]);
        assert!(reg.list(Some("a"), 5, 99).is_empty());
    }
}

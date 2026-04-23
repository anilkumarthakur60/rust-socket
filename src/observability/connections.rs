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

    /// Paginated view, optionally filtered by app. Output is newest-first
    /// (most recently connected at the top — usually what you want).
    pub fn list(&self, app_id: Option<&str>, limit: usize, offset: usize) -> Vec<ConnectionView> {
        let now_ms = Utc::now().timestamp_millis();
        let mut rows: Vec<ConnectionView> = self
            .inner
            .iter()
            .filter(|r| match app_id {
                Some(id) => r.app_id == id,
                None => true,
            })
            .map(|r| ConnectionView {
                socket_id: r.socket_id.as_ref().to_string(),
                app_id: r.app_id.clone(),
                remote_ip: r.remote_ip.map(|ip| ip.to_string()),
                connected_at_ms: r.connected_at_ms,
                user_id: r.user_id(),
                age_secs: ((now_ms - r.connected_at_ms) / 1000).max(0),
                subscription_count: r.subscription_count.load(Ordering::Relaxed),
            })
            .collect();

        // Newest first.
        rows.sort_by_key(|r| std::cmp::Reverse(r.connected_at_ms));
        rows.into_iter().skip(offset).take(limit).collect()
    }
}

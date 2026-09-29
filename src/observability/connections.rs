//! Per-socket metadata registry.
//!
//! `ConnectionTracker` holds counts; this holds the *details* the dashboard's
//! "Active Connections" view needs: socket_id, app_id, IP, connect time,
//! current subscription count.
//!
//! At 1 M connections the registry holds ~150 MB of strings and atomics.
//! We accept that cost — operators expect the dashboard to show *who* is
//! connected, not just how many.
//!
//! It also indexes signed-in users (`pusher:signin`) for sending to or
//! terminating a user, and for Pusher watchlists: a socket's
//! `user_data.watchlist` names users whose coming online (first socket) and
//! going offline (last socket) it is told about with
//! `pusher_internal:watchlist_events`.

use crate::{
    connection::writer::CloseReason,
    protocol::{Frame, ServerEvent},
};
use chrono::Utc;
use dashmap::DashMap;
use serde::Serialize;
use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};
use tokio::sync::{mpsc, watch};

/// Most user ids a watchlist may hold, as on Pusher.
pub const MAX_WATCHLIST: usize = 100;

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
    /// The socket's own outgoing queue, for events meant for it alone. Weak,
    /// so the registry doesn't keep the socket's writer running.
    pub frames: mpsc::WeakSender<Frame>,
    /// User ids from `user_data.watchlist` at sign-in.
    pub watchlist: Mutex<Vec<String>>,
}

impl ConnectionEntry {
    pub fn close_with(&self, reason: CloseReason) {
        let _ = self.close.send(Some(reason));
    }

    /// Queue `frame` for this socket; `false` if it's gone or not keeping up.
    pub fn send(&self, frame: Frame) -> bool {
        self.frames
            .upgrade()
            .is_some_and(|tx| tx.try_send(frame).is_ok())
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
    /// Signed-in users and watchlists, under one lock so online / offline
    /// changes and their notifications happen in order.
    users: Arc<Mutex<Users>>,
}

#[derive(Default)]
struct Users {
    /// "app\0user" → sockets signed in as that user.
    sockets: HashMap<String, HashSet<Arc<str>>>,
    /// "app\0user" → sockets whose watchlist names that user.
    watchers: HashMap<String, HashSet<Arc<str>>>,
}

fn user_key(app_id: &str, user_id: &str) -> String {
    format!("{app_id}\x00{user_id}")
}

impl ConnectionRegistry {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(DashMap::with_shard_amount(64)),
            users: Arc::default(),
        }
    }

    pub fn insert(&self, entry: ConnectionEntry) -> Arc<ConnectionEntry> {
        let arc = Arc::new(entry);
        self.inner.insert(arc.socket_id.clone(), arc.clone());
        arc
    }

    /// Drop a closed socket, signing it out first.
    pub fn remove(&self, socket_id: &str) {
        // DashMap requires the key type, but `Arc<str>` keys can be looked up
        // with a borrow. Clone the entry out so no map lock is held below.
        let entry = self.inner.get(socket_id).map(|e| e.value().clone());
        if let Some(entry) = entry {
            if let Ok(mut users) = self.users.lock() {
                self.sign_out_locked(&mut users, &entry);
            }
        }
        self.inner.remove(socket_id);
    }

    /// The socket signed in as `user_id`, watching `watchlist`. Replaces an
    /// earlier sign-in of the same socket. If this is the user's first
    /// socket, its watchers are told it came online. Returns the `online`
    /// event listing the watched users already online, for this socket.
    pub fn sign_in(
        &self,
        entry: &ConnectionEntry,
        user_id: &str,
        watchlist: Vec<String>,
    ) -> Option<Frame> {
        let Ok(mut users) = self.users.lock() else {
            return None;
        };
        if entry.user_id().as_deref() == Some(user_id) {
            // Same user again: only the watchlist may have changed.
            Self::unwatch_locked(&mut users, entry);
        } else {
            self.sign_out_locked(&mut users, entry);
        }

        for watched in &watchlist {
            users
                .watchers
                .entry(user_key(&entry.app_id, watched))
                .or_default()
                .insert(entry.socket_id.clone());
        }
        let came_online = {
            let sockets = users
                .sockets
                .entry(user_key(&entry.app_id, user_id))
                .or_default();
            sockets.insert(entry.socket_id.clone()) && sockets.len() == 1
        };
        if came_online {
            self.notify_locked(&users, &entry.app_id, user_id, "online");
        }
        let online: Vec<String> = watchlist
            .iter()
            .filter(|w| users.sockets.contains_key(&user_key(&entry.app_id, w)))
            .cloned()
            .collect();

        if let Ok(mut slot) = entry.user_id.lock() {
            *slot = Some(user_id.to_string());
        }
        if let Ok(mut slot) = entry.watchlist.lock() {
            *slot = watchlist;
        }
        (!online.is_empty()).then(|| ServerEvent::watchlist_events("online", &online).to_frame())
    }

    /// Forget the socket's watchlist.
    fn unwatch_locked(users: &mut Users, entry: &ConnectionEntry) {
        let watchlist = entry
            .watchlist
            .lock()
            .map(|mut w| std::mem::take(&mut *w))
            .unwrap_or_default();
        for watched in watchlist {
            let key = user_key(&entry.app_id, &watched);
            if let Some(set) = users.watchers.get_mut(&key) {
                set.remove(&entry.socket_id);
                if set.is_empty() {
                    users.watchers.remove(&key);
                }
            }
        }
    }

    /// Sign the socket out; if it was its user's last socket, the user's
    /// watchers are told it went offline.
    fn sign_out_locked(&self, users: &mut Users, entry: &ConnectionEntry) {
        Self::unwatch_locked(users, entry);
        let Some(user_id) = entry.user_id.lock().ok().and_then(|mut u| u.take()) else {
            return;
        };
        let key = user_key(&entry.app_id, &user_id);
        if let Some(set) = users.sockets.get_mut(&key) {
            set.remove(&entry.socket_id);
            if set.is_empty() {
                users.sockets.remove(&key);
                self.notify_locked(users, &entry.app_id, &user_id, "offline");
            }
        }
    }

    /// Tell the sockets watching `user_id` that it came online / went offline.
    fn notify_locked(&self, users: &Users, app_id: &str, user_id: &str, name: &str) {
        let Some(watchers) = users.watchers.get(&user_key(app_id, user_id)) else {
            return;
        };
        let frame = ServerEvent::watchlist_events(name, &[user_id.to_string()]).to_frame();
        for socket in watchers {
            if let Some(entry) = self.inner.get(socket) {
                entry.send(frame.clone());
            }
        }
    }

    pub fn count(&self) -> usize {
        self.inner.len()
    }

    /// Live sockets of `app_id` signed in as `user_id`.
    pub fn for_user(&self, app_id: &str, user_id: &str) -> Vec<Arc<ConnectionEntry>> {
        let sockets: Vec<Arc<str>> = match self.users.lock() {
            Ok(users) => users
                .sockets
                .get(&user_key(app_id, user_id))
                .map(|s| s.iter().cloned().collect())
                .unwrap_or_default(),
            Err(_) => Vec::new(),
        };
        sockets
            .iter()
            .filter_map(|s| self.inner.get(s).map(|e| e.value().clone()))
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
            frames: mpsc::channel(1).0.downgrade(),
            watchlist: Mutex::new(Vec::new()),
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

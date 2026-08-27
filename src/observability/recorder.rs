//! Bounded in-memory ring buffers for recent events and errors.
//!
//! One shared ring of each for the fleet view, plus one per app, so a busy
//! app can't push a quiet app's history out (its own page and health status
//! would go blank). Entries are shared between the rings, not copied.
//!
//! Backed by `std::sync::Mutex<VecDeque>`; the critical sections are tiny
//! (push to a capped deque, drain a snapshot on read) so a fancier lock isn't
//! warranted. Entries are dropped from the oldest end when the cap is hit.

use chrono::Utc;
use dashmap::DashMap;
use serde::Serialize;
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

/// Cap on retained entries. ~1k events × ~250 bytes ≈ 250 KB; ~500 errors ×
/// ~150 bytes ≈ 75 KB — both negligible at 1M-connection scale.
pub const DEFAULT_MAX_EVENTS: usize = 1000;
pub const DEFAULT_MAX_ERRORS: usize = 500;
/// Per-app caps: at most ~80 KB per app beyond what the shared rings hold.
pub const MAX_APP_EVENTS: usize = 200;
pub const MAX_APP_ERRORS: usize = 200;

type Ring<T> = Mutex<VecDeque<Arc<T>>>;

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EventSource {
    /// Published via the Pusher REST API (`POST /apps/{id}/events`).
    Rest,
    /// Relayed `client-*` event from a WebSocket client.
    Client,
}

#[derive(Clone, Debug, Serialize)]
pub struct EventLogEntry {
    pub time_ms: i64,
    pub app_id: String,
    pub channel: String,
    pub event: String,
    /// Raw payload bytes — useful for spotting surprisingly large messages.
    pub size: usize,
    pub source: EventSource,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub socket_id: Option<String>,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    AuthFailure,
    RateLimit,
    MessageDropped,
    InvalidJson,
    PayloadTooLarge,
    AppLimitReached,
    GlobalLimitReached,
    WebhookFailed,
    WebhookOverflow,
    SubscribeFailed,
}

impl ErrorKind {
    pub fn label(&self) -> &'static str {
        match self {
            Self::AuthFailure => "auth_failure",
            Self::RateLimit => "rate_limit",
            Self::MessageDropped => "message_dropped",
            Self::InvalidJson => "invalid_json",
            Self::PayloadTooLarge => "payload_too_large",
            Self::AppLimitReached => "app_limit_reached",
            Self::GlobalLimitReached => "global_limit_reached",
            Self::WebhookFailed => "webhook_failed",
            Self::WebhookOverflow => "webhook_overflow",
            Self::SubscribeFailed => "subscribe_failed",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ErrorLogEntry {
    pub time_ms: i64,
    pub kind: ErrorKind,
    pub app_id: String,
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub socket_id: Option<String>,
}

pub struct Recorder {
    events: Ring<EventLogEntry>,
    errors: Ring<ErrorLogEntry>,
    app_events: DashMap<String, Ring<EventLogEntry>>,
    app_errors: DashMap<String, Ring<ErrorLogEntry>>,
    max_events: usize,
    max_errors: usize,
    /// Cumulative count of events ever recorded (for "you scrolled past N").
    pub events_seen: AtomicU64,
    pub errors_seen: AtomicU64,
}

impl Default for Recorder {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_EVENTS, DEFAULT_MAX_ERRORS)
    }
}

impl Recorder {
    pub fn new(max_events: usize, max_errors: usize) -> Self {
        Self {
            events: Mutex::new(VecDeque::with_capacity(max_events)),
            errors: Mutex::new(VecDeque::with_capacity(max_errors)),
            app_events: DashMap::new(),
            app_errors: DashMap::new(),
            max_events,
            max_errors,
            events_seen: AtomicU64::new(0),
            errors_seen: AtomicU64::new(0),
        }
    }

    pub fn record_event(
        &self,
        app_id: &str,
        channel: &str,
        event: &str,
        size: usize,
        source: EventSource,
        socket_id: Option<&str>,
    ) {
        let entry = Arc::new(EventLogEntry {
            time_ms: Utc::now().timestamp_millis(),
            app_id: app_id.to_string(),
            channel: channel.to_string(),
            event: event.to_string(),
            size,
            source,
            socket_id: socket_id.map(str::to_string),
        });
        push_app(&self.app_events, app_id, MAX_APP_EVENTS, entry.clone());
        push(&self.events, self.max_events, entry);
        self.events_seen.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_error(
        &self,
        kind: ErrorKind,
        app_id: &str,
        detail: impl Into<String>,
        channel: Option<&str>,
        socket_id: Option<&str>,
    ) {
        let entry = Arc::new(ErrorLogEntry {
            time_ms: Utc::now().timestamp_millis(),
            kind,
            app_id: app_id.to_string(),
            detail: detail.into(),
            channel: channel.map(str::to_string),
            socket_id: socket_id.map(str::to_string),
        });
        push_app(&self.app_errors, app_id, MAX_APP_ERRORS, entry.clone());
        push(&self.errors, self.max_errors, entry);
        self.errors_seen.fetch_add(1, Ordering::Relaxed);
    }

    /// Most recent `limit` events that pass `keep`, newest first. With an
    /// `app_id`, from that app's own history.
    pub fn events(
        &self,
        app_id: Option<&str>,
        limit: usize,
        keep: impl Fn(&EventLogEntry) -> bool,
    ) -> Vec<EventLogEntry> {
        match app_id {
            None => newest(&self.events, limit, keep),
            Some(id) => self
                .app_events
                .get(id)
                .map(|ring| newest(&ring, limit, keep))
                .unwrap_or_default(),
        }
    }

    /// Most recent `limit` errors that pass `keep`, newest first. With an
    /// `app_id`, from that app's own history.
    pub fn errors(
        &self,
        app_id: Option<&str>,
        limit: usize,
        keep: impl Fn(&ErrorLogEntry) -> bool,
    ) -> Vec<ErrorLogEntry> {
        match app_id {
            None => newest(&self.errors, limit, keep),
            Some(id) => self
                .app_errors
                .get(id)
                .map(|ring| newest(&ring, limit, keep))
                .unwrap_or_default(),
        }
    }

    /// Aggregated error counts by kind across the retained window.
    pub fn error_breakdown(&self) -> Vec<(ErrorKind, u64)> {
        let Ok(q) = self.errors.lock() else {
            return Vec::new();
        };
        let mut counts: std::collections::HashMap<ErrorKind, u64> =
            std::collections::HashMap::new();
        for e in q.iter() {
            *counts.entry(e.kind).or_insert(0) += 1;
        }
        let mut v: Vec<_> = counts.into_iter().collect();
        v.sort_by_key(|(_, n)| std::cmp::Reverse(*n));
        v
    }
}

fn push<T>(ring: &Ring<T>, cap: usize, entry: Arc<T>) {
    if let Ok(mut q) = ring.lock() {
        if q.len() >= cap {
            q.pop_front();
        }
        q.push_back(entry);
    }
}

fn push_app<T>(rings: &DashMap<String, Ring<T>>, app_id: &str, cap: usize, entry: Arc<T>) {
    if let Some(ring) = rings.get(app_id) {
        push(&ring, cap, entry);
        return;
    }
    let ring = rings
        .entry(app_id.to_string())
        .or_insert_with(|| Mutex::new(VecDeque::new()));
    push(&ring, cap, entry);
}

fn newest<T: Clone>(ring: &Ring<T>, limit: usize, keep: impl Fn(&T) -> bool) -> Vec<T> {
    match ring.lock() {
        Ok(q) => q
            .iter()
            .rev()
            .filter(|e| keep(e))
            .take(limit)
            .map(|e| T::clone(e))
            .collect(),
        Err(_) => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_busy_app_does_not_erase_a_quiet_apps_history() {
        let r = Recorder::new(10, 10);
        r.record_event("quiet", "news", "update", 2, EventSource::Rest, None);
        r.record_error(ErrorKind::AuthFailure, "quiet", "bad signature", None, None);
        for _ in 0..1000 {
            r.record_event("busy", "feed", "tick", 2, EventSource::Rest, None);
            r.record_error(ErrorKind::RateLimit, "busy", "limit", None, None);
        }
        // Gone from the shared rings, still in the app's own.
        assert!(r.events(None, 100, |e| e.app_id == "quiet").is_empty());
        assert_eq!(r.events(Some("quiet"), 100, |_| true).len(), 1);
        assert_eq!(
            r.errors(Some("quiet"), 100, |_| true)[0].kind,
            ErrorKind::AuthFailure
        );
        // Each app's ring is capped too.
        assert_eq!(
            r.events(Some("busy"), usize::MAX, |_| true).len(),
            MAX_APP_EVENTS
        );
        assert!(r.events(Some("unknown"), 100, |_| true).is_empty());
    }

    #[test]
    fn filters_scan_the_whole_ring() {
        let r = Recorder::new(100, 100);
        r.record_event("app", "rare", "e", 1, EventSource::Rest, None);
        for _ in 0..50 {
            r.record_event("app", "common", "e", 1, EventSource::Rest, None);
        }
        // Not just the newest `limit * N` entries: the old one is found.
        assert_eq!(r.events(Some("app"), 5, |e| e.channel == "rare").len(), 1);
        assert_eq!(r.events(None, 5, |e| e.channel == "rare").len(), 1);
    }
}

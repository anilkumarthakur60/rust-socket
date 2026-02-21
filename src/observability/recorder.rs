//! Bounded in-memory ring buffers for recent events and errors.
//!
//! Backed by `std::sync::Mutex<VecDeque>`; the critical sections are tiny
//! (push to a capped deque, drain a snapshot on read) so a fancier lock isn't
//! warranted. Entries are dropped from the oldest end when the cap is hit.

use chrono::Utc;
use serde::Serialize;
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
};

/// Cap on retained entries. ~1k events × ~250 bytes ≈ 250 KB; ~500 errors ×
/// ~150 bytes ≈ 75 KB — both negligible at 1M-connection scale.
pub const DEFAULT_MAX_EVENTS: usize = 1000;
pub const DEFAULT_MAX_ERRORS: usize = 500;

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EventSource {
    /// Published via the Pusher REST API (`POST /apps/{id}/events`).
    Rest,
    /// Relayed `client-*` event from a WebSocket client.
    Client,
    /// Cross-node fan-out from another instance via Redis.
    Redis,
}

#[derive(Clone, Debug, Serialize)]
pub struct EventLogEntry {
    pub time_ms:   i64,
    pub app_id:    String,
    pub channel:   String,
    pub event:     String,
    /// Raw payload bytes — useful for spotting surprisingly large messages.
    pub size:      usize,
    pub source:    EventSource,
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
            Self::AuthFailure        => "auth_failure",
            Self::RateLimit          => "rate_limit",
            Self::MessageDropped     => "message_dropped",
            Self::InvalidJson        => "invalid_json",
            Self::PayloadTooLarge    => "payload_too_large",
            Self::AppLimitReached    => "app_limit_reached",
            Self::GlobalLimitReached => "global_limit_reached",
            Self::WebhookFailed      => "webhook_failed",
            Self::WebhookOverflow    => "webhook_overflow",
            Self::SubscribeFailed    => "subscribe_failed",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ErrorLogEntry {
    pub time_ms: i64,
    pub kind:    ErrorKind,
    pub app_id:  String,
    pub detail:  String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub socket_id: Option<String>,
}

pub struct Recorder {
    events:        Mutex<VecDeque<EventLogEntry>>,
    errors:        Mutex<VecDeque<ErrorLogEntry>>,
    max_events:    usize,
    max_errors:    usize,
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
            events:      Mutex::new(VecDeque::with_capacity(max_events)),
            errors:      Mutex::new(VecDeque::with_capacity(max_errors)),
            max_events,
            max_errors,
            events_seen: AtomicU64::new(0),
            errors_seen: AtomicU64::new(0),
        }
    }

    pub fn record_event(
        &self,
        app_id:    &str,
        channel:   &str,
        event:     &str,
        size:      usize,
        source:    EventSource,
        socket_id: Option<&str>,
    ) {
        let entry = EventLogEntry {
            time_ms:  Utc::now().timestamp_millis(),
            app_id:   app_id.to_string(),
            channel:  channel.to_string(),
            event:    event.to_string(),
            size,
            source,
            socket_id: socket_id.map(str::to_string),
        };
        if let Ok(mut q) = self.events.lock() {
            if q.len() >= self.max_events {
                q.pop_front();
            }
            q.push_back(entry);
        }
        self.events_seen.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_error(
        &self,
        kind:      ErrorKind,
        app_id:    &str,
        detail:    impl Into<String>,
        channel:   Option<&str>,
        socket_id: Option<&str>,
    ) {
        let entry = ErrorLogEntry {
            time_ms:  Utc::now().timestamp_millis(),
            kind,
            app_id:   app_id.to_string(),
            detail:   detail.into(),
            channel:  channel.map(str::to_string),
            socket_id: socket_id.map(str::to_string),
        };
        if let Ok(mut q) = self.errors.lock() {
            if q.len() >= self.max_errors {
                q.pop_front();
            }
            q.push_back(entry);
        }
        self.errors_seen.fetch_add(1, Ordering::Relaxed);
    }

    /// Most recent `limit` events, newest first.
    pub fn recent_events(&self, limit: usize) -> Vec<EventLogEntry> {
        match self.events.lock() {
            Ok(q) => q.iter().rev().take(limit).cloned().collect(),
            Err(_) => Vec::new(),
        }
    }

    /// Most recent `limit` errors, newest first. Optional kind filter so the
    /// dashboard can show one category at a time.
    pub fn recent_errors(&self, limit: usize, kind: Option<ErrorKind>) -> Vec<ErrorLogEntry> {
        match self.errors.lock() {
            Ok(q) => q
                .iter()
                .rev()
                .filter(|e| kind.map_or(true, |k| e.kind == k))
                .take(limit)
                .cloned()
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    /// Aggregated error counts by kind across the retained window.
    pub fn error_breakdown(&self) -> Vec<(ErrorKind, u64)> {
        let Ok(q) = self.errors.lock() else { return Vec::new() };
        let mut counts: std::collections::HashMap<ErrorKind, u64> =
            std::collections::HashMap::new();
        for e in q.iter() {
            *counts.entry(e.kind).or_insert(0) += 1;
        }
        let mut v: Vec<_> = counts.into_iter().collect();
        v.sort_by(|a, b| b.1.cmp(&a.1));
        v
    }
}

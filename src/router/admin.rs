use crate::{
    app::AppPatch,
    channel::TopBy,
    config::{AppConfig, WebhookConfig},
    crypto::{constant_time_eq, sign_channel_auth},
    metrics,
    observability::{ErrorKind, ThroughputWindow},
    protocol::{ChannelType, ChannelMessage},
    router::state::AppState,
};
use axum::{
    extract::{Path, Query, Request, State},
    http::StatusCode,
    middleware::Next,
    response::{
        sse::{Event, KeepAlive, Sse},
        Html, IntoResponse, Response,
    },
    Json,
};
use chrono::Utc;
use once_cell::sync::Lazy;
use prometheus::proto::MetricFamily;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{convert::Infallible, sync::Arc, time::Instant};
use tokio::time::{interval, Duration};
use tokio_stream::{wrappers::IntervalStream, StreamExt};

/// Process startup time. Forced from `server::build` so the uptime reading
/// is accurate to within microseconds of the actual server start.
static START_TIME: Lazy<Instant> = Lazy::new(Instant::now);

/// Force `START_TIME` to be evaluated now. Call once during server startup.
pub fn init() {
    Lazy::force(&START_TIME);
}

// ── Dashboard HTML (embedded at compile time) ─────────────────────────────────

static DASHBOARD_HTML: &str = include_str!("dashboard.html");

pub async fn dashboard_page() -> Html<&'static str> {
    Html(DASHBOARD_HTML)
}

// ── Auth middleware ───────────────────────────────────────────────────────────

/// Tower middleware that enforces the admin key on all `/dashboard/api/*` routes.
/// The key may be passed via:
///   - `X-Admin-Key: <key>` header  (API calls)
///   - `?key=<key>` query parameter  (SSE stream — EventSource can't set headers)
pub async fn require_admin_key(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    if let Some(ref required) = state.config.admin.key {
        let from_header = req
            .headers()
            .get("x-admin-key")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");

        let from_query = req
            .uri()
            .query()
            .and_then(|q| {
                q.split('&').find_map(|p| {
                    let mut kv = p.splitn(2, '=');
                    (kv.next() == Some("key")).then(|| kv.next().unwrap_or(""))
                })
            })
            .unwrap_or("");

        let provided = if !from_header.is_empty() { from_header } else { from_query };

        if !constant_time_eq(provided.as_bytes(), required.as_bytes()) {
            return (
                StatusCode::UNAUTHORIZED,
                [("content-type", "application/json")],
                r#"{"error":"Invalid or missing admin key"}"#,
            )
                .into_response();
        }
    }
    next.run(req).await
}

// ── Response types ────────────────────────────────────────────────────────────

#[derive(Serialize)]
pub struct AppSummary {
    pub id:                     String,
    pub name:                   String,
    pub key:                    String,
    pub enabled:                bool,
    pub enable_client_messages: bool,
    pub max_connections:        usize,
    pub connections:            usize,
    pub channels:               usize,
    pub webhooks:               Vec<WebhookConfig>,
}

#[derive(Serialize)]
pub struct ChannelSummary {
    pub name:         String,
    pub channel_type: &'static str,
    pub subscribers:  usize,
    pub user_count:   Option<usize>,
}

#[derive(Serialize, Clone)]
pub struct MetricsSnapshot {
    pub timestamp:           String,
    pub total_connections:   usize,
    pub total_channels:      usize,
    pub apps:                Vec<AppSnap>,
    pub counters:            Counters,
}

#[derive(Serialize, Clone)]
pub struct AppSnap {
    pub id:          String,
    pub connections: usize,
    pub channels:    usize,
    pub enabled:     bool,
}

#[derive(Serialize, Clone)]
pub struct Counters {
    pub messages_published:    f64,
    pub messages_delivered:    f64,
    pub messages_dropped:      f64,
    pub auth_failures:         f64,
    pub rate_limit_hits:       f64,
    pub connections_rejected:  f64,
    pub connections_shed:      f64,
    pub webhook_success:       f64,
    pub webhook_failed:        f64,
    pub webhook_overflows:     f64,
}

// ── GET /dashboard/api/overview ───────────────────────────────────────────────

pub async fn overview(State(state): State<Arc<AppState>>) -> Json<Value> {
    let snapshot = build_snapshot(&state);
    Json(json!(snapshot))
}

// ── GET /dashboard/api/apps ───────────────────────────────────────────────────

pub async fn list_apps(State(state): State<Arc<AppState>>) -> Json<Value> {
    let apps: Vec<AppSummary> = state
        .apps
        .all_apps()
        .into_iter()
        .map(|app| AppSummary {
            connections:            state.connections.count(&app.id),
            channels:               state.channels.app_channels(&app.id).len(),
            id:                     app.id,
            name:                   app.name,
            key:                    app.key,
            enabled:                app.enabled,
            enable_client_messages: app.enable_client_messages,
            max_connections:        app.max_connections,
            webhooks:               app.webhooks,
        })
        .collect();

    Json(json!({ "apps": apps }))
}

// ── GET /dashboard/api/apps/{id}/channels ─────────────────────────────────────

pub async fn list_channels(
    Path(app_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if state.apps.get_by_id(&app_id).is_none() {
        return (StatusCode::NOT_FOUND, Json(json!({"error": "App not found"}))).into_response();
    }

    let channels: Vec<ChannelSummary> = state
        .channels
        .app_channels(&app_id)
        .into_iter()
        .map(|name| {
            let info = state.channels.channel_info(&app_id, &name);
            let ch_type = ChannelType::from_name(&name);
            ChannelSummary {
                user_count: if ch_type == ChannelType::Presence {
                    Some(info.presence.map(|p| p.len()).unwrap_or(0))
                } else {
                    None
                },
                channel_type: ch_type.label(),
                subscribers: info.subscriber_count,
                name,
            }
        })
        .collect();

    Json(json!({ "channels": channels })).into_response()
}

// ── PATCH /dashboard/api/apps/{id} ────────────────────────────────────────────

#[derive(Deserialize)]
pub struct AppUpdateRequest {
    pub enabled:               Option<bool>,
    pub max_connections:       Option<usize>,
    pub enable_client_messages: Option<bool>,
    pub webhooks:              Option<Vec<WebhookConfig>>,
}

pub async fn update_app(
    Path(app_id): Path<String>,
    State(state): State<Arc<AppState>>,
    Json(body): Json<AppUpdateRequest>,
) -> impl IntoResponse {
    let patch = AppPatch {
        enabled:               body.enabled,
        max_connections:       body.max_connections,
        enable_client_messages: body.enable_client_messages,
        webhooks:              body.webhooks,
    };

    if state.apps.update_app(&app_id, patch) {
        let updated = state.apps.get_by_id(&app_id).unwrap();
        Json(json!({
            "id":                     updated.id,
            "enabled":                updated.enabled,
            "max_connections":        updated.max_connections,
            "enable_client_messages": updated.enable_client_messages,
            "webhooks":               updated.webhooks,
        }))
        .into_response()
    } else {
        (StatusCode::NOT_FOUND, Json(json!({"error": "App not found"}))).into_response()
    }
}

// ── POST /dashboard/api/apps ──────────────────────────────────────────────────

#[derive(Deserialize)]
pub struct CreateAppRequest {
    pub id:                     String,
    pub key:                    String,
    pub secret:                 String,
    pub name:                   String,
    #[serde(default)]
    pub max_connections:        Option<usize>,
    #[serde(default)]
    pub enable_client_messages: Option<bool>,
    #[serde(default)]
    pub enabled:                Option<bool>,
    #[serde(default)]
    pub webhooks:               Option<Vec<WebhookConfig>>,
}

pub async fn create_app(
    State(state): State<Arc<AppState>>,
    Json(body): Json<CreateAppRequest>,
) -> impl IntoResponse {
    if body.id.is_empty() || body.key.is_empty() || body.secret.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "id, key, and secret are required"})),
        )
            .into_response();
    }

    let app = AppConfig {
        id:                     body.id,
        key:                    body.key,
        secret:                 body.secret,
        name:                   body.name,
        max_connections:        body.max_connections.unwrap_or(10_000),
        enable_client_messages: body.enable_client_messages.unwrap_or(true),
        enabled:                body.enabled.unwrap_or(true),
        webhooks:               body.webhooks.unwrap_or_default(),
    };

    if state.apps.insert_app(app.clone()) {
        Json(json!({
            "id":  app.id,
            "key": app.key,
            "name": app.name,
        }))
        .into_response()
    } else {
        (
            StatusCode::CONFLICT,
            Json(json!({"error": "App id or key already exists"})),
        )
            .into_response()
    }
}

// ── DELETE /dashboard/api/apps/{id} ──────────────────────────────────────────

pub async fn delete_app(
    Path(app_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if state.apps.remove_app(&app_id) {
        // Existing connections for this app keep running until they
        // disconnect naturally — new upgrades and REST publishes return 404
        // immediately because the app is no longer in the registry.
        Json(json!({
            "removed":   app_id,
            "remaining_connections": state.connections.count(&app_id),
            "note":      "existing connections continue until they close",
        }))
        .into_response()
    } else {
        (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "App not found"})),
        )
            .into_response()
    }
}

// ── POST /dashboard/api/sign ──────────────────────────────────────────────────
//
// Server-side helper used by the in-dashboard Debug Console. Signs a
// private/presence channel auth token using the app's secret without ever
// exposing the secret to the browser. The endpoint sits behind admin auth.

#[derive(Deserialize)]
pub struct SignRequest {
    pub app_id:       String,
    pub socket_id:    String,
    pub channel:      String,
    #[serde(default)]
    pub channel_data: Option<String>,
}

pub async fn sign_handler(
    State(state): State<Arc<AppState>>,
    Json(body): Json<SignRequest>,
) -> impl IntoResponse {
    let Some(app) = state.apps.get_by_id(&body.app_id) else {
        return (StatusCode::NOT_FOUND, Json(json!({"error": "App not found"}))).into_response();
    };

    if !ChannelType::from_name(&body.channel).requires_auth() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "Channel does not require auth"})),
        )
            .into_response();
    }

    let sig = sign_channel_auth(
        &app.secret,
        &body.socket_id,
        &body.channel,
        body.channel_data.as_deref(),
    );

    Json(json!({
        "auth": format!("{}:{}", app.key, sig),
        "channel_data": body.channel_data,
    }))
    .into_response()
}

// ── POST /dashboard/api/publish ──────────────────────────────────────────────
//
// Direct broadcast that bypasses the public REST API's HMAC signing dance —
// this endpoint is already gated by the admin key, so we trust the caller.
// Useful for the Debug Console; equivalent to a server-side library call.

#[derive(Deserialize)]
pub struct PublishRequest {
    pub app_id:    String,
    pub channel:   String,
    pub event:     String,
    pub data:      Value,
    #[serde(default)]
    pub socket_id: Option<String>,
}

pub async fn publish_handler(
    State(state): State<Arc<AppState>>,
    Json(body): Json<PublishRequest>,
) -> impl IntoResponse {
    if state.apps.get_by_id(&body.app_id).is_none() {
        return (StatusCode::NOT_FOUND, Json(json!({"error": "App not found"}))).into_response();
    }

    // Pusher event payload always uses the `data` field as a *string* — that's
    // a long-standing protocol quirk preserved for SDK compatibility.
    let data_str = match &body.data {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };

    let payload_str = json!({
        "event":   body.event,
        "channel": body.channel,
        "data":    data_str,
    })
    .to_string();
    let payload: Arc<str> = Arc::from(payload_str.as_str());

    let ch_type = ChannelType::from_name(&body.channel);
    let msg = match body.socket_id.as_deref() {
        Some(sid) => ChannelMessage::excluding(payload, Arc::from(sid)),
        None      => ChannelMessage::new(payload),
    };
    let delivered = state.channels.publish(&body.app_id, &body.channel, msg);

    metrics::MESSAGES_PUBLISHED
        .with_label_values(&[&body.app_id, ch_type.label()])
        .inc();

    Json(json!({ "ok": true, "delivered": delivered })).into_response()
}

// ── GET /dashboard/api/process ───────────────────────────────────────────────

pub async fn process_info(State(state): State<Arc<AppState>>) -> Json<Value> {
    let uptime_secs = START_TIME.elapsed().as_secs();
    let snap = state.process.sample();
    Json(json!({
        "version":               env!("CARGO_PKG_VERSION"),
        "uptime_secs":           uptime_secs,
        "uptime_human":          humanize_secs(uptime_secs),
        "worker_threads":        state.config.worker_threads(),
        "redis_enabled":         state.config.redis.enabled,
        "max_total_connections": state.config.max_total_connections,
        "shutdown_grace_secs":   state.config.shutdown_grace_period_secs,
        "global_max":            state.connections.global_max(),
        "shutting_down":         *state.shutdown.borrow(),
        "pid":                   snap.pid,
        "cpu_percent":           snap.cpu_percent,
        "rss_mb":                snap.rss_mb,
        "fd_count":              snap.fd_count,
    }))
}

// ── GET /dashboard/api/recent-events ─────────────────────────────────────────

#[derive(Deserialize)]
pub struct RecentEventsQuery {
    /// Cap on the number of returned entries (max 1000).
    #[serde(default = "default_event_limit")]
    pub limit:  usize,
    /// Filter to a single app.
    pub app_id: Option<String>,
    /// Filter to a single channel.
    pub channel: Option<String>,
}
fn default_event_limit() -> usize { 100 }

pub async fn recent_events(
    Query(q): Query<RecentEventsQuery>,
    State(state): State<Arc<AppState>>,
) -> Json<Value> {
    let limit = q.limit.min(1000);
    let mut events = state.recorder.recent_events(limit * 4); // over-fetch for filters
    if let Some(app) = &q.app_id {
        events.retain(|e| &e.app_id == app);
    }
    if let Some(ch) = &q.channel {
        events.retain(|e| &e.channel == ch);
    }
    events.truncate(limit);
    Json(json!({
        "events":      events,
        "events_seen": state.recorder.events_seen.load(std::sync::atomic::Ordering::Relaxed),
    }))
}

// ── GET /dashboard/api/recent-errors ─────────────────────────────────────────

#[derive(Deserialize)]
pub struct RecentErrorsQuery {
    #[serde(default = "default_error_limit")]
    pub limit:  usize,
    pub app_id: Option<String>,
    pub kind:   Option<String>,
}
fn default_error_limit() -> usize { 100 }

pub async fn recent_errors(
    Query(q): Query<RecentErrorsQuery>,
    State(state): State<Arc<AppState>>,
) -> Json<Value> {
    let limit = q.limit.min(500);
    let kind_filter = q.kind.as_deref().and_then(parse_error_kind);
    let mut errors = state.recorder.recent_errors(limit * 4, kind_filter);
    if let Some(app) = &q.app_id {
        errors.retain(|e| &e.app_id == app);
    }
    errors.truncate(limit);
    let breakdown: Vec<_> = state
        .recorder
        .error_breakdown()
        .into_iter()
        .map(|(k, n)| json!({ "kind": k.label(), "count": n }))
        .collect();
    Json(json!({
        "errors":      errors,
        "breakdown":   breakdown,
        "errors_seen": state.recorder.errors_seen.load(std::sync::atomic::Ordering::Relaxed),
    }))
}

fn parse_error_kind(s: &str) -> Option<ErrorKind> {
    match s {
        "auth_failure"         => Some(ErrorKind::AuthFailure),
        "rate_limit"           => Some(ErrorKind::RateLimit),
        "message_dropped"      => Some(ErrorKind::MessageDropped),
        "invalid_json"         => Some(ErrorKind::InvalidJson),
        "payload_too_large"    => Some(ErrorKind::PayloadTooLarge),
        "app_limit_reached"    => Some(ErrorKind::AppLimitReached),
        "global_limit_reached" => Some(ErrorKind::GlobalLimitReached),
        "webhook_failed"       => Some(ErrorKind::WebhookFailed),
        "webhook_overflow"     => Some(ErrorKind::WebhookOverflow),
        "subscribe_failed"     => Some(ErrorKind::SubscribeFailed),
        _ => None,
    }
}

// ── GET /dashboard/api/top-channels ──────────────────────────────────────────

#[derive(Deserialize)]
pub struct TopChannelsQuery {
    #[serde(default = "default_top_limit")]
    pub limit:  usize,
    pub app_id: Option<String>,
    /// "subs" (default) or "activity".
    #[serde(default = "default_top_by")]
    pub by:     String,
}
fn default_top_limit() -> usize { 20 }
fn default_top_by()    -> String { "subs".into() }

pub async fn top_channels(
    Query(q): Query<TopChannelsQuery>,
    State(state): State<Arc<AppState>>,
) -> Json<Value> {
    let by = match q.by.as_str() {
        "activity" | "messages" => TopBy::Activity,
        _ => TopBy::Subscribers,
    };
    let rows = state.channels.top_channels(q.app_id.as_deref(), q.limit.min(200), by);
    Json(json!({ "channels": rows }))
}

// ── GET /dashboard/api/connections ───────────────────────────────────────────

#[derive(Deserialize)]
pub struct ConnectionsQuery {
    #[serde(default = "default_conn_limit")]
    pub limit:  usize,
    #[serde(default)]
    pub offset: usize,
    pub app_id: Option<String>,
}
fn default_conn_limit() -> usize { 50 }

pub async fn connections(
    Query(q): Query<ConnectionsQuery>,
    State(state): State<Arc<AppState>>,
) -> Json<Value> {
    let limit = q.limit.min(500);
    let rows = state.conn_registry.list(q.app_id.as_deref(), limit, q.offset);
    Json(json!({
        "connections": rows,
        "total":       state.conn_registry.count(),
    }))
}

// ── GET /dashboard/api/throughput ────────────────────────────────────────────

#[derive(Deserialize)]
pub struct ThroughputQuery {
    /// "1m" (default) | "1h" | "24h"
    #[serde(default = "default_window")]
    pub window: String,
}
fn default_window() -> String { "1m".into() }

pub async fn throughput(
    Query(q): Query<ThroughputQuery>,
    State(state): State<Arc<AppState>>,
) -> Json<Value> {
    let window = ThroughputWindow::from_str(&q.window).unwrap_or(ThroughputWindow::Sec);
    let buckets = state.throughput.snapshot(window);
    Json(json!({
        "window":  q.window,
        "buckets": buckets,
    }))
}

fn humanize_secs(s: u64) -> String {
    let d = s / 86_400;
    let h = (s % 86_400) / 3_600;
    let m = (s % 3_600) / 60;
    let sec = s % 60;
    if d > 0 { format!("{d}d {h}h {m}m") }
    else if h > 0 { format!("{h}h {m}m") }
    else if m > 0 { format!("{m}m {sec}s") }
    else { format!("{sec}s") }
}

// ── GET /dashboard/api/stream (SSE) ──────────────────────────────────────────

pub async fn metrics_stream(
    State(state): State<Arc<AppState>>,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let stream = IntervalStream::new(interval(Duration::from_secs(1))).map(move |_| {
        let snapshot = build_snapshot(&state);
        let data = serde_json::to_string(&snapshot).unwrap_or_default();
        Ok::<_, Infallible>(Event::default().event("metrics").data(data))
    });

    Sse::new(stream).keep_alive(KeepAlive::default())
}

// ── Snapshot builder ──────────────────────────────────────────────────────────

fn build_snapshot(state: &AppState) -> MetricsSnapshot {
    let families = prometheus::gather();

    let apps: Vec<AppSnap> = state
        .apps
        .all_apps()
        .into_iter()
        .map(|app| AppSnap {
            connections: state.connections.count(&app.id),
            channels:    state.channels.app_channels(&app.id).len(),
            enabled:     app.enabled,
            id:          app.id,
        })
        .collect();

    let total_connections = state.connections.total();
    let total_channels: usize = apps.iter().map(|a| a.channels).sum();

    MetricsSnapshot {
        timestamp:         Utc::now().to_rfc3339(),
        total_connections,
        total_channels,
        apps,
        counters: Counters {
            messages_published:   metric_sum(&families, "pusher_messages_published_total"),
            messages_delivered:   metric_sum(&families, "pusher_messages_delivered_total"),
            messages_dropped:     metric_sum(&families, "pusher_messages_dropped_total"),
            auth_failures:        metric_sum(&families, "pusher_auth_failures_total"),
            rate_limit_hits:      metric_sum(&families, "pusher_rate_limit_hits_total"),
            connections_rejected: metric_sum(&families, "pusher_connections_rejected_total"),
            connections_shed:     metric_sum(&families, "pusher_connections_shed_total"),
            webhook_success:      metric_sum_label(&families, "pusher_webhook_deliveries_total", "status", "success"),
            webhook_failed:       metric_sum_label(&families, "pusher_webhook_deliveries_total", "status", "failed"),
            webhook_overflows:    metric_sum(&families, "pusher_webhook_queue_overflows_total"),
        },
    }
}

fn metric_sum(families: &[MetricFamily], name: &str) -> f64 {
    families
        .iter()
        .filter(|f| f.get_name() == name)
        .flat_map(|f| f.get_metric())
        .map(metric_value)
        .sum()
}

fn metric_sum_label(families: &[MetricFamily], name: &str, label: &str, value: &str) -> f64 {
    families
        .iter()
        .filter(|f| f.get_name() == name)
        .flat_map(|f| f.get_metric())
        .filter(|m| {
            m.get_label()
                .iter()
                .any(|l| l.get_name() == label && l.get_value() == value)
        })
        .map(metric_value)
        .sum()
}

fn metric_value(m: &prometheus::proto::Metric) -> f64 {
    if m.has_counter() { m.get_counter().get_value() }
    else if m.has_gauge() { m.get_gauge().get_value() }
    else { 0.0 }
}

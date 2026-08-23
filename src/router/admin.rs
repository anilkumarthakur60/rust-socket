use crate::{
    channel::TopBy,
    config::WebhookConfig,
    crypto::constant_time_eq,
    observability::{ErrorKind, ThroughputWindow},
    protocol::ChannelType,
    router::state::AppState,
};
use axum::{
    extract::{Path, Query, Request, State},
    http::{header, HeaderMap, HeaderName, StatusCode},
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
static DASHBOARD_APP_HTML: &str = include_str!("dashboard_app.html");

/// Third-party scripts, vendored and pinned (see `assets/LICENSES.md`), so
/// the dashboard runs no code from a CDN and works without internet access.
static ALPINE_JS: &[u8] = include_bytes!("assets/alpine-3.17.4.min.js");
static CHART_JS: &[u8] = include_bytes!("assets/chart-4.4.2.umd.js");

/// `GET /dashboard/assets/{file}` — the vendored scripts. Versioned file
/// names, so they can be cached forever.
pub async fn dashboard_asset(Path(file): Path<String>) -> Response {
    let body = match file.as_str() {
        "alpine-3.17.4.min.js" => ALPINE_JS,
        "chart-4.4.2.umd.js" => CHART_JS,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };
    (
        [
            (header::CONTENT_TYPE, "text/javascript; charset=utf-8"),
            (header::CACHE_CONTROL, "public, max-age=31536000, immutable"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        body,
    )
        .into_response()
}

/// Security headers for the dashboard pages. The CSP allows scripts only
/// from this server (Alpine needs `unsafe-eval` for its inline expressions),
/// and network access only back to it (including the Debug Console's
/// WebSocket), so even a tampered script couldn't send the admin key
/// elsewhere. `frame-ancestors 'none'` stops clickjacking.
fn page_headers(headers: &HeaderMap) -> [(HeaderName, String); 4] {
    let host = headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .filter(|h| {
            h.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-.:[]".contains(&b))
        });
    let ws = host
        .map(|h| format!(" ws://{h} wss://{h}"))
        .unwrap_or_default();
    [
        (
            header::CONTENT_SECURITY_POLICY,
            format!(
                "default-src 'none'; script-src 'self' 'unsafe-inline' 'unsafe-eval'; \
                 style-src 'self' 'unsafe-inline'; img-src 'self' data:; \
                 connect-src 'self'{ws}; base-uri 'none'; form-action 'none'; \
                 frame-ancestors 'none'"
            ),
        ),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff".into()),
        (header::REFERRER_POLICY, "no-referrer".into()),
        (header::X_FRAME_OPTIONS, "DENY".into()),
    ]
}

pub async fn dashboard_page(headers: HeaderMap) -> Response {
    (page_headers(&headers), Html(DASHBOARD_HTML)).into_response()
}

/// `GET /dashboard/apps/{id}` — dedicated single-tenant view. Self-contained
/// HTML that calls only `/dashboard/api/apps/{id}/*` endpoints, so it works
/// equally well with the global `admin.key` or just that app's `viewer_key`.
///
/// The id is injected into the page as `window.APP_ID = "..."`. We unicode-
/// escape `<`, `>`, `&`, and `/` on top of the standard JSON escape so a
/// malicious id like `</script><img onerror=...>` cannot break out of the
/// `<script>` block — `serde_json` alone doesn't escape `<`/`>` because they
/// aren't JSON metacharacters, but `</script>` inside the value would
/// terminate the parent script tag in the HTML parser.
///
/// Whether the app actually exists is *not* checked here — the per-app HTML
/// itself handles 401/404 cleanly. That keeps this handler stateless and lets
/// an app owner bookmark their URL even before the operator has merged the
/// `apps.d/` file (they'll see a graceful auth gate, not a server error).
pub async fn dashboard_app_page(Path(app_id): Path<String>, headers: HeaderMap) -> Response {
    let id_json = js_string_literal(&app_id);
    let html = DASHBOARD_APP_HTML.replacen(
        "<script>",
        &format!("<script>window.APP_ID = {id_json};</script>\n<script>"),
        1,
    );
    (page_headers(&headers), Html(html)).into_response()
}

/// Render `s` as a safe JavaScript string literal (including the surrounding
/// quotes) suitable for embedding inside an HTML `<script>` block. On top of
/// JSON escaping, also escape `<`, `>`, `&`, and `/` as `\uXXXX` so the HTML
/// parser cannot find `</script>` inside the value.
fn js_string_literal(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '<' | '>' | '&' | '/' | '\u{2028}' | '\u{2029}' => {
                out.push_str(&format!("\\u{:04x}", ch as u32));
            }
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

#[cfg(test)]
mod js_literal_tests {
    use super::js_string_literal;
    #[test]
    fn plain() {
        assert_eq!(js_string_literal("github-app"), r#""github-app""#);
    }
    #[test]
    fn breakout_attempt() {
        // Most important case: a literal `</script>` must not survive into
        // the output as raw HTML — otherwise injection escapes the script tag.
        let out = js_string_literal("</script><img onerror=alert(1)>");
        assert!(
            !out.contains("</script>"),
            "raw </script> leaked into output: {out}"
        );
        assert!(!out.contains("<img"));
    }
    #[test]
    fn quote_and_backslash() {
        assert_eq!(js_string_literal(r#"a"b\c"#), r#""a\"b\\c""#);
    }
    #[test]
    fn line_separators() {
        // U+2028 / U+2029 are valid JSON but terminate JS string literals,
        // so they must be \u-escaped on the wire as the literal 6 chars
        // `\`, `u`, `2`, `0`, `2`, `8` — NOT the raw character.
        let out = js_string_literal("a\u{2028}b");
        assert_eq!(out, "\"a\\u2028b\"");
        assert!(!out.contains('\u{2028}'));
    }
}

// ── Auth middleware ───────────────────────────────────────────────────────────

/// Tower middleware that enforces auth on `/dashboard/api/*` routes.
///
/// Two credentials are accepted:
///   1. The global `admin.key` — full read access to every endpoint.
///   2. A per-app `viewer_key` (declared inside an app's config file) — read
///      access scoped to `/dashboard/api/apps/{id}/*` for *that* app's id.
///
/// The key is passed in the `X-Admin-Key` header only — never in the URL,
/// where reverse proxies and browsers would log it. (The dashboard reads the
/// live stream with `fetch()`, which can set headers.)
pub async fn require_admin_key(
    State(state): State<Arc<AppState>>,
    req: Request,
    next: Next,
) -> Response {
    // Config validation guarantees a key when the dashboard is enabled; if it
    // is somehow missing, fail closed rather than serving unauthenticated.
    let provided = extract_provided_key(&req);
    if let Some(ref required) = state.config.admin.key {
        if !required.is_empty() && constant_time_eq(provided.as_bytes(), required.as_bytes()) {
            return next.run(req).await;
        }
    }

    // Fall back to per-app viewer_key if the path scopes to one app.
    if let Some(app_id) = extract_path_app_id(&req) {
        if let Some(app) = state.apps.get_by_id(&app_id) {
            if let Some(ref vk) = app.viewer_key {
                if !vk.is_empty() && constant_time_eq(provided.as_bytes(), vk.as_bytes()) {
                    return next.run(req).await;
                }
            }
        }
    }

    (
        StatusCode::UNAUTHORIZED,
        [("content-type", "application/json")],
        r#"{"error":"Invalid or missing admin key"}"#,
    )
        .into_response()
}

fn extract_provided_key(req: &Request) -> &str {
    req.headers()
        .get("x-admin-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

/// Pull the `{id}` segment from a per-app dashboard URL. Returns None for any
/// global path so a per-app viewer_key cannot reach endpoints like `/overview`
/// or `/apps` (the bare collection).
///
/// Accepts both forms because middleware can fire before or after axum's
/// nest-prefix rewrite depending on where it sits in the layer stack:
///   `/dashboard/api/apps/{id}` (pre-strip) or `/apps/{id}` (post-strip).
fn extract_path_app_id(req: &Request) -> Option<String> {
    let path = req.uri().path();
    let rest = path
        .strip_prefix("/dashboard/api/apps/")
        .or_else(|| path.strip_prefix("/apps/"))?;
    let id = rest.split('/').next()?;
    if id.is_empty() {
        None
    } else {
        Some(id.to_string())
    }
}

// ── Response types ────────────────────────────────────────────────────────────

#[derive(Serialize)]
pub struct AppSummary {
    pub id: String,
    pub name: String,
    pub key: String,
    pub enabled: bool,
    pub enable_client_messages: bool,
    pub max_connections: usize,
    pub connections: usize,
    pub channels: usize,
    pub webhooks: Vec<WebhookSummary>,
}

/// A webhook as the dashboard sees it: never the signing secret.
#[derive(Serialize)]
pub struct WebhookSummary {
    pub url: String,
    pub event_types: Vec<String>,
    pub secret_set: bool,
}

impl From<&WebhookConfig> for WebhookSummary {
    fn from(w: &WebhookConfig) -> Self {
        Self {
            url: w.url.clone(),
            event_types: w.event_types.clone(),
            secret_set: w.secret.is_some(),
        }
    }
}

#[derive(Serialize)]
pub struct ChannelSummary {
    pub name: String,
    pub channel_type: &'static str,
    pub subscribers: usize,
    pub user_count: Option<usize>,
}

#[derive(Serialize, Clone)]
pub struct MetricsSnapshot {
    pub timestamp: String,
    pub total_connections: usize,
    pub total_channels: usize,
    pub apps: Vec<AppSnap>,
    pub counters: Counters,
}

#[derive(Serialize, Clone)]
pub struct AppSnap {
    pub id: String,
    pub connections: usize,
    pub channels: usize,
    pub enabled: bool,
}

#[derive(Serialize, Clone)]
pub struct Counters {
    pub messages_published: f64,
    pub messages_delivered: f64,
    pub messages_dropped: f64,
    pub auth_failures: f64,
    pub rate_limit_hits: f64,
    pub connections_rejected: f64,
    pub connections_shed: f64,
    pub webhook_success: f64,
    pub webhook_failed: f64,
    pub webhook_overflows: f64,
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
            connections: state.connections.count(&app.id),
            channels: state.channels.app_channel_count(&app.id),
            id: app.id.clone(),
            name: app.name.clone(),
            key: app.key.clone(),
            enabled: app.enabled,
            enable_client_messages: app.enable_client_messages,
            max_connections: app.max_connections,
            webhooks: app.webhooks.iter().map(WebhookSummary::from).collect(),
        })
        .collect();

    Json(json!({ "apps": apps }))
}

// ── GET /dashboard/api/apps/{id} ──────────────────────────────────────────────
//
// Per-app summary: header info, live counts, and the *redacted* config that
// loaded for this app. Operators use this to confirm what's actually live
// (e.g. "did the new apps.d/ file pick up after SIGHUP?") without ever seeing
// the secret.

pub async fn app_detail(
    Path(app_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let Some(app) = state.apps.get_by_id(&app_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "App not found"})),
        )
            .into_response();
    };
    // Build the redacted view from the live registry so SIGHUP-added apps
    // surface correctly. `state.config.apps` is a boot-time snapshot.
    let config = crate::config::redact_app(&app);
    Json(json!({
        "id":                     app.id,
        "name":                   app.name,
        "key":                    app.key,
        "enabled":                app.enabled,
        "enable_client_messages": app.enable_client_messages,
        "max_connections":        app.max_connections,
        "connections":            state.connections.count(&app.id),
        "channels":               state.channels.app_channel_count(&app.id),
        "webhooks":               app.webhooks.len(),
        "viewer_key_set":         app.viewer_key.is_some(),
        "config":                 config,
    }))
    .into_response()
}

// ── GET /dashboard/api/apps/{id}/channels ─────────────────────────────────────

#[derive(Deserialize)]
pub struct ChannelListQuery {
    #[serde(default = "default_channel_list_limit")]
    pub limit: usize,
}

fn default_channel_list_limit() -> usize {
    100
}

/// The app's channels with the most subscribers first, at most `limit`
/// (1 000 max), plus how many it has in total. A large app would otherwise
/// send every channel on each poll.
pub async fn list_channels(
    Path(app_id): Path<String>,
    Query(q): Query<ChannelListQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if state.apps.get_by_id(&app_id).is_none() {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "App not found"})),
        )
            .into_response();
    }

    let channels: Vec<ChannelSummary> = state
        .channels
        .top_channels(Some(&app_id), q.limit.min(1000), TopBy::Subscribers)
        .into_iter()
        .map(|row| ChannelSummary {
            user_count: (ChannelType::from_name(&row.name) == ChannelType::Presence)
                .then(|| state.channels.presence_user_count(&app_id, &row.name)),
            channel_type: row.channel_type,
            subscribers: row.subscribers,
            name: row.name,
        })
        .collect();

    Json(json!({
        "channels": channels,
        "total": state.channels.app_channel_count(&app_id),
    }))
    .into_response()
}

// ── GET /dashboard/api/apps/{id}/connections ──────────────────────────────────

#[derive(Deserialize)]
pub struct AppConnQuery {
    #[serde(default = "default_conn_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

pub async fn app_connections(
    Path(app_id): Path<String>,
    Query(q): Query<AppConnQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if state.apps.get_by_id(&app_id).is_none() {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "App not found"})),
        )
            .into_response();
    }
    let limit = q.limit.min(500);
    let rows = state.conn_registry.list(Some(&app_id), limit, q.offset);
    Json(json!({
        "connections": rows,
        "total":       state.connections.count(&app_id),
    }))
    .into_response()
}

// ── GET /dashboard/api/apps/{id}/events ───────────────────────────────────────

#[derive(Deserialize)]
pub struct AppEventsQuery {
    #[serde(default = "default_event_limit")]
    pub limit: usize,
    pub channel: Option<String>,
}

pub async fn app_events(
    Path(app_id): Path<String>,
    Query(q): Query<AppEventsQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if state.apps.get_by_id(&app_id).is_none() {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "App not found"})),
        )
            .into_response();
    }
    let limit = q.limit.min(1000);
    let mut events = state.recorder.recent_events(limit * 4);
    events.retain(|e| e.app_id == app_id);
    if let Some(ch) = &q.channel {
        events.retain(|e| &e.channel == ch);
    }
    events.truncate(limit);
    Json(json!({ "events": events })).into_response()
}

// ── GET /dashboard/api/apps/{id}/errors ───────────────────────────────────────

#[derive(Deserialize)]
pub struct AppErrorsQuery {
    #[serde(default = "default_error_limit")]
    pub limit: usize,
    pub kind: Option<String>,
}

pub async fn app_errors(
    Path(app_id): Path<String>,
    Query(q): Query<AppErrorsQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if state.apps.get_by_id(&app_id).is_none() {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "App not found"})),
        )
            .into_response();
    }
    let limit = q.limit.min(500);
    let kind_filter = q.kind.as_deref().and_then(parse_error_kind);
    let mut errors = state.recorder.recent_errors(limit * 4, kind_filter);
    errors.retain(|e| e.app_id == app_id);
    errors.truncate(limit);
    Json(json!({ "errors": errors })).into_response()
}

// ── GET /dashboard/api/apps/{id}/throughput ───────────────────────────────────

pub async fn app_throughput(
    Path(app_id): Path<String>,
    Query(q): Query<ThroughputQuery>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    if state.apps.get_by_id(&app_id).is_none() {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "App not found"})),
        )
            .into_response();
    }
    let window: ThroughputWindow = q.window.parse().unwrap_or(ThroughputWindow::Sec);
    // Project the global buckets onto just this app's row so the per-app page
    // doesn't have to filter client-side.
    let buckets: Vec<_> = state
        .throughput
        .snapshot(window)
        .into_iter()
        .map(|b| {
            let v = b.apps.get(&app_id).copied().unwrap_or(0);
            json!({ "t_ms": b.t_ms, "count": v })
        })
        .collect();
    Json(json!({
        "window":  q.window,
        "buckets": buckets,
    }))
    .into_response()
}

// ── GET /dashboard/api/apps/{id}/health ───────────────────────────────────────
//
// One-shot health summary tuned for an at-a-glance "is this app okay?" view.
// We compute simple ratios from the recorder ring buffer so the answer is
// useful even with no Prometheus/Grafana attached.

pub async fn app_health(
    Path(app_id): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let Some(app) = state.apps.get_by_id(&app_id) else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({"error": "App not found"})),
        )
            .into_response();
    };
    let recent_errors = state.recorder.recent_errors(500, None);
    let app_errors: Vec<_> = recent_errors
        .iter()
        .filter(|e| e.app_id == app_id)
        .collect();
    let auth_failures = app_errors
        .iter()
        .filter(|e| e.kind == ErrorKind::AuthFailure)
        .count();
    let rate_limit_hits = app_errors
        .iter()
        .filter(|e| e.kind == ErrorKind::RateLimit)
        .count();
    let dropped = app_errors
        .iter()
        .filter(|e| e.kind == ErrorKind::MessageDropped)
        .count();

    let conns = state.connections.count(&app_id);
    let cap_pct = if app.max_connections > 0 {
        (conns as f64 / app.max_connections as f64) * 100.0
    } else {
        0.0
    };

    let status = if !app.enabled {
        "disabled"
    } else if cap_pct >= 95.0 {
        "saturated"
    } else if auth_failures > 50 || dropped > 50 {
        "degraded"
    } else {
        "ok"
    };

    Json(json!({
        "status":            status,
        "enabled":           app.enabled,
        "connections":       conns,
        "max_connections":   app.max_connections,
        "capacity_percent":  cap_pct,
        "auth_failures":     auth_failures,
        "rate_limit_hits":   rate_limit_hits,
        "messages_dropped":  dropped,
        "channels":          state.channels.app_channel_count(&app_id),
    }))
    .into_response()
}

// ── GET /dashboard/api/process ───────────────────────────────────────────────

pub async fn process_info(State(state): State<Arc<AppState>>) -> Json<Value> {
    let uptime_secs = START_TIME.elapsed().as_secs();
    // Sampling reads /proc (on Linux, one entry per open fd), so keep it off
    // the async worker threads.
    let process = state.process.clone();
    let snap = tokio::task::spawn_blocking(move || process.sample())
        .await
        .unwrap_or_default();
    Json(json!({
        "version":               env!("CARGO_PKG_VERSION"),
        "uptime_secs":           uptime_secs,
        "uptime_human":          humanize_secs(uptime_secs),
        "worker_threads":        state.config.worker_threads(),
        "max_total_connections": state.config.max_total_connections,
        "shutdown_grace_secs":   state.config.shutdown_grace_period_secs,
        "global_max":            state.connections.global_max(),
        "shutting_down":         *state.shutdown.borrow(),
        "debug_console":         state.config.admin.debug_console,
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
    pub limit: usize,
    /// Filter to a single app.
    pub app_id: Option<String>,
    /// Filter to a single channel.
    pub channel: Option<String>,
}
fn default_event_limit() -> usize {
    100
}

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
    pub limit: usize,
    pub app_id: Option<String>,
    pub kind: Option<String>,
}
fn default_error_limit() -> usize {
    100
}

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
        "auth_failure" => Some(ErrorKind::AuthFailure),
        "rate_limit" => Some(ErrorKind::RateLimit),
        "message_dropped" => Some(ErrorKind::MessageDropped),
        "invalid_json" => Some(ErrorKind::InvalidJson),
        "payload_too_large" => Some(ErrorKind::PayloadTooLarge),
        "app_limit_reached" => Some(ErrorKind::AppLimitReached),
        "global_limit_reached" => Some(ErrorKind::GlobalLimitReached),
        "webhook_failed" => Some(ErrorKind::WebhookFailed),
        "webhook_overflow" => Some(ErrorKind::WebhookOverflow),
        "subscribe_failed" => Some(ErrorKind::SubscribeFailed),
        _ => None,
    }
}

// ── GET /dashboard/api/top-channels ──────────────────────────────────────────

#[derive(Deserialize)]
pub struct TopChannelsQuery {
    #[serde(default = "default_top_limit")]
    pub limit: usize,
    pub app_id: Option<String>,
    /// "subs" (default) or "activity".
    #[serde(default = "default_top_by")]
    pub by: String,
}
fn default_top_limit() -> usize {
    20
}
fn default_top_by() -> String {
    "subs".into()
}

pub async fn top_channels(
    Query(q): Query<TopChannelsQuery>,
    State(state): State<Arc<AppState>>,
) -> Json<Value> {
    let by = match q.by.as_str() {
        "activity" | "messages" => TopBy::Activity,
        _ => TopBy::Subscribers,
    };
    let rows = state
        .channels
        .top_channels(q.app_id.as_deref(), q.limit.min(200), by);
    Json(json!({ "channels": rows }))
}

// ── GET /dashboard/api/connections ───────────────────────────────────────────

#[derive(Deserialize)]
pub struct ConnectionsQuery {
    #[serde(default = "default_conn_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
    pub app_id: Option<String>,
}
fn default_conn_limit() -> usize {
    50
}

pub async fn connections(
    Query(q): Query<ConnectionsQuery>,
    State(state): State<Arc<AppState>>,
) -> Json<Value> {
    let limit = q.limit.min(500);
    let rows = state
        .conn_registry
        .list(q.app_id.as_deref(), limit, q.offset);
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
fn default_window() -> String {
    "1m".into()
}

pub async fn throughput(
    Query(q): Query<ThroughputQuery>,
    State(state): State<Arc<AppState>>,
) -> Json<Value> {
    let window: ThroughputWindow = q.window.parse().unwrap_or(ThroughputWindow::Sec);
    let buckets = state.throughput.snapshot(window);
    Json(json!({
        "window":  q.window,
        "buckets": buckets,
    }))
}

// ── GET /dashboard/api/config (redacted) ─────────────────────────────────────
//
// The whole loaded config with every secret replaced by `***`. Useful for
// confirming what actually loaded vs what's checked into git — without ever
// exposing the secret. Platform-admin only (per-app viewer_key is rejected by
// the middleware because the path doesn't contain `/apps/{id}/`).

pub async fn config_redacted(State(state): State<Arc<AppState>>) -> Json<Value> {
    // Global settings are fixed at boot; apps come from the live registry so
    // the view is current after a reload.
    let mut config = state.config.redacted();
    let apps: Vec<Value> = state
        .apps
        .all_apps()
        .iter()
        .map(|app| crate::config::redact_app(app))
        .collect();
    config["apps"] = Value::Array(apps);
    Json(config)
}

fn humanize_secs(s: u64) -> String {
    let d = s / 86_400;
    let h = (s % 86_400) / 3_600;
    let m = (s % 3_600) / 60;
    let sec = s % 60;
    if d > 0 {
        format!("{d}d {h}h {m}m")
    } else if h > 0 {
        format!("{h}h {m}m")
    } else if m > 0 {
        format!("{m}m {sec}s")
    } else {
        format!("{sec}s")
    }
}

// ── GET /dashboard/api/stream (SSE) ──────────────────────────────────────────

/// One snapshot a second until shutdown. The stream must end then: graceful
/// shutdown waits for in-flight HTTP responses, and this one is endless.
pub async fn metrics_stream(
    State(state): State<Arc<AppState>>,
) -> Sse<impl futures_util::Stream<Item = Result<Event, Infallible>>> {
    let mut shutdown = state.shutdown.clone();
    let stream = IntervalStream::new(interval(Duration::from_secs(1))).map(move |_| {
        let snapshot = build_snapshot(&state);
        let data = serde_json::to_string(&snapshot).unwrap_or_default();
        Ok::<_, Infallible>(Event::default().event("metrics").data(data))
    });
    let stop = Box::pin(async move {
        let _ = shutdown.wait_for(|stopping| *stopping).await;
    });

    Sse::new(futures_util::StreamExt::take_until(stream, stop)).keep_alive(KeepAlive::default())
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
            channels: state.channels.app_channel_count(&app.id),
            enabled: app.enabled,
            id: app.id.clone(),
        })
        .collect();

    let total_connections = state.connections.total();
    let total_channels: usize = apps.iter().map(|a| a.channels).sum();

    MetricsSnapshot {
        timestamp: Utc::now().to_rfc3339(),
        total_connections,
        total_channels,
        apps,
        counters: Counters {
            messages_published: metric_sum(&families, "pusher_messages_published_total"),
            messages_delivered: metric_sum(&families, "pusher_messages_delivered_total"),
            messages_dropped: metric_sum(&families, "pusher_messages_dropped_total"),
            auth_failures: metric_sum(&families, "pusher_auth_failures_total"),
            rate_limit_hits: metric_sum(&families, "pusher_rate_limit_hits_total"),
            connections_rejected: metric_sum(&families, "pusher_connections_rejected_total"),
            connections_shed: metric_sum(&families, "pusher_connections_shed_total"),
            webhook_success: metric_sum_label(
                &families,
                "pusher_webhook_deliveries_total",
                "status",
                "success",
            ),
            webhook_failed: metric_sum_label(
                &families,
                "pusher_webhook_deliveries_total",
                "status",
                "failed",
            ),
            webhook_overflows: metric_sum(&families, "pusher_webhook_queue_overflows_total"),
        },
    }
}

fn metric_sum(families: &[MetricFamily], name: &str) -> f64 {
    families
        .iter()
        .filter(|f| f.name() == name)
        .flat_map(|f| &f.metric)
        .map(metric_value)
        // Not `.sum()`: an empty float sum is -0.0, which the API would show.
        .fold(0.0, |a, b| a + b)
}

fn metric_sum_label(families: &[MetricFamily], name: &str, label: &str, value: &str) -> f64 {
    families
        .iter()
        .filter(|f| f.name() == name)
        .flat_map(|f| &f.metric)
        .filter(|m| {
            m.label
                .iter()
                .any(|l| l.name() == label && l.value() == value)
        })
        .map(metric_value)
        .fold(0.0, |a, b| a + b)
}

fn metric_value(m: &prometheus::proto::Metric) -> f64 {
    if let Some(c) = m.counter.as_ref() {
        c.value()
    } else if let Some(g) = m.gauge.as_ref() {
        g.value()
    } else {
        0.0
    }
}

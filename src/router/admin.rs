use crate::{
    app::AppPatch,
    config::{AppConfig, WebhookConfig},
    crypto::constant_time_eq,
    protocol::ChannelType,
    router::state::AppState,
};
use axum::{
    extract::{Path, Request, State},
    http::StatusCode,
    middleware::Next,
    response::{
        sse::{Event, KeepAlive, Sse},
        Html, IntoResponse, Response,
    },
    Json,
};
use chrono::Utc;
use prometheus::proto::MetricFamily;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{convert::Infallible, sync::Arc};
use tokio::time::{interval, Duration};
use tokio_stream::{wrappers::IntervalStream, StreamExt};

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
    pub webhook_success:       f64,
    pub webhook_failed:        f64,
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
            webhook_success:      metric_sum_label(&families, "pusher_webhook_deliveries_total", "status", "success"),
            webhook_failed:       metric_sum_label(&families, "pusher_webhook_deliveries_total", "status", "failed"),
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

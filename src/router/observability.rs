use crate::{metrics, router::state::AppState};
use axum::{
    extract::State,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use chrono::Utc;
use serde::Serialize;
use serde_json::{json, Value};
use std::sync::Arc;

// ── GET /metrics ──────────────────────────────────────────────────────────────

pub async fn metrics_handler() -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        metrics::render(),
    )
        .into_response()
}

// ── GET /health ───────────────────────────────────────────────────────────────

pub async fn health_handler() -> Json<Value> {
    Json(json!({ "status": "ok", "timestamp": Utc::now().to_rfc3339() }))
}

// ── GET /stats ────────────────────────────────────────────────────────────────

#[derive(Serialize)]
pub struct StatsResponse {
    pub timestamp:         String,
    pub total_connections: usize,
    pub apps:              Vec<AppStats>,
}

#[derive(Serialize)]
pub struct AppStats {
    pub app_id:      String,
    pub channels:    usize,
    pub connections: usize,
}

pub async fn stats_handler(State(state): State<Arc<AppState>>) -> Json<StatsResponse> {
    // Read from AppRegistry — config.apps is the immutable startup snapshot
    // and won't reflect runtime add/remove/update via the dashboard API.
    let apps = state
        .apps
        .all_apps()
        .into_iter()
        .map(|app| AppStats {
            app_id:      app.id.clone(),
            channels:    state.channels.app_channels(&app.id).len(),
            connections: state.connections.count(&app.id),
        })
        .collect();

    Json(StatsResponse {
        timestamp:         Utc::now().to_rfc3339(),
        total_connections: state.connections.total(),
        apps,
    })
}

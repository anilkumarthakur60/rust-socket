use crate::{connection, router::state::AppState};
use axum::{
    extract::{Path, State, WebSocketUpgrade},
    response::IntoResponse,
};
use std::sync::Arc;

/// `GET /app/{app_key}` — Pusher JS SDK WebSocket endpoint.
pub async fn ws_handler(
    ws: WebSocketUpgrade,
    Path(app_key): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let app = match state.apps.get_by_key(&app_key) {
        Some(a) if a.enabled => a,
        _ => return axum::http::StatusCode::NOT_FOUND.into_response(),
    };

    let channels    = state.channels.clone();
    let connections = state.connections.clone();
    let webhook_tx  = state.webhook_tx.clone();
    let config      = state.config.clone();

    ws.on_upgrade(move |socket| {
        connection::run(socket, app, channels, connections, webhook_tx, config)
    })
}

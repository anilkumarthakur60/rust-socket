use crate::{connection, metrics, router::state::AppState};
use axum::{
    extract::{ConnectInfo, Path, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use std::{net::SocketAddr, sync::Arc};

/// `GET /app/{app_key}` — Pusher JS SDK WebSocket endpoint.
pub async fn ws_handler(
    ws: WebSocketUpgrade,
    Path(app_key): Path<String>,
    State(state): State<Arc<AppState>>,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let app = match state.apps.get_by_key(&app_key) {
        Some(a) if a.enabled => a,
        _ => return StatusCode::NOT_FOUND.into_response(),
    };

    // Refuse the upgrade if shutdown is already in progress. `shutdown.changed()`
    // inside the actor only fires on *future* transitions, so a fresh connection
    // accepted during the drain window would otherwise stay alive until natural
    // close. 503 + Retry-After lets clients reconnect to a healthy node.
    if *state.shutdown.borrow() {
        metrics::CONNECTIONS_SHED
            .with_label_values(&["shutting_down"])
            .inc();
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [("retry-after", "1")],
            "server shutting down",
        )
            .into_response();
    }

    // Refuse the upgrade outright when we're past the global cap. Sending a
    // 503 + Retry-After is friendlier than burning kernel/socket resources
    // on a connection that would be closed immediately by the actor.
    let global_max = state.connections.global_max();
    if global_max > 0 && state.connections.total() >= global_max {
        metrics::CONNECTIONS_SHED
            .with_label_values(&["upgrade_refused"])
            .inc();
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            [("retry-after", "5")],
            "server over capacity",
        )
            .into_response();
    }

    let channels = state.channels.clone();
    let connections = state.connections.clone();
    let webhook_tx = state.webhook_tx.clone();
    let config = state.config.clone();
    let shutdown = state.shutdown.clone();
    let app_drain = state.apps.drain_watch(&app.id);
    let recorder = state.recorder.clone();
    let conn_registry = state.conn_registry.clone();
    let remote_ip = state.trusted_proxies.client_ip(remote.ip(), &headers);

    ws.on_upgrade(move |socket| {
        connection::run(
            socket,
            app,
            channels,
            connections,
            webhook_tx,
            config,
            shutdown,
            app_drain,
            recorder,
            conn_registry,
            Some(remote_ip),
        )
    })
}

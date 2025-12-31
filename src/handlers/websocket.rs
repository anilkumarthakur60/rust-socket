use crate::{
    app_manager::AppManager,
    channel_manager::ChannelManager,
    config::Config,
    connection,
    connection_registry::ConnectionRegistry,
    webhook::WebhookJob,
};
use axum::{
    extract::{Path, State, WebSocketUpgrade},
    response::IntoResponse,
};
use std::sync::Arc;
use tokio::sync::mpsc;

pub struct AppState {
    pub app_manager: Arc<AppManager>,
    pub channel_manager: Arc<ChannelManager>,
    pub connection_registry: Arc<ConnectionRegistry>,
    pub webhook_tx: mpsc::UnboundedSender<WebhookJob>,
    pub config: Arc<Config>,
    pub redis: Option<Arc<crate::redis_adapter::RedisAdapter>>,
}

/// GET /app/{app_key}  — Pusher JS SDK WebSocket endpoint
pub async fn ws_handler(
    ws: WebSocketUpgrade,
    Path(app_key): Path<String>,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let app = match state.app_manager.find_by_key(&app_key) {
        Some(a) if a.enabled => a,
        _ => {
            return axum::http::StatusCode::NOT_FOUND.into_response();
        }
    };

    let channel_manager = state.channel_manager.clone();
    let connection_registry = state.connection_registry.clone();
    let webhook_tx = state.webhook_tx.clone();
    let config = state.config.clone();

    ws.on_upgrade(move |socket| {
        connection::handle_websocket(
            socket,
            app,
            channel_manager,
            connection_registry,
            webhook_tx,
            config,
        )
    })
}

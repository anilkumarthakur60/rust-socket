use crate::{
    connection::{self, writer::CloseReason},
    metrics,
    router::state::AppState,
};
use axum::{
    extract::{ConnectInfo, Path, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use std::{net::SocketAddr, sync::Arc};

/// Read buffer allocated per socket; it grows on demand for a larger frame.
/// Pusher clients send small frames (subscribe, ping, sign-in: a few hundred
/// bytes), so 1 KB is enough, and it is held by every idle socket.
const WS_READ_BUFFER: usize = 1024;
/// How much is buffered before a write reaches the socket. Not allocated up
/// front.
const WS_WRITE_BUFFER: usize = 4 * 1024;
/// Room for the JSON envelope (`event`, `channel`, escaping) around the
/// `max_event_payload_kb` of data.
const WS_FRAME_OVERHEAD: usize = 16 * 1024;

/// `GET /app/{app_key}` — Pusher JS SDK WebSocket endpoint.
pub async fn ws_handler(
    ws: WebSocketUpgrade,
    Path(app_key): Path<String>,
    State(state): State<Arc<AppState>>,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> Response {
    // tungstenite defaults to 128 KiB read and write buffers and accepts
    // 64 MiB messages. Pusher frames are small, so those defaults cost
    // ~100 KB of RAM per idle socket and let one client make the server
    // buffer megabytes before our own size check runs.
    let max_frame = state.config.max_event_payload_kb * 1024 + WS_FRAME_OVERHEAD;
    let ws = ws
        .read_buffer_size(WS_READ_BUFFER)
        .write_buffer_size(WS_WRITE_BUFFER)
        .max_write_buffer_size(max_frame.max(WS_WRITE_BUFFER) * 4)
        .max_message_size(max_frame)
        .max_frame_size(max_frame);

    // An unknown or disabled app is refused over the socket with a Pusher
    // error and close code (4001 / 4003), which tells SDKs to stop. A plain
    // 404 looks like a network failure to them, and they retry forever.
    let Some(app) = state.apps.get_by_key(&app_key) else {
        return ws.on_upgrade(|socket| connection::reject(socket, CloseReason::APP_NOT_FOUND));
    };
    // Take the app's drain signal *before* re-reading the app: a reload that
    // removes or disables it is then either visible below or fires the
    // signal, so no socket slips through to a disabled app.
    let app_drain = state.apps.drain_watch(&app.id);
    let app = match state.apps.get_by_id(&app.id) {
        Some(app) if app.enabled => app,
        Some(_) => {
            return ws.on_upgrade(|socket| connection::reject(socket, CloseReason::APP_DISABLED));
        }
        None => {
            return ws.on_upgrade(|socket| connection::reject(socket, CloseReason::APP_NOT_FOUND));
        }
    };

    // Refuse the upgrade if shutdown is already in progress. `shutdown.changed()`
    // inside the actor only fires on *future* transitions, so a fresh connection
    // accepted during the drain window would otherwise stay alive until natural
    // close. 503 + Retry-After makes clients retry once the server is back.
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

    let apps = state.apps.clone();
    let channels = state.channels.clone();
    let connections = state.connections.clone();
    let webhook_tx = state.webhook_tx.clone();
    let config = state.config.clone();
    let shutdown = state.shutdown.clone();
    let recorder = state.recorder.clone();
    let conn_registry = state.conn_registry.clone();
    let remote_ip = state.trusted_proxies.client_ip(remote.ip(), &headers);

    ws.on_upgrade(move |socket| {
        connection::run(
            socket,
            app,
            apps,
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

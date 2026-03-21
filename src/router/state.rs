use crate::{
    app::AppRegistry,
    channel::ChannelManager,
    client_ip::TrustedProxies,
    config::Config,
    connection::ConnectionTracker,
    observability::{ConnectionRegistry, ProcessSampler, Recorder, ThroughputHistory},
    pubsub::webhook::WebhookJob,
};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

/// Shared state injected into every Axum handler via `State<Arc<AppState>>`.
pub struct AppState {
    pub apps: Arc<AppRegistry>,
    pub channels: Arc<ChannelManager>,
    pub connections: Arc<ConnectionTracker>,
    pub webhook_tx: mpsc::Sender<WebhookJob>,
    pub config: Arc<Config>,
    /// Cloned into every connection actor. Set to `true` on SIGTERM/Ctrl-C
    /// so each socket can send a goodbye frame and close cleanly.
    pub shutdown: watch::Receiver<bool>,
    /// Resolves the real client IP from forwarded headers set by these peers.
    pub trusted_proxies: TrustedProxies,

    // ── Pulse-style operational telemetry ─────────────────────────────────────
    /// Recent events / errors ring buffers powering the dashboard's tail and
    /// error-list views.
    pub recorder: Arc<Recorder>,
    /// Per-socket metadata for the "Active Connections" view.
    pub conn_registry: Arc<ConnectionRegistry>,
    /// CPU / RSS / FD sampler.
    pub process: Arc<ProcessSampler>,
    /// Rolling 1m/1h/24h throughput buckets, populated by a 1Hz background task.
    pub throughput: Arc<ThroughputHistory>,
}

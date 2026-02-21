use crate::{
    app::AppRegistry,
    channel::ChannelManager,
    config::Config,
    connection::ConnectionTracker,
    observability::{ConnectionRegistry, ProcessSampler, Recorder, ThroughputHistory},
    pubsub::{redis::RedisAdapter, webhook::WebhookJob},
};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

/// Shared state injected into every Axum handler via `State<Arc<AppState>>`.
pub struct AppState {
    pub apps:        Arc<AppRegistry>,
    pub channels:    Arc<ChannelManager>,
    pub connections: Arc<ConnectionTracker>,
    pub webhook_tx:  mpsc::Sender<WebhookJob>,
    pub config:      Arc<Config>,
    pub redis:       Option<Arc<RedisAdapter>>,
    /// Cloned into every connection actor. Set to `true` on SIGTERM/Ctrl-C
    /// so each socket can send a goodbye frame and close cleanly.
    pub shutdown:    watch::Receiver<bool>,

    // ── Pulse-style operational telemetry ─────────────────────────────────────
    /// Recent events / errors ring buffers powering the dashboard's tail and
    /// error-list views.
    pub recorder:        Arc<Recorder>,
    /// Per-socket metadata for the "Active Connections" view.
    pub conn_registry:   Arc<ConnectionRegistry>,
    /// CPU / RSS / FD sampler.
    pub process:         Arc<ProcessSampler>,
    /// Rolling 1m/1h/24h throughput buckets, populated by a 1Hz background task.
    pub throughput:      Arc<ThroughputHistory>,
}

use crate::{
    app::AppRegistry,
    channel::ChannelManager,
    config::Config,
    connection::ConnectionTracker,
    pubsub::{redis::RedisAdapter, webhook::WebhookJob},
};
use std::sync::Arc;
use tokio::sync::mpsc;

/// Shared state injected into every Axum handler via `State<Arc<AppState>>`.
pub struct AppState {
    pub apps:        Arc<AppRegistry>,
    pub channels:    Arc<ChannelManager>,
    pub connections: Arc<ConnectionTracker>,
    pub webhook_tx:  mpsc::Sender<WebhookJob>,
    pub config:      Arc<Config>,
    pub redis:       Option<Arc<RedisAdapter>>,
}

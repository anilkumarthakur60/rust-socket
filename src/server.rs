use crate::{
    app::AppRegistry,
    channel::ChannelManager,
    connection::ConnectionTracker,
    metrics,
    pubsub::{redis::RedisAdapter, webhook::WebhookWorker},
    router::{
        auth::auth_handler,
        channels::{get_channel, get_channel_users, get_channels},
        events::{broadcast_batch, broadcast_event},
        observability::{health_handler, metrics_handler, stats_handler},
        sse::sse_handler,
        state::AppState,
        ws::ws_handler,
    },
    config::Config,
};
use anyhow::Result;
use axum::{
    routing::{get, post},
    Router,
};
use std::sync::Arc;
use tokio::sync::mpsc;
use tower_http::{
    cors::{Any, CorsLayer},
    limit::RequestBodyLimitLayer,
    timeout::TimeoutLayer,
    trace::TraceLayer,
};
use tracing::{info, warn};

/// Assemble shared application state and return a fully-configured Axum router.
pub async fn build(config: Arc<Config>) -> Result<Router> {
    metrics::init();

    let app_registry      = Arc::new(AppRegistry::new(config.apps.clone()));
    let channel_manager   = Arc::new(ChannelManager::new(config.channel_capacity));
    let connection_tracker = Arc::new(ConnectionTracker::default());

    let (webhook_tx, webhook_rx) = mpsc::channel(config.webhook_queue_depth);
    tokio::spawn(WebhookWorker::new(webhook_rx).run());

    let redis = if config.redis.enabled {
        match RedisAdapter::new(&config.redis.url, config.redis.channel.clone()).await {
            Ok(adapter) => {
                RedisAdapter::start_listener(
                    &config.redis.url,
                    config.redis.channel.clone(),
                    channel_manager.clone(),
                    config.redis.max_backoff_secs,
                )
                .await?;
                info!("Redis adapter enabled");
                Some(Arc::new(adapter))
            }
            Err(e) => {
                warn!("Redis connect failed ({e}), running in single-node mode");
                None
            }
        }
    } else {
        None
    };

    let state = Arc::new(AppState {
        apps:        app_registry,
        channels:    channel_manager,
        connections: connection_tracker,
        webhook_tx,
        config:      config.clone(),
        redis,
    });

    let router = Router::new()
        // ── WebSocket ─────────────────────────────────────────────────────────
        .route("/app/{app_key}", get(ws_handler))
        // ── SSE fallback ──────────────────────────────────────────────────────
        .route("/sse/{app_key}/{channel_name}", get(sse_handler))
        // ── Pusher REST API ───────────────────────────────────────────────────
        .route("/apps/{app_id}/events", post(broadcast_event))
        .route("/apps/{app_id}/batch_events", post(broadcast_batch))
        .route("/apps/{app_id}/channels", get(get_channels))
        .route("/apps/{app_id}/channels/{channel_name}", get(get_channel))
        .route("/apps/{app_id}/channels/{channel_name}/users", get(get_channel_users))
        .route("/apps/{app_id}/auth", post(auth_handler))
        // ── Observability ─────────────────────────────────────────────────────
        .route("/stats", get(stats_handler))
        .route("/metrics", get(metrics_handler))
        .route("/health", get(health_handler))
        // ── Middleware ────────────────────────────────────────────────────────
        .layer(CorsLayer::new().allow_origin(Any).allow_methods(Any).allow_headers(Any))
        .layer(RequestBodyLimitLayer::new(config.max_event_payload_kb * 1024))
        .layer(TimeoutLayer::with_status_code(
            axum::http::StatusCode::REQUEST_TIMEOUT,
            std::time::Duration::from_secs(30),
        ))
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    Ok(router)
}

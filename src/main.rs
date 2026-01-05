mod app_manager;
mod channel_manager;
mod config;
mod connection;
mod connection_registry;
mod crypto;
mod error;
mod handlers;
mod metrics;
mod protocol;
mod rate_limit;
mod redis_adapter;
mod webhook;

use app_manager::AppManager;
use channel_manager::ChannelManager;
use config::Config;
use connection_registry::ConnectionRegistry;
use handlers::{
    api::{
        broadcast_batch, broadcast_event, get_channel, get_channel_users, get_channels,
        health_handler, sse_handler, stats_handler,
    },
    auth::auth_handler,
    metrics::metrics_handler,
    websocket::{ws_handler, AppState},
};
use redis_adapter::RedisAdapter;
use webhook::WebhookWorker;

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
use tracing::info;
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

// Use mimalloc as the global allocator — reduces lock contention ~40% under
// heavy concurrency compared to the system allocator.
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> anyhow::Result<()> {
    // Load .env if present (silently ignored if absent)
    let _ = dotenvy::dotenv();

    // Tracing: RUST_LOG controls verbosity (default: info).
    // Initialised before the async runtime so early log lines are captured.
    tracing_subscriber::registry()
        .with(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with(fmt::layer().with_target(true).with_thread_ids(false))
        .init();

    let config = Config::load()?;
    let worker_threads = config.worker_threads();

    // Build the runtime manually so we can set worker_threads from config.
    // At 1 M connections, pinning this to physical core count avoids the
    // hyper-threading tax on the Tokio work-stealing scheduler.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()?;

    info!(worker_threads, "Tokio runtime built");

    rt.block_on(run(config))
}

async fn run(config: Config) -> anyhow::Result<()> {
    info!(
        host = %config.host,
        port = config.port,
        apps = config.apps.len(),
        redis_enabled = config.redis.enabled,
        "Starting pusher-server"
    );

    // ── Force Prometheus metric registration ──────────────────────────────────
    metrics::init();

    // ── Shared state ──────────────────────────────────────────────────────────
    let app_manager = Arc::new(AppManager::new(config.apps.clone()));
    let channel_manager = Arc::new(ChannelManager::new(config.channel_capacity));
    let connection_registry = Arc::new(ConnectionRegistry::new());

    // ── Webhook worker — bounded queue; overflow jobs are dropped + counted ──
    let (webhook_tx, webhook_rx) = mpsc::channel(config.webhook_queue_depth);
    let webhook_worker = WebhookWorker::new(webhook_rx);
    tokio::spawn(async move { webhook_worker.run().await });

    let config = Arc::new(config);

    // ── Optional Redis adapter ────────────────────────────────────────────────
    let redis_adapter: Option<Arc<RedisAdapter>> = if config.redis.enabled {
        match RedisAdapter::new(
            &config.redis.url,
            config.redis.channel.clone(),
            channel_manager.clone(),
        )
        .await
        {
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
                tracing::warn!("Redis connect failed ({e}), running in single-node mode");
                None
            }
        }
    } else {
        None
    };

    // ── Axum state ────────────────────────────────────────────────────────────
    let state = Arc::new(AppState {
        app_manager,
        channel_manager,
        connection_registry,
        webhook_tx,
        config: config.clone(),
        redis: redis_adapter,
    });

    // ── Middleware stack ──────────────────────────────────────────────────────
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let body_limit = config.max_event_payload_kb * 1024;

    let app = Router::new()
        // ── WebSocket ─────────────────────────────────────────────────────────
        .route("/app/{app_key}", get(ws_handler))

        // ── SSE (Server-Sent Events fallback, public channels) ────────────────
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
        .layer(cors)
        .layer(RequestBodyLimitLayer::new(body_limit))
        .layer(TimeoutLayer::with_status_code(
            axum::http::StatusCode::REQUEST_TIMEOUT,
            std::time::Duration::from_secs(30),
        ))
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    // ── Bind and serve ────────────────────────────────────────────────────────
    let addr = config.addr();
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    info!("Listening on {addr}");

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    info!("Server stopped");
    Ok(())
}

// ── Graceful shutdown on SIGINT (Ctrl-C) / SIGTERM ───────────────────────────

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to listen for Ctrl-C");
    };

    #[cfg(unix)]
    let sigterm = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let sigterm = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c  => info!("Received Ctrl-C"),
        _ = sigterm => info!("Received SIGTERM"),
    }
}

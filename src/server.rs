use crate::{
    app::AppRegistry,
    channel::ChannelManager,
    config::Config,
    connection::ConnectionTracker,
    metrics,
    observability::{ConnectionRegistry, ProcessSampler, Recorder, ThroughputHistory},
    pubsub::{redis::RedisAdapter, webhook::WebhookWorker},
    router::{
        admin,
        auth::auth_handler,
        channels::{get_channel, get_channel_users, get_channels},
        events::{broadcast_batch, broadcast_event},
        observability::{health_handler, metrics_handler, stats_handler},
        sse::sse_handler,
        state::AppState,
        ws::ws_handler,
    },
};
use anyhow::Result;
use axum::{
    http::HeaderName,
    middleware,
    routing::{get, post},
    Router,
};
use rand::Rng;
use std::sync::Arc;
use tokio::sync::{mpsc, watch};
use tower_http::{
    cors::{Any, CorsLayer},
    limit::RequestBodyLimitLayer,
    request_id::{MakeRequestId, PropagateRequestIdLayer, RequestId, SetRequestIdLayer},
    timeout::TimeoutLayer,
    trace::TraceLayer,
};
use tracing::{info, warn};

/// Assemble shared application state and return a fully-configured Axum router.
///
/// The caller owns the `AppRegistry` so that a separate task (SIGHUP reloader)
/// can mutate it in place without going through the router.
pub async fn build(
    config: Arc<Config>,
    app_registry: Arc<AppRegistry>,
    shutdown: watch::Receiver<bool>,
) -> Result<Router> {
    metrics::init();
    admin::init();

    let channel_manager = Arc::new(ChannelManager::new(config.channel_capacity));
    let connection_tracker = Arc::new(ConnectionTracker::new(config.max_total_connections));

    let recorder = Arc::new(Recorder::default());
    let conn_registry = Arc::new(ConnectionRegistry::new());
    let process = Arc::new(ProcessSampler::new());
    let throughput = Arc::new(ThroughputHistory::new());

    // 1 Hz background task: snapshot Prometheus counters into rolling buckets
    // so the dashboard can reconstruct charts on a fresh page load instead of
    // showing 60 seconds of zeros.
    throughput.clone().spawn_sampler(app_registry.clone());

    let (webhook_tx, webhook_rx) = mpsc::channel(config.webhook_queue_depth);
    tokio::spawn(
        WebhookWorker::new(webhook_rx, config.webhook_concurrency, recorder.clone()).run(),
    );

    let redis = if config.redis.enabled {
        match RedisAdapter::new(&config.redis.url, config.redis.channel.clone()).await {
            Ok(adapter) => {
                RedisAdapter::start_listener(
                    &config.redis.url,
                    config.redis.channel.clone(),
                    channel_manager.clone(),
                    config.redis.max_backoff_secs,
                    recorder.clone(),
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
        apps: app_registry,
        channels: channel_manager,
        connections: connection_tracker,
        webhook_tx,
        config: config.clone(),
        redis,
        shutdown,
        recorder,
        conn_registry,
        process,
        throughput,
    });

    // ── Admin dashboard (optional, key-protected) ─────────────────────────────
    let admin_router = if config.admin.enabled {
        info!(
            "Admin dashboard enabled at /dashboard (key auth: {})",
            config.admin.key.is_some()
        );
        let api = Router::new()
            // ── Platform-admin (global) read-only views ───────────────────
            .route("/overview", get(admin::overview))
            .route("/process", get(admin::process_info))
            .route("/config", get(admin::config_redacted))
            .route("/apps", get(admin::list_apps))
            .route("/recent-events", get(admin::recent_events))
            .route("/recent-errors", get(admin::recent_errors))
            .route("/top-channels", get(admin::top_channels))
            .route("/connections", get(admin::connections))
            .route("/throughput", get(admin::throughput))
            .route("/stream", get(admin::metrics_stream))
            // ── Per-app read-only views (accept admin key OR app viewer_key)
            .route("/apps/{id}", get(admin::app_detail))
            .route("/apps/{id}/channels", get(admin::list_channels))
            .route("/apps/{id}/connections", get(admin::app_connections))
            .route("/apps/{id}/events", get(admin::app_events))
            .route("/apps/{id}/errors", get(admin::app_errors))
            .route("/apps/{id}/throughput", get(admin::app_throughput))
            .route("/apps/{id}/health", get(admin::app_health))
            .layer(middleware::from_fn_with_state(
                state.clone(),
                admin::require_admin_key,
            ));

        Router::new()
            .route("/dashboard", get(admin::dashboard_page))
            .route("/dashboard/apps/{id}", get(admin::dashboard_app_page))
            .nest("/dashboard/api", api)
    } else {
        Router::new()
    };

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
        .route(
            "/apps/{app_id}/channels/{channel_name}/users",
            get(get_channel_users),
        )
        .route("/apps/{app_id}/auth", post(auth_handler))
        // ── Observability ─────────────────────────────────────────────────────
        .route("/stats", get(stats_handler))
        .route("/metrics", get(metrics_handler))
        .route("/health", get(health_handler))
        // ── Admin dashboard ───────────────────────────────────────────────────
        .merge(admin_router)
        // ── Middleware (outermost → innermost) ────────────────────────────────
        .layer(
            CorsLayer::new()
                .allow_origin(Any)
                .allow_methods(Any)
                .allow_headers(Any),
        )
        .layer(RequestBodyLimitLayer::new(
            config.max_event_payload_kb * 1024,
        ))
        .layer(TimeoutLayer::with_status_code(
            axum::http::StatusCode::REQUEST_TIMEOUT,
            std::time::Duration::from_secs(30),
        ))
        // Propagate X-Request-ID to response; generate one if the client
        // didn't send it. Enables distributed tracing with no extra deps.
        .layer(PropagateRequestIdLayer::new(HeaderName::from_static(
            "x-request-id",
        )))
        .layer(SetRequestIdLayer::new(
            HeaderName::from_static("x-request-id"),
            RandomRequestId,
        ))
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    Ok(router)
}

// ── Request ID generator ──────────────────────────────────────────────────────

#[derive(Clone)]
struct RandomRequestId;

impl MakeRequestId for RandomRequestId {
    fn make_request_id<B>(&mut self, _req: &axum::http::Request<B>) -> Option<RequestId> {
        let id = format!("{:032x}", rand::thread_rng().gen::<u128>());
        axum::http::HeaderValue::from_str(&id)
            .ok()
            .map(RequestId::new)
    }
}

use pusher_server::{config, server};
use config::{Config, LogFormat};
use std::sync::Arc;
use tokio::sync::watch;
use tracing::info;
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    let config = Config::load()?;

    let env_filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());

    match config.log_format {
        LogFormat::Json => {
            tracing_subscriber::registry()
                .with(env_filter)
                .with(fmt::layer().json().with_target(true))
                .init();
        }
        LogFormat::Pretty => {
            tracing_subscriber::registry()
                .with(env_filter)
                .with(fmt::layer().with_target(true).with_thread_ids(false))
                .init();
        }
    }

    let worker_threads = config.worker_threads();

    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .enable_all()
        .build()?
        .block_on(run(config))
}

async fn run(config: Config) -> anyhow::Result<()> {
    let config = Arc::new(config);

    info!(
        host           = %config.host,
        port           = config.port,
        apps           = config.apps.len(),
        worker_threads = config.worker_threads(),
        redis_enabled  = config.redis.enabled,
        global_cap     = config.max_total_connections,
        grace_secs     = config.shutdown_grace_period_secs,
        "Starting pusher-server"
    );

    // Single watch channel fans out to every connection actor. The reader half
    // is cloned into AppState; firing `shutdown_tx.send(true)` makes every
    // socket emit a Pusher 4200 reconnect frame, drain its writer queue, and
    // close gracefully.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let app = server::build(config.clone(), shutdown_rx).await?;

    let addr     = config.addr();
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    info!("Listening on {addr}");

    // `into_make_service_with_connect_info::<SocketAddr>()` is what makes
    // `ConnectInfo<SocketAddr>` available to handlers — without it the
    // dashboard's "Active Connections" view can't show client IPs.
    let make_service = app.into_make_service_with_connect_info::<std::net::SocketAddr>();

    let grace = config.shutdown_grace_period_secs;
    axum::serve(listener, make_service)
        .with_graceful_shutdown(async move {
            wait_for_signal().await;
            info!("Shutdown signalled, notifying connections (grace={grace}s)");
            let _ = shutdown_tx.send(true);
            // Give actors a window to flush their personal mpsc and close.
            // axum::serve has already stopped accepting new TCP at this point,
            // so the only work happening is the drain.
            tokio::time::sleep(std::time::Duration::from_secs(grace)).await;
            info!("Drain window elapsed, exiting");
        })
        .await?;

    info!("Server stopped");
    Ok(())
}

async fn wait_for_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl-C handler");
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

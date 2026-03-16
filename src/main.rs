use config::{Config, LogFormat};
use pusher_server::{app::AppRegistry, config, server};
use std::sync::Arc;
use tokio::sync::watch;
use tracing::{info, warn};
use tracing_subscriber::{fmt, layer::SubscriberExt, util::SubscriberInitExt, EnvFilter};

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    // Tiny subcommand router. Everything that isn't `serve` (default) bypasses
    // the Tokio runtime so it stays cheap to invoke from CI / pre-deploy hooks.
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("check") => return cmd_check(),
        Some("version") | Some("--version") | Some("-V") => {
            println!("pusher-server {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Some("help") | Some("--help") | Some("-h") => {
            print_help();
            return Ok(());
        }
        Some("serve") | None => {}
        Some(other) => {
            eprintln!("unknown subcommand: {other}");
            print_help();
            std::process::exit(2);
        }
    }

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

fn print_help() {
    println!(
        "pusher-server {}\n\n\
         USAGE:\n  \
           pusher-server [serve]    Run the WebSocket server (default)\n  \
           pusher-server check      Load + validate config and apps.d/, print redacted, exit\n  \
           pusher-server version    Print the version\n  \
           pusher-server help       This help\n\n\
         ENVIRONMENT:\n  \
           CONFIG_PATH     Path to config.json (default: ./config.json)\n  \
           PUSHER_CONFIG   Inline JSON config (overrides CONFIG_PATH)\n  \
           ADMIN_KEY       Resolves ${{ADMIN_KEY}} in admin.key\n  \
           RUST_LOG        Log filter (default: info)\n",
        env!("CARGO_PKG_VERSION")
    );
}

/// `pusher-server check` — load the same config the server would load, run
/// every validation pass, print the redacted effective config to stdout, exit
/// non-zero on any error. Wire this into CI before a deploy so a bad config
/// never reaches a running process.
fn cmd_check() -> anyhow::Result<()> {
    match Config::load() {
        Ok(cfg) => {
            let v = cfg.redacted();
            println!("{}", serde_json::to_string_pretty(&v)?);
            eprintln!(
                "ok — {} app(s) loaded, admin {}",
                cfg.apps.len(),
                if cfg.admin.key.is_some() {
                    "key set"
                } else {
                    "key UNSET (dev mode)"
                }
            );
            Ok(())
        }
        Err(e) => {
            eprintln!("config check failed: {e:#}");
            std::process::exit(1);
        }
    }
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
    for app in &config.apps {
        info!(
            app           = %app.id,
            key           = %app.key,
            max_conn      = app.max_connections,
            client_events = app.enable_client_messages,
            enabled       = app.enabled,
            webhooks      = app.webhooks.len(),
            viewer_key    = app.viewer_key.is_some(),
            "app loaded"
        );
    }

    // Single watch channel fans out to every connection actor. The reader half
    // is cloned into AppState; firing `shutdown_tx.send(true)` makes every
    // socket emit a Pusher 4200 reconnect frame, drain its writer queue, and
    // close gracefully.
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Construct the registry once and share it with both the router and the
    // SIGHUP reloader. Reload mutates this registry in place.
    let app_registry = Arc::new(AppRegistry::new(config.apps.clone()));

    let app = server::build(config.clone(), app_registry.clone(), shutdown_rx).await?;

    // SIGHUP → re-read config + apps.d/ and apply the diff. Only the apps
    // change; global settings (rate_limit defaults, max_total_connections,
    // etc.) require a restart. We log loudly when the operator changed a
    // global field so they don't think it took effect.
    #[cfg(unix)]
    spawn_sighup_reloader(app_registry.clone(), config.clone());

    let addr = config.addr();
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

#[cfg(unix)]
fn spawn_sighup_reloader(registry: Arc<AppRegistry>, baseline: Arc<Config>) {
    tokio::spawn(async move {
        let mut sig = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup()) {
            Ok(s) => s,
            Err(e) => {
                warn!("SIGHUP handler not installed: {e}");
                return;
            }
        };
        loop {
            if sig.recv().await.is_none() {
                break;
            }
            match Config::load() {
                Ok(new_cfg) => {
                    // Warn — not error — when a non-app global field drifted
                    // since boot; operators need to know reload didn't pick
                    // it up.
                    if new_cfg.host != baseline.host
                        || new_cfg.port != baseline.port
                        || new_cfg.max_total_connections != baseline.max_total_connections
                        || new_cfg.rate_limit.max_messages_per_second
                            != baseline.rate_limit.max_messages_per_second
                        || new_cfg.shutdown_grace_period_secs != baseline.shutdown_grace_period_secs
                    {
                        warn!(
                            "SIGHUP reload: global settings changed in the on-disk config but \
                             only `apps` are hot-applied — restart the server to pick the rest \
                             up"
                        );
                    }
                    let diff = registry.replace_apps(new_cfg.apps);
                    if diff.is_empty() {
                        info!("SIGHUP reload: no app changes");
                    } else {
                        info!(
                            added   = ?diff.added,
                            removed = ?diff.removed,
                            updated = ?diff.updated,
                            "SIGHUP reload applied"
                        );
                    }
                }
                Err(e) => warn!("SIGHUP reload failed: {e:#}"),
            }
        }
    });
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

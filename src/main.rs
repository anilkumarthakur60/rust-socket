use axum::serve::ListenerExt;
use config::{Config, LogFormat};
use pusher_server::{app::AppRegistry, config, server};
use std::{future::IntoFuture, sync::Arc, time::Duration};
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
                "ok — {} app(s) loaded, admin dashboard {}",
                cfg.apps.len(),
                if cfg.admin.enabled {
                    "enabled"
                } else {
                    "disabled"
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

    let (app, state) =
        server::build_with_state(config.clone(), app_registry.clone(), shutdown_rx.clone()).await?;

    // SIGHUP → re-read config + apps.d/ and apply the diff. Only the apps
    // change; global settings (rate_limit defaults, max_total_connections,
    // etc.) require a restart. We log loudly when the operator changed a
    // global field so they don't think it took effect.
    #[cfg(unix)]
    spawn_sighup_reloader(app_registry.clone(), config.clone());

    // Optional inotify auto-reload — watches apps.d/ for file changes and
    // triggers the same reload path as SIGHUP. Off by default so deploys that
    // use signal-driven reloads aren't surprised.
    if config.auto_reload {
        spawn_fs_reloader(app_registry.clone(), config.clone());
    }

    let addr = config.addr();
    // TCP_NODELAY on every accepted socket: realtime frames are small, and
    // with Nagle's algorithm on, a frame can wait for the previous one's ACK
    // (up to the client's delayed-ACK timer, typically 40 ms or more).
    let listener = tokio::net::TcpListener::bind(&addr).await?.tap_io(|tcp| {
        if let Err(e) = tcp.set_nodelay(true) {
            tracing::debug!("could not set TCP_NODELAY: {e}");
        }
    });
    info!("Listening on {addr}");

    // `into_make_service_with_connect_info::<SocketAddr>()` is what makes
    // `ConnectInfo<SocketAddr>` available to handlers — without it the
    // dashboard's "Active Connections" view can't show client IPs.
    let make_service = app.into_make_service_with_connect_info::<std::net::SocketAddr>();

    let grace = Duration::from_secs(config.shutdown_grace_period_secs);
    let connections = state.connections.clone();
    let server = axum::serve(listener, make_service)
        .with_graceful_shutdown(async move {
            wait_for_signal().await;
            info!(
                "Shutdown signalled, notifying connections (grace={}s)",
                grace.as_secs()
            );
            let _ = shutdown_tx.send(true);
            // Sockets get a 4200 "reconnect" frame and close, SSE streams
            // end. Stop as soon as they're all gone, or when the grace period
            // is up. New upgrades are refused with 503 meanwhile.
            let deadline = tokio::time::Instant::now() + grace;
            while connections.total() > 0 && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            match connections.total() {
                0 => info!("All connections closed"),
                n => warn!("Grace period over with {n} connection(s) still open"),
            }
        })
        .into_future();
    // axum then stops accepting and waits for in-flight HTTP requests. Don't
    // let one that never finishes keep the process alive.
    let mut stopping = shutdown_rx;
    let hard_stop = async move {
        let _ = stopping.wait_for(|stopping| *stopping).await;
        tokio::time::sleep(grace + Duration::from_secs(5)).await;
    };
    tokio::select! {
        result = server => result?,
        _ = hard_stop => warn!("HTTP requests still open after the grace period, exiting anyway"),
    }

    info!("Server stopped");
    Ok(())
}

/// Re-read config + apps.d/ from disk and apply the apps-only diff. Shared
/// between the SIGHUP path and the inotify path so the audit / warning
/// behavior is identical regardless of how the reload was triggered.
fn apply_reload(registry: &AppRegistry, baseline: &Config, trigger: &'static str) {
    match Config::load() {
        Ok(new_cfg) => {
            if new_cfg.host != baseline.host
                || new_cfg.port != baseline.port
                || new_cfg.max_total_connections != baseline.max_total_connections
                || new_cfg.max_connections_per_ip != baseline.max_connections_per_ip
                || new_cfg.rate_limit.max_messages_per_second
                    != baseline.rate_limit.max_messages_per_second
                || new_cfg.shutdown_grace_period_secs != baseline.shutdown_grace_period_secs
            {
                warn!(
                    "{trigger} reload: global settings changed in the on-disk config but \
                     only `apps` are hot-applied — restart the server to pick the rest up"
                );
            }
            let diff = registry.replace_apps(new_cfg.apps);
            if diff.is_empty() {
                info!("{trigger} reload: no app changes");
            } else {
                info!(
                    trigger = trigger,
                    added   = ?diff.added,
                    removed = ?diff.removed,
                    updated = ?diff.updated,
                    "reload applied"
                );
            }
        }
        Err(e) => warn!("{trigger} reload failed: {e:#}"),
    }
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
            apply_reload(&registry, &baseline, "SIGHUP");
        }
    });
}

/// Optional inotify-driven reloader. Watches the effective `apps.d/` dir and
/// triggers `apply_reload` on any file event, debounced to a single reload per
/// 500 ms quiet window (editor saves usually fire several events back-to-back).
fn spawn_fs_reloader(registry: Arc<AppRegistry>, baseline: Arc<Config>) {
    use notify::{event::EventKind, RecursiveMode, Watcher};

    let Some(dir) = baseline.effective_apps_dir() else {
        warn!(
            "auto_reload requested but no apps.d/ directory is resolvable \
             (config came from PUSHER_CONFIG?). File watch disabled."
        );
        return;
    };
    if !dir.exists() {
        warn!(
            "auto_reload requested but {} does not exist. File watch disabled.",
            dir.display()
        );
        return;
    }

    // `notify` callbacks run on its own thread — we forward into a tokio mpsc
    // so the actual reload runs on the async runtime alongside everything else.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let watcher_dir = dir.clone();
    let mut watcher: notify::RecommendedWatcher =
        match notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
            if let Ok(event) = res {
                if matches!(
                    event.kind,
                    EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_)
                ) {
                    // Best-effort: if the receiver is closed (server shutting
                    // down) the send silently drops; no spam.
                    let _ = tx.send(());
                }
            }
        }) {
            Ok(w) => w,
            Err(e) => {
                warn!("auto_reload: notify init failed: {e}");
                return;
            }
        };

    if let Err(e) = watcher.watch(&watcher_dir, RecursiveMode::NonRecursive) {
        warn!("auto_reload: cannot watch {}: {e}", watcher_dir.display());
        return;
    }

    info!("auto_reload enabled, watching {}", dir.display());

    tokio::spawn(async move {
        // Move the watcher into this task so its lifetime equals the task's.
        // Dropping the watcher (on shutdown) unregisters the inotify fd.
        let _watcher = watcher;
        loop {
            // Block until at least one event arrives.
            if rx.recv().await.is_none() {
                break;
            }
            // Debounce: drain any further events that arrive within 500 ms so
            // one editor save (which typically fires 3-5 events) maps to one
            // reload. The receiver is unbounded so this is just a coalesce.
            let _ = tokio::time::timeout(std::time::Duration::from_millis(500), async {
                while rx.recv().await.is_some() {}
            })
            .await;
            apply_reload(&registry, &baseline, "auto");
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

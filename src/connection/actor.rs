use crate::{
    app::AppRegistry,
    channel::{ChannelManager, Unsubscribed},
    config::{AppConfig, Config},
    connection::{
        tracker::{ConnectionTracker, RejectReason},
        writer::{spawn_writer, unix_secs, CloseReason, Outbox, WriterConfig, WRITE_TIMEOUT_SECS},
    },
    crypto::{constant_time_eq, hmac_sha256, sign_channel_auth},
    metrics,
    observability::{
        ConnectionEntry, ConnectionRegistry, ErrorKind, EventSource, Recorder, MAX_WATCHLIST,
    },
    protocol::{
        is_valid_id, ChannelMessage, ChannelType, ClientEvent, Frame, PresenceMember, ServerEvent,
        SubscribeData, SERVER_TO_USER_PREFIX,
    },
    pubsub::{
        subscription_count,
        webhook::{self, WebhookEvent, WebhookJob},
    },
    rate_limiter::{new_limiter, Limiter},
};
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use chrono::Utc;
use futures_util::{
    stream::{SplitSink, SplitStream},
    SinkExt, StreamExt,
};
use once_cell::sync::Lazy;
use serde_json::Value;
use std::{
    collections::HashSet,
    net::IpAddr,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::{
    sync::{mpsc, watch},
    time::{timeout, Duration},
};
use tracing::{debug, info};

const STALE_MULTIPLIER: u64 = 2; // stale after activity_timeout_secs × 2

/// Pusher protocol error 4200 — the server is restarting and the client
/// should reconnect. Generated once at startup.
static SHUTDOWN_FRAME: Lazy<Frame> =
    Lazy::new(|| ServerEvent::error(4200, "Server is restarting, please reconnect").to_frame());

// ── Entry point ───────────────────────────────────────────────────────────────

// Past clippy's 7-arg threshold, but bundling the arguments into a config
// struct just to satisfy the lint trades clarity for ceremony — every field
// is genuinely independent state owned by the caller.
//
// A plain `fn` that splits the socket before the async part: an async fn
// keeps its arguments for as long as it runs, and the two halves take 64
// bytes against the socket's 368, in every open connection.
#[allow(clippy::too_many_arguments)]
pub fn run(
    socket: WebSocket,
    app: Arc<AppConfig>,
    apps: Arc<AppRegistry>,
    channel_manager: Arc<ChannelManager>,
    connection_tracker: Arc<ConnectionTracker>,
    webhook_tx: mpsc::Sender<WebhookJob>,
    config: Arc<Config>,
    shutdown: watch::Receiver<bool>,
    app_drain: Option<watch::Receiver<bool>>,
    recorder: Arc<Recorder>,
    conn_registry: Arc<ConnectionRegistry>,
    remote_ip: Option<IpAddr>,
) -> impl std::future::Future<Output = ()> {
    let (ws_sink, ws_source) = socket.split();
    serve(
        ws_sink,
        ws_source,
        app,
        apps,
        channel_manager,
        connection_tracker,
        webhook_tx,
        config,
        shutdown,
        app_drain,
        recorder,
        conn_registry,
        remote_ip,
    )
}

#[allow(clippy::too_many_arguments)]
async fn serve(
    ws_sink: SplitSink<WebSocket, Message>,
    mut ws_source: SplitStream<WebSocket>,
    app: Arc<AppConfig>,
    apps: Arc<AppRegistry>,
    channel_manager: Arc<ChannelManager>,
    connection_tracker: Arc<ConnectionTracker>,
    webhook_tx: mpsc::Sender<WebhookJob>,
    config: Arc<Config>,
    mut shutdown: watch::Receiver<bool>,
    mut app_drain: Option<watch::Receiver<bool>>,
    recorder: Arc<Recorder>,
    conn_registry: Arc<ConnectionRegistry>,
    remote_ip: Option<IpAddr>,
) {
    match connection_tracker.try_register(&app.id, app.max_connections, remote_ip) {
        Ok(()) => {}
        Err(RejectReason::AppLimit) => {
            debug!(
                "connection limit {} reached app={}",
                app.max_connections, app.id
            );
            metrics::CONNECTIONS_REJECTED
                .with_label_values(&[&app.id])
                .inc();
            recorder.record_error(
                ErrorKind::AppLimitReached,
                &app.id,
                format!("app cap = {}", app.max_connections),
                None,
                None,
            );
            Box::pin(reject_with(ws_sink, CloseReason::APP_OVER_QUOTA)).await;
            return;
        }
        Err(RejectReason::PerIpLimit) => {
            debug!(
                "per-IP connection cap reached ip={:?} app={}",
                remote_ip, app.id
            );
            metrics::CONNECTIONS_SHED
                .with_label_values(&["per_ip_cap"])
                .inc();
            recorder.record_error(
                ErrorKind::AppLimitReached,
                &app.id,
                format!(
                    "per-IP cap = {} ({remote_ip:?})",
                    connection_tracker.per_ip_max()
                ),
                None,
                None,
            );
            Box::pin(reject_with(ws_sink, CloseReason::IP_OVER_QUOTA)).await;
            return;
        }
        Err(RejectReason::GlobalLimit) => {
            debug!("global connection cap reached, refusing app={}", app.id);
            metrics::CONNECTIONS_SHED
                .with_label_values(&["global_cap"])
                .inc();
            recorder.record_error(
                ErrorKind::GlobalLimitReached,
                &app.id,
                "process cap",
                None,
                None,
            );
            Box::pin(reject_with(ws_sink, CloseReason::SERVER_OVER_CAPACITY)).await;
            return;
        }
    }

    let socket_id = new_socket_id();
    let socket_id_arc: Arc<str> = Arc::from(socket_id.as_str());

    metrics::CONNECTIONS_TOTAL
        .with_label_values(&[&app.id])
        .inc();
    metrics::CONNECTIONS_ACTIVE
        .with_label_values(&[&app.id])
        .inc();
    info!(
        "connect socket={socket_id} app={} ip={:?}",
        app.id, remote_ip
    );
    crate::audit!(
        "connect",
        app_id = %app.id,
        socket_id = %socket_id,
        remote_ip = ?remote_ip,
    );

    // Register this socket in the live-connections view. The Arc<ConnectionEntry>
    // is shared between the registry (for the dashboard list) and the actor
    // (for incrementing subscription_count on subscribe/unsubscribe).
    // Its `inbox` lets anything holding the registry entry (user
    // termination, events for one user) reach this socket's writer.
    let out = Outbox::new(config.client_message_buffer);
    let entry = conn_registry.insert(ConnectionEntry {
        socket_id: socket_id_arc.clone(),
        app_id: app.id.clone(),
        remote_ip,
        connected_at_ms: Utc::now().timestamp_millis(),
        subscription_count: AtomicUsize::new(0),
        user_id: std::sync::Mutex::new(None),
        inbox: out.inbox(),
        watchlist: std::sync::Mutex::new(Vec::new()),
    });

    let last_activity = Arc::new(AtomicU64::new(unix_secs()));

    // One writer task per socket: own frames, channel broadcasts, heartbeat
    // and close signal all go through it.
    let mut write_task = spawn_writer(
        ws_sink,
        out.inbox(),
        WriterConfig {
            app_id: app.id.clone(),
            socket_id: socket_id_arc.clone(),
            last_activity: last_activity.clone(),
            stale_secs: config.activity_timeout_secs * STALE_MULTIPLIER,
            recorder: recorder.clone(),
        },
    );
    let mut writer_done = false;

    let _ = out
        .send(
            ServerEvent::connection_established(&socket_id, config.activity_timeout_secs)
                .to_frame(),
        )
        .await;

    let limiter = build_limiter(&app, &config);
    let client_limiter = build_client_limiter(&app, &config);

    let mut actor = ConnectionActor {
        socket_id: socket_id.clone(),
        socket_id_arc,
        app: app.clone(),
        apps,
        out,
        channel_manager,
        webhook_tx,
        config,
        user_id: None,
        subscribed: HashSet::new(),
        limiter,
        client_limiter,
        last_limit_notice: None,
        recorder: recorder.clone(),
        entry: entry.clone(),
        conn_registry: conn_registry.clone(),
    };

    // ── Reader loop ───────────────────────────────────────────────────────────
    //
    // The `shutdown` branch fires either when the watch value flips to `true`
    // or when the sender is dropped. Either case means "exit the connection
    // gracefully": we send the Pusher 4200 frame so the client knows to
    // reconnect once the server is back, then break. Dropping the actor's
    // `out` makes the writer task write what is queued, send a Close frame,
    // and exit.
    loop {
        // The per-app drain branch sits between the global shutdown and the
        // socket reader so that an app removed from config (or disabled)
        // cleanly closes its sockets without waiting for global shutdown or
        // an idle timeout.
        // We use `async {}` to inline the "no drain channel" case as an
        // infinitely-pending future — keeps the select! shape uniform.
        let app_drain_fired = async {
            match app_drain.as_mut() {
                Some(rx) => {
                    let _ = rx.changed().await;
                    *rx.borrow()
                }
                None => std::future::pending().await,
            }
        };
        tokio::pin!(app_drain_fired);

        tokio::select! {
            biased;

            // The writer exits on socket errors, idle timeout, or after
            // sending a close code (slow client, user terminated).
            _ = &mut write_task => {
                writer_done = true;
                break;
            }

            _ = shutdown.changed() => {
                debug!("shutdown signalled, closing socket={}", actor.socket_id);
                let _ = actor.out.send(SHUTDOWN_FRAME.clone()).await;
                break;
            }

            drain = &mut app_drain_fired => {
                if drain {
                    info!(
                        "per-app drain signalled (app removed or disabled), closing socket={}",
                        actor.socket_id
                    );
                    actor.close_for_drain().await;
                    break;
                }
            }

            frame = ws_source.next() => match frame {
                None | Some(Err(_)) => break,
                Some(Ok(Message::Close(_))) => break,
                Some(Ok(Message::Text(text))) => {
                    if text.len() > actor.config.max_event_payload_kb * 1024 {
                        actor.recorder.record_error(
                            ErrorKind::PayloadTooLarge,
                            &actor.app.id,
                            format!("{} bytes (cap {} KB)", text.len(), actor.config.max_event_payload_kb),
                            None,
                            Some(&actor.socket_id),
                        );
                        let _ = actor.out
                            .send(ServerEvent::error(4201, "Message too large").to_frame())
                            .await;
                        continue;
                    }
                    last_activity.store(unix_secs(), Ordering::Relaxed);
                    metrics::MESSAGES_RECEIVED.with_label_values(&[&actor.app.id]).inc();
                    actor.refresh_app();
                    if actor.rate_limited().await {
                        continue;
                    }
                    // Boxed: the handlers' state is only needed while one
                    // runs, not held by every idle connection.
                    Box::pin(actor.dispatch(&text)).await;
                }
                // WebSocket-level pings: tungstenite answers them itself.
                Some(Ok(Message::Ping(_))) => {
                    last_activity.store(unix_secs(), Ordering::Relaxed);
                }
                Some(Ok(_)) => {} // Binary / Pong frames — ignore
            }
        }
    }

    // ── Cleanup ───────────────────────────────────────────────────────────────
    //
    // 1. Tear down channel subscriptions and bridge tasks.
    // 2. Drop the actor: its `out` tells the writer to write any pending
    //    frames and emit a Close frame on its way out.
    // 3. Await the writer with a hard timeout so a wedged socket can't pin
    //    the connection task forever.
    // 4. Remove from the live-connections registry.
    actor.teardown();
    drop(actor);
    if !writer_done {
        let _ = timeout(Duration::from_secs(WRITE_TIMEOUT_SECS), write_task).await;
    }
    conn_registry.remove(&socket_id);
    connection_tracker.unregister(&app.id, remote_ip);
    metrics::CONNECTIONS_ACTIVE
        .with_label_values(&[&app.id])
        .dec();
    info!("disconnect socket={socket_id} app={}", app.id);
    crate::audit!(
        "disconnect",
        app_id = %app.id,
        socket_id = %socket_id,
    );
}

// ── ConnectionActor ───────────────────────────────────────────────────────────

struct ConnectionActor {
    socket_id: String,
    socket_id_arc: Arc<str>,
    /// This app's config as of the last inbound frame (see `refresh_app`).
    app: Arc<AppConfig>,
    apps: Arc<AppRegistry>,
    /// The writer's inbox: this socket's own frames and its subscription
    /// changes. Dropped with the actor, which closes the socket.
    out: Outbox,
    channel_manager: Arc<ChannelManager>,
    webhook_tx: mpsc::Sender<WebhookJob>,
    config: Arc<Config>,
    /// Set by a successful `pusher:signin`.
    user_id: Option<String>,
    subscribed: HashSet<String>,
    limiter: Option<Limiter>,
    /// `client-*` events per second (see `max_client_events_per_second`).
    client_limiter: Limiter,
    /// Last time a rate-limit error was sent/recorded for this socket; at
    /// most one per second, so a flood doesn't get a reply per message.
    last_limit_notice: Option<std::time::Instant>,
    recorder: Arc<Recorder>,
    /// Shared with the dashboard's connection registry — bumping this
    /// counter on subscribe makes the live view accurate without a callback.
    entry: Arc<ConnectionEntry>,
    /// Signed-in users and watchlists.
    conn_registry: Arc<ConnectionRegistry>,
}

impl ConnectionActor {
    /// Pick up a reloaded config for this app: a rotated secret, client
    /// events toggled, `channel_allow`, `max_channels`, webhooks, the rate
    /// limit. The registry swaps an app's `Arc` only when its config changed,
    /// so this is one lookup and a pointer compare. A removed app keeps its
    /// last config; the drain signal closes the socket.
    fn refresh_app(&mut self) {
        let Some(current) = self.apps.get_by_id(&self.app.id) else {
            return;
        };
        if Arc::ptr_eq(&current, &self.app) {
            return;
        }
        let rate_changed = current.rate_limit != self.app.rate_limit;
        let client_rate_changed =
            current.max_client_events_per_second != self.app.max_client_events_per_second;
        self.app = current;
        if rate_changed {
            self.limiter = build_limiter(&self.app, &self.config);
        }
        if client_rate_changed {
            self.client_limiter = build_client_limiter(&self.app, &self.config);
        }
    }

    /// The app was removed or disabled by a reload: close with 4001 / 4003
    /// so SDKs stop, instead of reconnecting at once only to be refused. If
    /// it was enabled again in the meantime, ask the client to reconnect.
    async fn close_for_drain(&self) {
        let reason = match self.apps.get_by_id(&self.app.id) {
            None => CloseReason::APP_NOT_FOUND,
            Some(app) if !app.enabled => CloseReason::APP_DISABLED,
            Some(_) => {
                let _ = self.out.send(SHUTDOWN_FRAME.clone()).await;
                return;
            }
        };
        let error = ServerEvent::error(u32::from(reason.code), reason.reason).to_frame();
        let _ = self.out.send(error).await;
        self.entry.close_with(reason);
    }

    /// Whether to send/record a rate-limit notice now (at most once a second).
    fn limit_notice_due(&mut self) -> bool {
        let now = std::time::Instant::now();
        let due = self
            .last_limit_notice
            .is_none_or(|t| now.duration_since(t) >= Duration::from_secs(1));
        if due {
            self.last_limit_notice = Some(now);
        }
        due
    }

    /// `true` if this frame is over the per-connection rate limit and must
    /// be dropped. The client is told (and the error recorded) at most once
    /// a second.
    async fn rate_limited(&mut self) -> bool {
        let limited = self
            .limiter
            .as_ref()
            .is_some_and(|lim| lim.check().is_err());
        if !limited {
            return false;
        }
        metrics::RATE_LIMIT_HITS
            .with_label_values(&[&self.app.id])
            .inc();
        if self.limit_notice_due() {
            let effective = self
                .app
                .rate_limit
                .as_ref()
                .unwrap_or(&self.config.rate_limit);
            self.recorder.record_error(
                ErrorKind::RateLimit,
                &self.app.id,
                format!("limit = {}/s", effective.max_messages_per_second),
                None,
                Some(&self.socket_id),
            );
            let _ = self
                .out
                .send(ServerEvent::error(4200, "Rate limit exceeded").to_frame())
                .await;
        }
        true
    }

    async fn dispatch(&mut self, text: &str) {
        let event: ClientEvent = match serde_json::from_str(text) {
            Ok(e) => e,
            Err(e) => {
                self.recorder.record_error(
                    ErrorKind::InvalidJson,
                    &self.app.id,
                    e.to_string(),
                    None,
                    Some(&self.socket_id),
                );
                let _ = self
                    .out
                    .send(ServerEvent::error(4200, "Invalid JSON").to_frame())
                    .await;
                return;
            }
        };

        debug!("event={} socket={}", event.event, self.socket_id);

        match event.event.as_str() {
            "pusher:ping" => {
                let _ = self.out.send(ServerEvent::pong().to_frame()).await;
            }
            // A client's answer to our ping: activity is already recorded.
            "pusher:pong" => {}
            "pusher:subscribe" => self.on_subscribe(&event).await,
            "pusher:signin" => self.on_signin(&event).await,
            "pusher:unsubscribe" => {
                // pusher-js sends `{"data":{"channel":…}}`; accept a
                // top-level `channel` too.
                let ch = event
                    .channel
                    .clone()
                    .or_else(|| unsubscribe_channel_name(event.data.as_ref()));
                if let Some(ch) = ch {
                    self.unsubscribe_channel(&ch);
                }
            }
            name if name.starts_with("client-") => {
                if !self.app.enable_client_messages {
                    let _ = self
                        .out
                        .send(ServerEvent::error(4301, "Client messages are disabled").to_frame())
                        .await;
                } else if self.client_limiter.check().is_err() {
                    // Each client event fans out to every subscriber, so it
                    // has its own, lower limit (Pusher: 10/s, error 4301).
                    metrics::RATE_LIMIT_HITS
                        .with_label_values(&[&self.app.id])
                        .inc();
                    if self.limit_notice_due() {
                        self.recorder.record_error(
                            ErrorKind::RateLimit,
                            &self.app.id,
                            "client events over max_client_events_per_second",
                            event.channel.as_deref(),
                            Some(&self.socket_id),
                        );
                        let _ = self
                            .out
                            .send(
                                ServerEvent::error(4301, "Client event rejected due to rate limit")
                                    .to_frame(),
                            )
                            .await;
                    }
                } else {
                    self.relay_client_event(&event);
                }
            }
            // Unknown events are ignored (Pusher protocol); debug only, so
            // clients can't flood the logs.
            _ => debug!("unknown event '{}' socket={}", event.event, self.socket_id),
        }
    }

    async fn on_subscribe(&mut self, event: &ClientEvent) {
        if self.subscribed.len() >= self.config.max_subscriptions_per_connection {
            self.recorder.record_error(
                ErrorKind::SubscribeFailed,
                &self.app.id,
                format!(
                    "max subs per connection ({})",
                    self.config.max_subscriptions_per_connection
                ),
                None,
                Some(&self.socket_id),
            );
            let _ = self
                .out
                .send(
                    ServerEvent::error(4004, "Max subscriptions per connection exceeded")
                        .to_frame(),
                )
                .await;
            return;
        }

        let sub_data: SubscribeData = match event
            .data
            .as_ref()
            .and_then(|d| serde_json::from_value(d.clone()).ok())
        {
            Some(d) => d,
            None => {
                self.recorder.record_error(
                    ErrorKind::SubscribeFailed,
                    &self.app.id,
                    "invalid subscribe data shape",
                    None,
                    Some(&self.socket_id),
                );
                let _ = self
                    .out
                    .send(ServerEvent::error(4200, "Invalid subscribe data").to_frame())
                    .await;
                return;
            }
        };

        let channel = sub_data.channel.clone();

        if channel.len() > self.config.max_channel_name_length {
            self.recorder.record_error(
                ErrorKind::SubscribeFailed,
                &self.app.id,
                format!("channel name too long ({} bytes)", channel.len()),
                Some(&channel),
                Some(&self.socket_id),
            );
            let _ = self
                .out
                .send(ServerEvent::subscription_error(&channel, "Channel name too long").to_frame())
                .await;
            return;
        }

        if !ChannelType::is_valid_name(&channel) {
            self.recorder.record_error(
                ErrorKind::SubscribeFailed,
                &self.app.id,
                "invalid channel name",
                Some(&channel),
                Some(&self.socket_id),
            );
            let _ = self
                .out
                .send(ServerEvent::subscription_error(&channel, "Invalid channel name").to_frame())
                .await;
            return;
        }

        // ── `#` channels: only your own #server-to-user-{id} ─────────────────
        match ChannelType::from_name(&channel) {
            ChannelType::ServerToUser => {
                let id = ChannelType::server_to_user_id(&channel);
                if id.is_none() || id != self.user_id.as_deref() {
                    let _ = self
                        .out
                        .send(
                            ServerEvent::subscription_error(
                                &channel,
                                "Sign in as this user to subscribe",
                            )
                            .to_frame(),
                        )
                        .await;
                    return;
                }
            }
            ChannelType::Reserved => {
                let _ = self
                    .out
                    .send(
                        ServerEvent::subscription_error(&channel, "Reserved channel name")
                            .to_frame(),
                    )
                    .await;
                return;
            }
            _ => {}
        }

        // ── Per-app channel-name allowlist ────────────────────────────────────
        // (A signed-in user's own channel is always allowed.)
        if ChannelType::from_name(&channel) != ChannelType::ServerToUser
            && !self.app.channel_allowed(&channel)
        {
            self.recorder.record_error(
                ErrorKind::SubscribeFailed,
                &self.app.id,
                "channel name not in this app's allowlist",
                Some(&channel),
                Some(&self.socket_id),
            );
            let _ = self
                .out
                .send(
                    ServerEvent::subscription_error(&channel, "Channel not allowed for this app")
                        .to_frame(),
                )
                .await;
            return;
        }

        // Idempotent — already subscribed
        if self.subscribed.contains(&channel) {
            return;
        }

        // ── Per-app channel cap ───────────────────────────────────────────────
        //
        // Only counts NEW channels: if another connection already holds this
        // channel name we let the subscribe through (just adding a subscriber,
        // not a channel). Racy under concurrent first-subscribes, but the worst
        // case is going slightly over cap, not a crash.
        if self.app.max_channels > 0 {
            let already_live = self
                .channel_manager
                .channel_info(&self.app.id, &channel)
                .subscriber_count
                > 0;
            if !already_live {
                let current = self.channel_manager.app_channel_count(&self.app.id);
                if current >= self.app.max_channels {
                    self.recorder.record_error(
                        ErrorKind::SubscribeFailed,
                        &self.app.id,
                        format!(
                            "app channel cap reached ({}/{})",
                            current, self.app.max_channels
                        ),
                        Some(&channel),
                        Some(&self.socket_id),
                    );
                    let _ = self
                        .out
                        .send(
                            ServerEvent::subscription_error(&channel, "App channel cap reached")
                                .to_frame(),
                        )
                        .await;
                    return;
                }
            }
        }

        let ch_type = ChannelType::from_name(&channel);

        // ── Auth check ────────────────────────────────────────────────────────
        if ch_type.requires_auth() {
            let auth = sub_data.auth.as_deref().unwrap_or("");
            let sig = auth.split_once(':').map(|x| x.1).unwrap_or("");
            let expected = sign_channel_auth(
                &self.app.secret,
                &self.socket_id,
                &channel,
                sub_data.channel_data.as_deref(),
            );
            if !constant_time_eq(expected.as_bytes(), sig.as_bytes()) {
                metrics::AUTH_FAILURES
                    .with_label_values(&[&self.app.id])
                    .inc();
                self.recorder.record_error(
                    ErrorKind::AuthFailure,
                    &self.app.id,
                    "bad HMAC on subscribe",
                    Some(&channel),
                    Some(&self.socket_id),
                );
                let _ = self
                    .out
                    .send(
                        ServerEvent::subscription_error(&channel, "Invalid auth signature")
                            .to_frame(),
                    )
                    .await;
                return;
            }
        }

        // ── Presence member ───────────────────────────────────────────────────
        let presence_member = if ch_type == ChannelType::Presence {
            sub_data.channel_data.as_deref().and_then(|raw| {
                serde_json::from_str::<Value>(raw).ok().and_then(|v| {
                    // Laravel and others send integer ids; accept both.
                    let user_id = match &v["user_id"] {
                        Value::String(s) if !s.is_empty() => s.clone(),
                        Value::Number(n) => n.to_string(),
                        _ => return None,
                    };
                    Some(PresenceMember {
                        user_id,
                        user_info: v["user_info"].clone(),
                    })
                })
            })
        } else {
            None
        };

        // Presence needs a member: without a valid `user_id` the socket would
        // receive presence events while appearing in nobody's member list.
        if ch_type == ChannelType::Presence && presence_member.is_none() {
            self.recorder.record_error(
                ErrorKind::SubscribeFailed,
                &self.app.id,
                "presence subscribe without valid channel_data.user_id",
                Some(&channel),
                Some(&self.socket_id),
            );
            let _ = self
                .out
                .send(
                    ServerEvent::subscription_error(&channel, "Invalid presence channel_data")
                        .to_frame(),
                )
                .await;
            return;
        }

        // ── Presence member cap ───────────────────────────────────────────────
        if ch_type == ChannelType::Presence {
            let count = self
                .channel_manager
                .presence_user_count(&self.app.id, &channel);
            let cap = self
                .app
                .max_presence_members
                .unwrap_or(self.config.max_presence_members);
            if count >= cap {
                self.recorder.record_error(
                    ErrorKind::SubscribeFailed,
                    &self.app.id,
                    format!("presence channel full ({count}/{cap})"),
                    Some(&channel),
                    Some(&self.socket_id),
                );
                let _ = self
                    .out
                    .send(
                        ServerEvent::subscription_error(&channel, "Presence channel is full")
                            .to_frame(),
                    )
                    .await;
                return;
            }
        }

        // ── Subscribe ────────────────────────────────────────────────
        let sub = self.channel_manager.subscribe(
            &self.app.id,
            &channel,
            &self.socket_id,
            presence_member,
        );

        self.out.subscribe(channel.clone(), sub.rx);
        self.subscribed.insert(channel.clone());
        self.count_changed(&channel);
        self.entry
            .subscription_count
            .fetch_add(1, Ordering::Relaxed);

        crate::audit!(
            "subscribe",
            app_id = %self.app.id,
            socket_id = %self.socket_id,
            channel = %channel,
            channel_type = ch_type.label(),
        );

        metrics::SUBSCRIPTIONS_TOTAL
            .with_label_values(&[&self.app.id, ch_type.label()])
            .inc();

        // ── subscription_succeeded ────────────────────────────────────────────
        let data = if ch_type == ChannelType::Presence {
            let info = self.channel_manager.channel_info(&self.app.id, &channel);
            let members = info.presence.unwrap_or_default();
            let hash: serde_json::Map<String, Value> = members
                .iter()
                .map(|m| (m.user_id.clone(), m.user_info.clone()))
                .collect();
            serde_json::json!({
                "presence": {
                    "count": members.len(),
                    "ids": members.iter().map(|m| &m.user_id).collect::<Vec<_>>(),
                    "hash": hash,
                }
            })
        } else {
            serde_json::json!({})
        };

        let _ = self
            .out
            .send(ServerEvent::subscription_succeeded(&channel, data).to_frame())
            .await;

        // ── Cache channels: replay the last event, or report a miss ──────────
        if ChannelType::is_cache(&channel) {
            match self.channel_manager.cached(&self.app.id, &channel) {
                Some(frame) => {
                    let _ = self.out.send(frame).await;
                }
                None => {
                    let _ = self
                        .out
                        .send(ServerEvent::cache_miss(&channel).to_frame())
                        .await;
                    self.fire_webhook(WebhookEvent::new("cache_miss", &channel));
                }
            }
        }

        // ── channel_occupied webhook (exactly one subscriber sees `occupied`) ─
        if sub.occupied {
            self.fire_lifecycle_webhook("channel_occupied", &channel);
        }
        if let Some(user_id) = sub.member_added {
            self.fire_webhook(WebhookEvent {
                user_id: Some(user_id),
                ..WebhookEvent::new("member_added", &channel)
            });
        }
    }

    /// `pusher:signin` (Pusher user authentication). `data.auth` must be
    /// `key:HMAC-SHA256(secret, "{socket_id}::user::{user_data}")`, signed by
    /// the app's backend, and `user_data` must be JSON with a non-empty `id`.
    async fn on_signin(&mut self, event: &ClientEvent) {
        let data = match event.data.as_ref() {
            Some(Value::String(raw)) => serde_json::from_str::<Value>(raw).unwrap_or_default(),
            Some(v) => v.clone(),
            None => Value::Null,
        };
        let auth = data["auth"].as_str().unwrap_or("");
        let user_data = data["user_data"].as_str().unwrap_or("");

        let expected = format!(
            "{}:{}",
            self.app.key,
            hmac_sha256(
                &self.app.secret,
                &format!("{}::user::{user_data}", self.socket_id)
            )
        );
        let parsed = serde_json::from_str::<Value>(user_data).ok();
        let user_id = parsed
            .as_ref()
            .and_then(|v| user_id_of(&v["id"]))
            // The id becomes part of `#server-to-user-{id}`.
            .filter(|id| is_valid_id(id));
        let watchlist = parsed
            .as_ref()
            .and_then(|v| parse_watchlist(&v["watchlist"]));

        let (user_id, watchlist) = match (user_id, watchlist) {
            (Some(id), Some(watchlist))
                if constant_time_eq(expected.as_bytes(), auth.as_bytes()) =>
            {
                (id, watchlist)
            }
            _ => {
                metrics::AUTH_FAILURES
                    .with_label_values(&[&self.app.id])
                    .inc();
                self.recorder.record_error(
                    ErrorKind::AuthFailure,
                    &self.app.id,
                    "bad pusher:signin (signature or user_data)",
                    None,
                    Some(&self.socket_id),
                );
                let _ = self
                    .out
                    .send(ServerEvent::error(4009, "Invalid user authentication").to_frame())
                    .await;
                self.entry.close_with(CloseReason::UNAUTHORIZED);
                return;
            }
        };

        // Signing in again as someone else drops the previous user channel.
        if let Some(old) = self.user_id.take() {
            if old != user_id {
                self.unsubscribe_channel(&format!("{SERVER_TO_USER_PREFIX}{old}"));
            }
        }
        let online = self.conn_registry.sign_in(&self.entry, &user_id, watchlist);
        self.user_id = Some(user_id.clone());
        crate::audit!(
            "signin",
            app_id = %self.app.id,
            socket_id = %self.socket_id,
            user_id = %user_id,
        );
        let _ = self
            .out
            .send(ServerEvent::signin_success(user_data).to_frame())
            .await;
        // Watched users already online (Pusher sends this right after sign-in).
        if let Some(frame) = online {
            let _ = self.out.send(frame).await;
        }
    }

    fn relay_client_event(&self, event: &ClientEvent) {
        let channel = match event.channel.as_deref() {
            Some(c) => c,
            None => return,
        };
        // Client events are only valid on private / presence channels the
        // sender has actually (authenticated and) subscribed to.
        if !ChannelType::from_name(channel).allows_client_events()
            || !self.subscribed.contains(channel)
        {
            self.recorder.record_error(
                ErrorKind::SubscribeFailed,
                &self.app.id,
                "client event on a channel the socket is not subscribed to",
                Some(channel),
                Some(&self.socket_id),
            );
            return;
        }
        // On presence channels Pusher tells receivers who sent the event
        // (`user_id`, surfaced by pusher-js as `metadata.user_id`).
        let sender_user_id =
            self.channel_manager
                .presence_user_id(&self.app.id, channel, &self.socket_id);
        let mut frame = serde_json::json!({
            "event":   event.event,
            "channel": channel,
            "data":    event.data,
        });
        if let Some(uid) = &sender_user_id {
            frame["user_id"] = Value::String(uid.clone());
        }
        let payload_str = frame.to_string();
        let size = payload_str.len();
        metrics::MESSAGES_PUBLISHED
            .with_label_values(&[&self.app.id, ChannelType::from_name(channel).label()])
            .inc();
        self.recorder.record_event(
            &self.app.id,
            channel,
            &event.event,
            size,
            EventSource::Client,
            Some(&self.socket_id),
        );
        self.channel_manager.publish(
            &self.app.id,
            channel,
            ChannelMessage::excluding(Frame::from(payload_str), self.socket_id_arc.clone()),
        );
        self.fire_webhook(WebhookEvent {
            event: Some(event.event.clone()),
            data: event.data.as_ref().map(|d| match d {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            }),
            socket_id: Some(self.socket_id.clone()),
            user_id: sender_user_id,
            ..WebhookEvent::new("client_event", channel)
        });
    }

    fn unsubscribe_channel(&mut self, channel: &str) {
        if self.subscribed.remove(channel) {
            self.out.unsubscribe(channel.to_string());
            self.entry
                .subscription_count
                .fetch_sub(1, Ordering::Relaxed);
            let outcome = self
                .channel_manager
                .unsubscribe(&self.app.id, channel, &self.socket_id);
            crate::audit!(
                "unsubscribe",
                app_id = %self.app.id,
                socket_id = %self.socket_id,
                channel = %channel,
            );
            self.fire_unsubscribe_webhooks(channel, outcome);
        }
    }

    fn teardown(&mut self) {
        self.refresh_app();
        // Collect first to release the mutable borrow on `subscribed` before
        // calling `fire_lifecycle_webhook` which needs an immutable `self`.
        let channels: Vec<String> = self.subscribed.drain().collect();
        for channel in channels {
            let outcome = self
                .channel_manager
                .unsubscribe(&self.app.id, &channel, &self.socket_id);
            self.fire_unsubscribe_webhooks(&channel, outcome);
        }
    }

    /// A socket joined or left `channel`: its subscription count changed.
    fn count_changed(&self, channel: &str) {
        if self.app.subscription_count && subscription_count::counted(channel) {
            self.channel_manager
                .mark_count_changed(&self.app.id, channel);
        }
    }

    fn fire_unsubscribe_webhooks(&self, channel: &str, outcome: Unsubscribed) {
        self.count_changed(channel);
        if let Some(user_id) = outcome.member_removed {
            self.fire_webhook(WebhookEvent {
                user_id: Some(user_id),
                ..WebhookEvent::new("member_removed", channel)
            });
        }
        if outcome.vacant {
            self.fire_lifecycle_webhook("channel_vacated", channel);
        }
    }

    fn fire_lifecycle_webhook(&self, event_name: &str, channel: &str) {
        self.fire_webhook(WebhookEvent::new(event_name, channel));
    }

    /// Queue `event` for this app's webhooks that subscribe to it.
    fn fire_webhook(&self, event: WebhookEvent) {
        webhook::dispatch(
            &self.app,
            &self.webhook_tx,
            &self.recorder,
            event,
            Some(&self.socket_id),
        );
    }
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// A user id from `user_data`: a string, or a number (Laravel's default).
fn user_id_of(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

/// `user_data.watchlist`: up to `MAX_WATCHLIST` valid user ids, duplicates
/// dropped. Absent means empty; anything malformed is `None` (sign-in fails).
fn parse_watchlist(v: &Value) -> Option<Vec<String>> {
    let items = match v {
        Value::Null => return Some(Vec::new()),
        Value::Array(items) if items.len() <= MAX_WATCHLIST => items,
        _ => return None,
    };
    let mut seen = HashSet::new();
    let mut ids = Vec::with_capacity(items.len());
    for item in items {
        let id = user_id_of(item).filter(|id| is_valid_id(id))?;
        if seen.insert(id.clone()) {
            ids.push(id);
        }
    }
    Some(ids)
}

/// Channel name from a `pusher:unsubscribe` payload's `data`, which pusher-js
/// sends either as an object or as a JSON-encoded string.
fn unsubscribe_channel_name(data: Option<&Value>) -> Option<String> {
    let obj = match data? {
        Value::String(raw) => serde_json::from_str::<Value>(raw).ok()?,
        other => other.clone(),
    };
    obj.get("channel")?.as_str().map(str::to_string)
}

fn build_client_limiter(app: &AppConfig, config: &Config) -> Limiter {
    new_limiter(
        app.max_client_events_per_second
            .unwrap_or(config.max_client_events_per_second),
    )
}

/// Refuse a connection: a `pusher:error` for SDKs that surface it, then a
/// close frame whose code tells Pusher SDKs whether to reconnect (4001, 4003,
/// 4004: no; 4100: yes, with backoff). Without a close code SDKs reconnect
/// promptly, which turns a server at capacity into a storm.
pub async fn reject(socket: WebSocket, reason: CloseReason) {
    reject_with(socket.split().0, reason).await;
}

async fn reject_with(mut sink: SplitSink<WebSocket, Message>, reason: CloseReason) {
    let error = ServerEvent::error(u32::from(reason.code), reason.reason).to_frame();
    let _ = sink.send(Message::Text(error)).await;
    let close = Message::Close(Some(CloseFrame {
        code: reason.code,
        reason: reason.reason.into(),
    }));
    let _ = timeout(Duration::from_secs(WRITE_TIMEOUT_SECS), sink.send(close)).await;
}

/// Per-app `rate_limit` override wins over the global one, so chatty apps get
/// their own budget without affecting neighbors.
fn build_limiter(app: &AppConfig, config: &Config) -> Option<Limiter> {
    let rate = app.rate_limit.as_ref().unwrap_or(&config.rate_limit);
    rate.enabled
        .then(|| new_limiter(rate.max_messages_per_second))
}

fn new_socket_id() -> String {
    use rand::Rng;
    let mut rng = rand::thread_rng();
    format!(
        "{}.{}",
        rng.gen_range(100_000_000u32..999_999_999),
        rng.gen_range(100_000_000u32..999_999_999),
    )
}

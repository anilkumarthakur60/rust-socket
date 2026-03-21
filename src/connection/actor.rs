use crate::{
    channel::{ChannelManager, Unsubscribed},
    config::{AppConfig, Config},
    connection::{
        bridge::spawn_bridge,
        tracker::{ConnectionTracker, RejectReason},
    },
    crypto::{constant_time_eq, sign_channel_auth},
    metrics,
    observability::{ConnectionEntry, ConnectionRegistry, ErrorKind, EventSource, Recorder},
    protocol::{
        ChannelMessage, ChannelType, ClientEvent, PresenceMember, ServerEvent, SubscribeData,
    },
    pubsub::webhook::{WebhookEvent, WebhookJob},
    rate_limiter::{new_limiter, Limiter},
};
use axum::extract::ws::{Message, WebSocket};
use chrono::Utc;
use futures_util::{stream::SplitSink, SinkExt, StreamExt};
use once_cell::sync::Lazy;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{interval, timeout, Duration},
};
use tracing::{debug, info, warn};

const HEARTBEAT_SECS: u64 = 60;
const WRITE_TIMEOUT_SECS: u64 = 10;
const STALE_MULTIPLIER: u64 = 2; // stale after activity_timeout_secs × 2

/// Shared heartbeat ping frame. One allocation for the whole process instead
/// of one per heartbeat per connection (~1 M/min at full scale).
static PING_FRAME: Lazy<Arc<str>> = Lazy::new(|| Arc::from(r#"{"event":"pusher:ping"}"#));

/// Pusher protocol error 4200 — server is shutting down or asking the client
/// to reconnect to another node. Generated once at startup.
static SHUTDOWN_FRAME: Lazy<Arc<str>> =
    Lazy::new(|| ServerEvent::error(4200, "Server is restarting, please reconnect").to_arc_str());

// ── Entry point ───────────────────────────────────────────────────────────────

// 10 args is past clippy's 7-arg threshold but bundling them into a config
// struct just to satisfy the lint trades clarity for ceremony — every field
// is genuinely independent state owned by the caller.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    socket: WebSocket,
    app: AppConfig,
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
            warn!(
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
            let (mut sink, _) = socket.split();
            let msg = ServerEvent::error(4004, "Connection limit exceeded").to_arc_str();
            let _ = sink
                .send(Message::Text(msg.as_ref().to_string().into()))
                .await;
            let _ = sink.close().await;
            return;
        }
        Err(RejectReason::PerIpLimit) => {
            warn!(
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
            let (mut sink, _) = socket.split();
            let msg =
                ServerEvent::error(4004, "Connection limit exceeded for source IP").to_arc_str();
            let _ = sink
                .send(Message::Text(msg.as_ref().to_string().into()))
                .await;
            let _ = sink.close().await;
            return;
        }
        Err(RejectReason::GlobalLimit) => {
            warn!("global connection cap reached, refusing app={}", app.id);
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
            let (mut sink, _) = socket.split();
            let msg = ServerEvent::error(4100, "Server over capacity, retry later").to_arc_str();
            let _ = sink
                .send(Message::Text(msg.as_ref().to_string().into()))
                .await;
            let _ = sink.close().await;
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
    let entry = conn_registry.insert(ConnectionEntry {
        socket_id: socket_id_arc.clone(),
        app_id: app.id.clone(),
        remote_ip,
        connected_at_ms: Utc::now().timestamp_millis(),
        subscription_count: AtomicUsize::new(0),
    });

    let (personal_tx, personal_rx) = mpsc::channel::<Arc<str>>(config.client_message_buffer);
    let last_activity = Arc::new(AtomicU64::new(unix_secs()));
    let (ws_sink, mut ws_source) = socket.split();

    // Merged writer + heartbeat — one task instead of two saves ~1 M tasks
    // at full scale (≈ 100–200 MB at 1 M connections).
    let write_task = spawn_writer(
        ws_sink,
        personal_rx,
        last_activity.clone(),
        config.activity_timeout_secs * STALE_MULTIPLIER,
    );

    let _ = personal_tx
        .send(
            ServerEvent::connection_established(&socket_id, config.activity_timeout_secs)
                .to_arc_str(),
        )
        .await;

    // Per-app `rate_limit` override wins over the global one. Falling back to
    // the global means quiet apps don't have to declare anything; chatty apps
    // get their own budget without affecting neighbors.
    let effective_rate = app.rate_limit.as_ref().unwrap_or(&config.rate_limit);
    let limiter = effective_rate
        .enabled
        .then(|| new_limiter(effective_rate.max_messages_per_second));

    let mut actor = ConnectionActor {
        socket_id: socket_id.clone(),
        socket_id_arc,
        app: app.clone(),
        personal_tx,
        channel_manager,
        webhook_tx,
        config,
        bridge_handles: HashMap::new(),
        subscribed: HashSet::new(),
        limiter,
        recorder: recorder.clone(),
        entry: entry.clone(),
    };

    // ── Reader loop ───────────────────────────────────────────────────────────
    //
    // The `shutdown` branch fires either when the watch value flips to `true`
    // or when the sender is dropped. Either case means "exit the connection
    // gracefully": we send the Pusher 4200 frame so the client knows to
    // reconnect (potentially to another node), then break. Dropping the
    // reader's `personal_tx` causes the writer task to drain its queue,
    // send a Close frame, and exit.
    loop {
        // The per-app drain branch sits between the global shutdown and the
        // socket reader so that an app removed from `apps.d/` cleanly closes
        // its sockets without waiting for global shutdown or an idle timeout.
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

            _ = shutdown.changed() => {
                debug!("shutdown signalled, closing socket={}", actor.socket_id);
                let _ = actor.personal_tx.send(SHUTDOWN_FRAME.clone()).await;
                break;
            }

            drain = &mut app_drain_fired => {
                if drain {
                    info!(
                        "per-app drain signalled (app removed from config), closing socket={}",
                        actor.socket_id
                    );
                    let _ = actor.personal_tx.send(SHUTDOWN_FRAME.clone()).await;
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
                        let _ = actor.personal_tx
                            .send(ServerEvent::error(4201, "Message too large").to_arc_str())
                            .await;
                        continue;
                    }
                    last_activity.store(unix_secs(), Ordering::Relaxed);
                    metrics::MESSAGES_RECEIVED.with_label_values(&[&actor.app.id]).inc();
                    if actor.rate_limited().await {
                        continue;
                    }
                    actor.dispatch(&text).await;
                }
                Some(Ok(Message::Ping(_))) => {
                    last_activity.store(unix_secs(), Ordering::Relaxed);
                    let _ = actor.personal_tx.send(ServerEvent::pong().to_arc_str()).await;
                }
                Some(Ok(_)) => {} // Binary / Pong frames — ignore
            }
        }
    }

    // ── Cleanup ───────────────────────────────────────────────────────────────
    //
    // 1. Tear down channel subscriptions and bridge tasks.
    // 2. Drop the actor (releases personal_tx) so the writer's rx.recv()
    //    returns None — the writer then drains any pending frames and emits
    //    a Close frame on its way out.
    // 3. Await the writer with a hard timeout so a wedged socket can't pin
    //    the connection task forever.
    // 4. Remove from the live-connections registry.
    actor.teardown();
    drop(actor);
    let _ = timeout(Duration::from_secs(WRITE_TIMEOUT_SECS), write_task).await;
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
    app: AppConfig,
    personal_tx: mpsc::Sender<Arc<str>>,
    channel_manager: Arc<ChannelManager>,
    webhook_tx: mpsc::Sender<WebhookJob>,
    config: Arc<Config>,
    bridge_handles: HashMap<String, JoinHandle<()>>,
    subscribed: HashSet<String>,
    limiter: Option<Limiter>,
    recorder: Arc<Recorder>,
    /// Shared with the dashboard's connection registry — bumping this
    /// counter on subscribe makes the live view accurate without a callback.
    entry: Arc<ConnectionEntry>,
}

impl ConnectionActor {
    async fn rate_limited(&self) -> bool {
        if let Some(ref lim) = self.limiter {
            if lim.check().is_err() {
                metrics::RATE_LIMIT_HITS
                    .with_label_values(&[&self.app.id])
                    .inc();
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
                    .personal_tx
                    .send(ServerEvent::error(4200, "Rate limit exceeded").to_arc_str())
                    .await;
                return true;
            }
        }
        false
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
                    .personal_tx
                    .send(ServerEvent::error(4200, "Invalid JSON").to_arc_str())
                    .await;
                return;
            }
        };

        debug!("event={} socket={}", event.event, self.socket_id);

        match event.event.as_str() {
            "pusher:ping" | "pusher:pong" => {
                let _ = self
                    .personal_tx
                    .send(ServerEvent::pong().to_arc_str())
                    .await;
            }
            "pusher:subscribe" => self.on_subscribe(&event).await,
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
                        .personal_tx
                        .send(ServerEvent::error(4301, "Client messages are disabled").to_arc_str())
                        .await;
                } else {
                    self.relay_client_event(&event);
                }
            }
            _ => warn!("unknown event '{}' socket={}", event.event, self.socket_id),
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
                .personal_tx
                .send(
                    ServerEvent::error(4004, "Max subscriptions per connection exceeded")
                        .to_arc_str(),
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
                    .personal_tx
                    .send(ServerEvent::error(4200, "Invalid subscribe data").to_arc_str())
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
                .personal_tx
                .send(
                    ServerEvent::subscription_error(&channel, "Channel name too long").to_arc_str(),
                )
                .await;
            return;
        }

        // ── Per-app channel-name allowlist ────────────────────────────────────
        if !self.app.channel_allowed(&channel) {
            self.recorder.record_error(
                ErrorKind::SubscribeFailed,
                &self.app.id,
                "channel name not in this app's allowlist",
                Some(&channel),
                Some(&self.socket_id),
            );
            let _ = self
                .personal_tx
                .send(
                    ServerEvent::subscription_error(&channel, "Channel not allowed for this app")
                        .to_arc_str(),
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
                let current = self.channel_manager.app_channels(&self.app.id).len();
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
                        .personal_tx
                        .send(
                            ServerEvent::subscription_error(&channel, "App channel cap reached")
                                .to_arc_str(),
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
                    .personal_tx
                    .send(
                        ServerEvent::subscription_error(&channel, "Invalid auth signature")
                            .to_arc_str(),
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

        // ── Presence member cap ───────────────────────────────────────────────
        if ch_type == ChannelType::Presence {
            let count = self
                .channel_manager
                .channel_info(&self.app.id, &channel)
                .presence
                .map(|p| p.len())
                .unwrap_or(0);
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
                    .personal_tx
                    .send(
                        ServerEvent::subscription_error(&channel, "Presence channel is full")
                            .to_arc_str(),
                    )
                    .await;
                return;
            }
        }

        // ── Subscribe + bridge ────────────────────────────────────────────────
        let (broadcast_rx, member_added) = self.channel_manager.subscribe(
            &self.app.id,
            &channel,
            &self.socket_id,
            presence_member,
        );

        let bridge = spawn_bridge(
            broadcast_rx,
            self.personal_tx.clone(),
            self.socket_id_arc.clone(),
            self.app.id.clone(),
        );
        self.bridge_handles.insert(channel.clone(), bridge);
        self.subscribed.insert(channel.clone());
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
            .personal_tx
            .send(ServerEvent::subscription_succeeded(&channel, data).to_arc_str())
            .await;

        // ── channel_occupied webhook (first subscriber only) ──────────────────
        let info = self.channel_manager.channel_info(&self.app.id, &channel);
        if info.subscriber_count == 1 {
            self.fire_lifecycle_webhook("channel_occupied", &channel);
        }
        if let Some(user_id) = member_added {
            self.fire_webhook(WebhookEvent {
                user_id: Some(user_id),
                ..WebhookEvent::new("member_added", &channel)
            });
        }
    }

    fn relay_client_event(&self, event: &ClientEvent) {
        let channel = match event.channel.as_deref() {
            Some(c) => c,
            None => return,
        };
        // Client events are only valid on private / presence channels the
        // sender has actually (authenticated and) subscribed to.
        if ChannelType::from_name(channel) == ChannelType::Public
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
        let payload_str = serde_json::json!({
            "event":   event.event,
            "channel": channel,
            "data":    event.data,
        })
        .to_string();
        let size = payload_str.len();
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
            ChannelMessage::excluding(Arc::from(payload_str.as_str()), self.socket_id_arc.clone()),
        );
        self.fire_webhook(WebhookEvent {
            event: Some(event.event.clone()),
            data: event.data.as_ref().map(|d| match d {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            }),
            socket_id: Some(self.socket_id.clone()),
            user_id: self
                .channel_manager
                .presence_user_id(&self.app.id, channel, &self.socket_id),
            ..WebhookEvent::new("client_event", channel)
        });
    }

    fn unsubscribe_channel(&mut self, channel: &str) {
        if self.subscribed.remove(channel) {
            if let Some(h) = self.bridge_handles.remove(channel) {
                h.abort();
            }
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
        // Collect first to release the mutable borrow on `subscribed` before
        // calling `fire_lifecycle_webhook` which needs an immutable `self`.
        let channels: Vec<String> = self.subscribed.drain().collect();
        for channel in channels {
            if let Some(h) = self.bridge_handles.remove(&channel) {
                h.abort();
            }
            let outcome = self
                .channel_manager
                .unsubscribe(&self.app.id, &channel, &self.socket_id);
            self.fire_unsubscribe_webhooks(&channel, outcome);
        }
    }

    fn fire_unsubscribe_webhooks(&self, channel: &str, outcome: Unsubscribed) {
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

    /// Queue `event` for every webhook subscribed to `event.name`.
    fn fire_webhook(&self, event: WebhookEvent) {
        let event_name = event.name.as_str();
        let channel = event.channel.as_str();
        for hook in &self.app.webhooks {
            if hook.event_types.iter().any(|e| e == event_name) {
                // Per-hook signing secret wins; otherwise fall back to the
                // app's main secret (Pusher default). Lets operators rotate
                // a webhook receiver's signing key without rotating the app.
                let signing_secret = hook
                    .secret
                    .clone()
                    .unwrap_or_else(|| self.app.secret.clone());
                let job = WebhookJob {
                    url: hook.url.clone(),
                    app_key: self.app.key.clone(),
                    app_secret: signing_secret,
                    events: vec![event.clone()],
                    app_id: Some(self.app.id.clone()),
                };
                if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) =
                    self.webhook_tx.try_send(job)
                {
                    metrics::WEBHOOK_QUEUE_OVERFLOWS
                        .with_label_values(&[&self.app.id])
                        .inc();
                    self.recorder.record_error(
                        ErrorKind::WebhookOverflow,
                        &self.app.id,
                        format!("queue full, dropped {event_name}"),
                        Some(channel),
                        Some(&self.socket_id),
                    );
                    warn!(
                        "webhook queue full, dropped {event_name} for {}/{channel}",
                        self.app.id
                    );
                }
            }
        }
    }
}

// ── Writer task ───────────────────────────────────────────────────────────────

fn spawn_writer(
    mut ws_sink: SplitSink<WebSocket, Message>,
    mut rx: mpsc::Receiver<Arc<str>>,
    last_activity: Arc<AtomicU64>,
    stale_secs: u64,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut hb = interval(Duration::from_secs(HEARTBEAT_SECS));
        hb.tick().await; // discard the immediate first tick

        loop {
            tokio::select! {
                // Drain outbound messages before servicing the heartbeat tick.
                biased;

                msg = rx.recv() => match msg {
                    None => break,
                    Some(m) => {
                        let r = timeout(
                            Duration::from_secs(WRITE_TIMEOUT_SECS),
                            ws_sink.send(Message::Text(m.as_ref().to_string().into())),
                        ).await;
                        if r.is_err() || matches!(r, Ok(Err(_))) { break; }
                    }
                },

                _ = hb.tick() => {
                    if unix_secs().saturating_sub(last_activity.load(Ordering::Relaxed))
                        > stale_secs
                    {
                        debug!("stale connection — closing");
                        break;
                    }
                    let r = timeout(
                        Duration::from_secs(WRITE_TIMEOUT_SECS),
                        ws_sink.send(Message::Text(PING_FRAME.as_ref().to_string().into())),
                    ).await;
                    if r.is_err() || matches!(r, Ok(Err(_))) { break; }
                }
            }
        }

        let _ = ws_sink.close().await;
    })
}

// ── Helpers ───────────────────────────────────────────────────────────────────

/// Channel name from a `pusher:unsubscribe` payload's `data`, which pusher-js
/// sends either as an object or as a JSON-encoded string.
fn unsubscribe_channel_name(data: Option<&Value>) -> Option<String> {
    let obj = match data? {
        Value::String(raw) => serde_json::from_str::<Value>(raw).ok()?,
        other => other.clone(),
    };
    obj.get("channel")?.as_str().map(str::to_string)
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

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

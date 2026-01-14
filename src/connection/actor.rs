use crate::{
    channel::ChannelManager,
    config::{AppConfig, Config},
    connection::{bridge::spawn_bridge, tracker::ConnectionTracker},
    crypto::sign_channel_auth,
    metrics,
    protocol::{ChannelMessage, ChannelType, ClientEvent, PresenceMember, ServerEvent, SubscribeData},
    pubsub::webhook::{WebhookEvent, WebhookJob},
    rate_limiter::{new_limiter, Limiter},
};
use axum::extract::ws::{Message, WebSocket};
use futures_util::{stream::SplitSink, SinkExt, StreamExt};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{interval, timeout, Duration},
};
use tracing::{debug, info, warn};

const HEARTBEAT_SECS: u64 = 60;
const WRITE_TIMEOUT_SECS: u64 = 10;
const STALE_MULTIPLIER: u64 = 2; // stale after activity_timeout_secs × 2

// ── Entry point ───────────────────────────────────────────────────────────────

pub async fn run(
    socket: WebSocket,
    app: AppConfig,
    channel_manager: Arc<ChannelManager>,
    connection_tracker: Arc<ConnectionTracker>,
    webhook_tx: mpsc::Sender<WebhookJob>,
    config: Arc<Config>,
) {
    if !connection_tracker.try_register(&app.id, app.max_connections) {
        warn!("connection limit {} reached app={}", app.max_connections, app.id);
        metrics::CONNECTIONS_REJECTED.with_label_values(&[&app.id]).inc();
        // Send a proper Pusher error frame before dropping the socket.
        let (mut sink, _) = socket.split();
        let msg = ServerEvent::error(4004, "Connection limit exceeded").to_arc_str();
        let _ = sink.send(Message::Text(msg.as_ref().to_string().into())).await;
        let _ = sink.close().await;
        return;
    }

    let socket_id = new_socket_id();
    let socket_id_arc: Arc<str> = Arc::from(socket_id.as_str());

    metrics::CONNECTIONS_TOTAL.with_label_values(&[&app.id]).inc();
    metrics::CONNECTIONS_ACTIVE.with_label_values(&[&app.id]).inc();
    info!("connect socket={socket_id} app={}", app.id);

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
        .send(ServerEvent::connection_established(&socket_id, config.activity_timeout_secs).to_arc_str())
        .await;

    let limiter = config
        .rate_limit
        .enabled
        .then(|| new_limiter(config.rate_limit.max_messages_per_second));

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
    };

    // ── Reader loop ───────────────────────────────────────────────────────────
    loop {
        match ws_source.next().await {
            None | Some(Err(_)) => break,
            Some(Ok(Message::Close(_))) => break,
            Some(Ok(Message::Text(text))) => {
                if text.len() > actor.config.max_event_payload_kb * 1024 {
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

    // ── Cleanup ───────────────────────────────────────────────────────────────
    write_task.abort();
    actor.teardown();
    connection_tracker.unregister(&app.id);
    metrics::CONNECTIONS_ACTIVE.with_label_values(&[&app.id]).dec();
    info!("disconnect socket={socket_id} app={}", app.id);
}

// ── ConnectionActor ───────────────────────────────────────────────────────────

struct ConnectionActor {
    socket_id:      String,
    socket_id_arc:  Arc<str>,
    app:            AppConfig,
    personal_tx:    mpsc::Sender<Arc<str>>,
    channel_manager: Arc<ChannelManager>,
    webhook_tx:     mpsc::Sender<WebhookJob>,
    config:         Arc<Config>,
    bridge_handles: HashMap<String, JoinHandle<()>>,
    subscribed:     HashSet<String>,
    limiter:        Option<Limiter>,
}

impl ConnectionActor {
    async fn rate_limited(&self) -> bool {
        if let Some(ref lim) = self.limiter {
            if lim.check().is_err() {
                metrics::RATE_LIMIT_HITS.with_label_values(&[&self.app.id]).inc();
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
            Err(_) => {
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
                let _ = self.personal_tx.send(ServerEvent::pong().to_arc_str()).await;
            }
            "pusher:subscribe" => self.on_subscribe(&event).await,
            "pusher:unsubscribe" => {
                if let Some(ch) = event.channel.as_deref() {
                    self.unsubscribe_channel(ch);
                }
            }
            name if name.starts_with("client-") => {
                if !self.app.enable_client_messages {
                    let _ = self
                        .personal_tx
                        .send(
                            ServerEvent::error(4301, "Client messages are disabled")
                                .to_arc_str(),
                        )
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
                let _ = self
                    .personal_tx
                    .send(ServerEvent::error(4200, "Invalid subscribe data").to_arc_str())
                    .await;
                return;
            }
        };

        let channel = sub_data.channel.clone();

        if channel.len() > self.config.max_channel_name_length {
            let _ = self
                .personal_tx
                .send(
                    ServerEvent::subscription_error(&channel, "Channel name too long")
                        .to_arc_str(),
                )
                .await;
            return;
        }

        // Idempotent — already subscribed
        if self.subscribed.contains(&channel) {
            return;
        }

        let ch_type = ChannelType::from_name(&channel);

        // ── Auth check ────────────────────────────────────────────────────────
        if ch_type.requires_auth() {
            let auth = sub_data.auth.as_deref().unwrap_or("");
            let sig = auth.splitn(2, ':').nth(1).unwrap_or("");
            let expected = sign_channel_auth(
                &self.app.secret,
                &self.socket_id,
                &channel,
                sub_data.channel_data.as_deref(),
            );
            if expected != sig {
                metrics::AUTH_FAILURES.with_label_values(&[&self.app.id]).inc();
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
                serde_json::from_str::<Value>(raw).ok().map(|v| PresenceMember {
                    user_id: v["user_id"].as_str().unwrap_or("").to_string(),
                    user_info: v["user_info"].clone(),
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
            if count >= self.config.max_presence_members {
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
        let broadcast_rx = self.channel_manager.subscribe(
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
    }

    fn relay_client_event(&self, event: &ClientEvent) {
        let channel = match event.channel.as_deref() {
            Some(c) => c,
            None => return,
        };
        // Client events are only valid on private / presence channels.
        if ChannelType::from_name(channel) == ChannelType::Public {
            return;
        }
        let payload = serde_json::json!({
            "event":   event.event,
            "channel": channel,
            "data":    event.data,
        });
        self.channel_manager.publish(
            &self.app.id,
            channel,
            ChannelMessage::excluding(
                Arc::from(payload.to_string().as_str()),
                self.socket_id_arc.clone(),
            ),
        );
    }

    fn unsubscribe_channel(&mut self, channel: &str) {
        if self.subscribed.remove(channel) {
            if let Some(h) = self.bridge_handles.remove(channel) {
                h.abort();
            }
            let vacant = self.channel_manager.unsubscribe(&self.app.id, channel, &self.socket_id);
            if vacant {
                self.fire_lifecycle_webhook("channel_vacated", channel);
            }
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
            let vacant = self.channel_manager.unsubscribe(&self.app.id, &channel, &self.socket_id);
            if vacant {
                self.fire_lifecycle_webhook("channel_vacated", &channel);
            }
        }
    }

    fn fire_lifecycle_webhook(&self, event_name: &str, channel: &str) {
        for hook in &self.app.webhooks {
            if hook.event_types.iter().any(|e| e == event_name) {
                let _ = self.webhook_tx.try_send(WebhookJob {
                    url: hook.url.clone(),
                    app_key: self.app.key.clone(),
                    app_secret: self.app.secret.clone(),
                    events: vec![WebhookEvent {
                        name: event_name.into(),
                        channel: channel.to_string(),
                        event: None,
                        data: None,
                        socket_id: None,
                    }],
                });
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
                    let ping: Arc<str> = Arc::from(r#"{"event":"pusher:ping"}"#);
                    let r = timeout(
                        Duration::from_secs(WRITE_TIMEOUT_SECS),
                        ws_sink.send(Message::Text(ping.as_ref().to_string().into())),
                    ).await;
                    if r.is_err() || matches!(r, Ok(Err(_))) { break; }
                }
            }
        }

        let _ = ws_sink.close().await;
    })
}

// ── Helpers ───────────────────────────────────────────────────────────────────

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

/// Per-connection WebSocket state machine.
///
/// Design
/// ──────
///  • The WS socket is split into a sink (writer) and a stream (reader).
///  • A personal bounded mpsc channel carries all outbound messages
///    (subscription ACKs, pong replies, and forwarded channel events).
///  • For every channel subscription a lightweight "bridge task" is spawned.
///    It reads from the channel's broadcast::Receiver and writes payloads to
///    the personal mpsc channel, filtering out the connection's own messages
///    when applicable.
///  • A heartbeat task sends pusher:ping every 60 seconds.
///  • On disconnect all bridge tasks are aborted and channel subscriptions are
///    cleaned up before returning.
///
/// Backpressure
/// ────────────
///  Bridge tasks use `try_send` on the personal channel.  If the client is
///  too slow to drain its buffer, messages are dropped and counted in metrics.
///  This prevents a slow client from stalling the broadcast pipeline.

use crate::{
    channel_manager::ChannelManager,
    config::{AppConfig, Config},
    connection_registry::ConnectionRegistry,
    crypto::sign_channel_auth,
    metrics,
    protocol::{ChannelMessage, ChannelType, ClientEvent, PresenceMember, ServerEvent, SubscribeData},
    rate_limit::{new_limiter, Limiter},
    webhook::{WebhookEvent, WebhookJob},
};
use axum::extract::ws::{Message, WebSocket};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
use tokio::{
    sync::{broadcast, mpsc},
    task::JoinHandle,
    time::{interval, timeout, Duration},
};
use tracing::{debug, info, warn};

const HEARTBEAT_INTERVAL_SECS: u64 = 60;
const WRITE_TIMEOUT_SECS: u64 = 10;

pub async fn handle_websocket(
    socket: WebSocket,
    app: AppConfig,
    channel_manager: Arc<ChannelManager>,
    connection_registry: Arc<ConnectionRegistry>,
    webhook_tx: mpsc::UnboundedSender<WebhookJob>,
    config: Arc<Config>,
) {
    // ── Connection limit check ────────────────────────────────────────────────
    if !connection_registry.try_register(&app.id, app.max_connections) {
        warn!("Connection limit ({}) reached for app {}", app.max_connections, app.id);
        metrics::CONNECTIONS_TOTAL.with_label_values(&[&app.id]).inc();
        return;
    }

    let socket_id = new_socket_id();
    let socket_id_arc: Arc<str> = Arc::from(socket_id.as_str());
    info!("Connected socket={socket_id} app={}", app.id);

    metrics::CONNECTIONS_TOTAL.with_label_values(&[&app.id]).inc();
    metrics::CONNECTIONS_ACTIVE.with_label_values(&[&app.id]).inc();

    // ── Per-connection channels ───────────────────────────────────────────────
    let (personal_tx, personal_rx) =
        mpsc::channel::<Arc<str>>(config.client_message_buffer);

    // ── Split the WebSocket ───────────────────────────────────────────────────
    let (mut ws_sink, mut ws_source) = socket.split();

    // ── Writer task: drains personal_rx → WebSocket sink ─────────────────────
    let write_task: JoinHandle<()> = {
        let mut rx = personal_rx;
        tokio::spawn(async move {
            while let Some(msg) = rx.recv().await {
                let send_result = timeout(
                    Duration::from_secs(WRITE_TIMEOUT_SECS),
                    ws_sink.send(Message::Text(msg.as_ref().to_string().into())),
                )
                .await;
                match send_result {
                    Ok(Ok(_)) => {}
                    Ok(Err(_)) | Err(_) => break, // socket closed or timed out
                }
            }
            let _ = ws_sink.close().await;
        })
    };

    // ── Heartbeat task: sends pusher:ping every 60 s ──────────────────────────
    let hb_task: JoinHandle<()> = {
        let tx = personal_tx.clone();
        tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(HEARTBEAT_INTERVAL_SECS));
            ticker.tick().await; // skip immediate first tick
            loop {
                ticker.tick().await;
                let ping: Arc<str> = Arc::from(
                    serde_json::json!({"event":"pusher:ping"}).to_string().as_str(),
                );
                if tx.send(ping).await.is_err() {
                    break;
                }
            }
        })
    };

    // ── Send connection_established ───────────────────────────────────────────
    let conn_event = ServerEvent::connection_established(
        &socket_id,
        config.activity_timeout_secs,
    );
    let _ = personal_tx.send(conn_event.to_arc_str()).await;

    // ── Per-connection rate limiter ───────────────────────────────────────────
    let limiter: Option<Limiter> = config
        .rate_limit
        .enabled
        .then(|| new_limiter(config.rate_limit.max_messages_per_second));

    // ── Subscription tracking (kept in connection, not channel_manager) ───────
    let mut bridge_handles: HashMap<String, JoinHandle<()>> = HashMap::new();
    let mut subscribed_channels: HashSet<String> = HashSet::new();

    // ── Main read loop ────────────────────────────────────────────────────────
    loop {
        let msg_result = tokio::select! {
            m = ws_source.next() => m,
        };

        match msg_result {
            None => break,
            Some(Err(_)) => break,
            Some(Ok(Message::Close(_))) => break,
            Some(Ok(Message::Ping(_))) => {
                // Axum auto-replies with Pong; we also emit pusher:pong.
                let _ = personal_tx.send(ServerEvent::pong().to_arc_str()).await;
            }
            Some(Ok(Message::Text(text))) => {
                metrics::MESSAGES_RECEIVED.with_label_values(&[&app.id]).inc();

                // Rate limiting
                if let Some(ref lim) = limiter {
                    if lim.check().is_err() {
                        metrics::RATE_LIMIT_HITS.with_label_values(&[&app.id]).inc();
                        let _ = personal_tx
                            .send(
                                ServerEvent::error(4200, "Rate limit exceeded").to_arc_str(),
                            )
                            .await;
                        continue;
                    }
                }

                handle_message(
                    &text,
                    &socket_id,
                    &socket_id_arc,
                    &app,
                    &personal_tx,
                    &channel_manager,
                    &mut bridge_handles,
                    &mut subscribed_channels,
                    &webhook_tx,
                    &config,
                )
                .await;
            }
            Some(Ok(_)) => {} // Binary / Pong frames — ignore
        }
    }

    // ── Cleanup ───────────────────────────────────────────────────────────────
    hb_task.abort();
    write_task.abort();

    for channel_name in &subscribed_channels {
        if let Some(h) = bridge_handles.remove(channel_name) {
            h.abort();
        }
        channel_manager.unsubscribe(&app.id, channel_name, &socket_id);
    }

    connection_registry.unregister(&app.id);
    metrics::CONNECTIONS_ACTIVE.with_label_values(&[&app.id]).dec();
    info!("Disconnected socket={socket_id} app={}", app.id);
}

// ── Message dispatch ──────────────────────────────────────────────────────────

#[allow(clippy::too_many_arguments)]
async fn handle_message(
    text: &str,
    socket_id: &str,
    socket_id_arc: &Arc<str>,
    app: &AppConfig,
    personal_tx: &mpsc::Sender<Arc<str>>,
    channel_manager: &Arc<ChannelManager>,
    bridge_handles: &mut HashMap<String, JoinHandle<()>>,
    subscribed_channels: &mut HashSet<String>,
    webhook_tx: &mpsc::UnboundedSender<WebhookJob>,
    config: &Arc<Config>,
) {
    let event: ClientEvent = match serde_json::from_str(text) {
        Ok(e) => e,
        Err(_) => {
            let _ = personal_tx
                .send(ServerEvent::error(4200, "Invalid JSON").to_arc_str())
                .await;
            return;
        }
    };

    debug!("event={} socket={socket_id}", event.event);

    match event.event.as_str() {
        "pusher:ping" => {
            let _ = personal_tx.send(ServerEvent::pong().to_arc_str()).await;
        }
        "pusher:subscribe" => {
            on_subscribe(
                &event,
                socket_id,
                socket_id_arc,
                app,
                personal_tx,
                channel_manager,
                bridge_handles,
                subscribed_channels,
                webhook_tx,
                config,
            )
            .await;
        }
        "pusher:unsubscribe" => {
            if let Some(channel) = event.channel.as_deref() {
                if subscribed_channels.remove(channel) {
                    if let Some(h) = bridge_handles.remove(channel) {
                        h.abort();
                    }
                    channel_manager.unsubscribe(&app.id, channel, socket_id);
                    debug!("socket={socket_id} unsubscribed from {channel}");
                }
            }
        }
        name if name.starts_with("client-") => {
            if !app.enable_client_messages {
                let _ = personal_tx
                    .send(
                        ServerEvent::error(4301, "Client messages are disabled").to_arc_str(),
                    )
                    .await;
                return;
            }
            on_client_event(&event, socket_id, socket_id_arc, &app.id, channel_manager);
        }
        _ => {
            warn!("Unknown event '{}' from socket={socket_id}", event.event);
        }
    }
}

// ── Subscribe handler ─────────────────────────────────────────────────────────

#[allow(clippy::too_many_arguments)]
async fn on_subscribe(
    event: &ClientEvent,
    socket_id: &str,
    socket_id_arc: &Arc<str>,
    app: &AppConfig,
    personal_tx: &mpsc::Sender<Arc<str>>,
    channel_manager: &Arc<ChannelManager>,
    bridge_handles: &mut HashMap<String, JoinHandle<()>>,
    subscribed_channels: &mut HashSet<String>,
    webhook_tx: &mpsc::UnboundedSender<WebhookJob>,
    config: &Arc<Config>,
) {
    let sub_data: SubscribeData = match event
        .data
        .as_ref()
        .and_then(|d| serde_json::from_value(d.clone()).ok())
    {
        Some(d) => d,
        None => {
            let _ = personal_tx
                .send(ServerEvent::error(4200, "Invalid subscribe data").to_arc_str())
                .await;
            return;
        }
    };

    let channel = sub_data.channel.clone();

    if channel.len() > config.max_channel_name_length {
        let _ = personal_tx
            .send(
                ServerEvent::subscription_error(&channel, "Channel name too long").to_arc_str(),
            )
            .await;
        return;
    }

    let ch_type = ChannelType::from_name(&channel);

    // Auth check
    if ch_type.requires_auth() {
        let auth = sub_data.auth.as_deref().unwrap_or("");
        let colon_pos = auth.find(':').unwrap_or(0);
        let signature = &auth[colon_pos.saturating_add(1)..];
        let expected = sign_channel_auth(
            &app.secret,
            socket_id,
            &channel,
            sub_data.channel_data.as_deref(),
        );
        if expected != signature {
            metrics::AUTH_FAILURES.with_label_values(&[&app.id]).inc();
            let _ = personal_tx
                .send(
                    ServerEvent::subscription_error(&channel, "Invalid auth signature")
                        .to_arc_str(),
                )
                .await;
            return;
        }
    }

    // Presence member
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

    // Get broadcast receiver from channel manager
    let broadcast_rx =
        channel_manager.subscribe(&app.id, &channel, socket_id, presence_member);

    // Spawn bridge task: forwards broadcast messages to personal mpsc channel
    let bridge = spawn_bridge(
        broadcast_rx,
        personal_tx.clone(),
        socket_id_arc.clone(),
        app.id.clone(),
    );
    bridge_handles.insert(channel.clone(), bridge);
    subscribed_channels.insert(channel.clone());

    // Metrics
    let ch_type_label = match ch_type {
        ChannelType::Public => "public",
        ChannelType::Private | ChannelType::PrivateEncrypted => "private",
        ChannelType::Presence => "presence",
    };
    metrics::SUBSCRIPTIONS_TOTAL
        .with_label_values(&[&app.id, ch_type_label])
        .inc();

    // Build subscription_succeeded data
    let succeeded_data = if ch_type == ChannelType::Presence {
        let info = channel_manager.channel_info(&app.id, &channel);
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

    let _ = personal_tx
        .send(ServerEvent::subscription_succeeded(&channel, succeeded_data).to_arc_str())
        .await;

    // Fire channel_occupied webhook if needed
    for hook in &app.webhooks {
        if hook.event_types.iter().any(|e| e == "channel_occupied") {
            let _ = webhook_tx.send(WebhookJob {
                url: hook.url.clone(),
                app_key: app.key.clone(),
                app_secret: app.secret.clone(),
                events: vec![WebhookEvent {
                    name: "channel_occupied".to_string(),
                    channel: channel.clone(),
                    event: None,
                    data: None,
                    socket_id: None,
                }],
            });
        }
    }
}

// ── Client event relay ────────────────────────────────────────────────────────

fn on_client_event(
    event: &ClientEvent,
    _socket_id: &str,
    socket_id_arc: &Arc<str>,
    app_id: &str,
    channel_manager: &Arc<ChannelManager>,
) {
    let channel = match event.channel.as_deref() {
        Some(c) => c,
        None => return,
    };

    // Only allowed on private/presence channels
    if ChannelType::from_name(channel) == ChannelType::Public {
        return;
    }

    let payload = serde_json::json!({
        "event": event.event,
        "channel": channel,
        "data": event.data,
    });

    let msg = ChannelMessage::excluding(
        Arc::from(payload.to_string().as_str()),
        socket_id_arc.clone(),
    );
    channel_manager.publish(app_id, channel, msg);
}

// ── Bridge task ───────────────────────────────────────────────────────────────

fn spawn_bridge(
    mut rx: broadcast::Receiver<ChannelMessage>,
    tx: mpsc::Sender<Arc<str>>,
    my_socket_id: Arc<str>,
    app_id: String,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(msg) => {
                    // Skip if this message was sent by this connection
                    if msg
                        .exclude_socket_id
                        .as_deref()
                        .map_or(false, |e| e == my_socket_id.as_ref())
                    {
                        continue;
                    }
                    // Non-blocking send: drop the message if the personal buffer is full
                    match tx.try_send(msg.payload) {
                        Ok(_) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            metrics::MESSAGES_DROPPED
                                .with_label_values(&[&app_id])
                                .inc();
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    warn!("Bridge lagged {n} messages (app={app_id}, socket={my_socket_id})");
                    metrics::MESSAGES_DROPPED
                        .with_label_values(&[&app_id])
                        .inc_by(n);
                    // Continue — we keep the subscription alive
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    })
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn new_socket_id() -> String {
    use rand::Rng;
    let mut rng = rand::thread_rng();
    format!(
        "{}.{}",
        rng.gen_range(100_000_000u32..999_999_999),
        rng.gen_range(100_000_000u32..999_999_999)
    )
}

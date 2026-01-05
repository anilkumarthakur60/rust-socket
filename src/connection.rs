/// Per-connection WebSocket state machine — optimised for 1M concurrent connections.
///
/// Task budget per connection (was 3 + N, now 1 + N)
/// ────────────────────────────────────────────────────
///  Before: writer task  +  heartbeat task  +  N bridge tasks
///  After:  one merged writer/heartbeat task  +  N bridge tasks
///
///  Saves 1 task per connection = 1 M fewer Tokio tasks at full load.
///  Each saved task ≈ 100–200 bytes, so ~100–200 MB at 1 M connections.
///
/// Memory per connection
/// ─────────────────────
///  • Personal mpsc buffer : 32 slots × avg 512 B/msg  ≈  16 KB  (was 64 → 32 KB)
///  • Bridge tasks          : N × ~200 B (avg N=3)     ≈   600 B
///  • Rate-limiter          :                           ≈   200 B
///  • Local HashMaps        :                           ≈   512 B
///  Total per connection    :                           ≈ 17–20 KB
///  At 1 M connections      :                           ≈  17–20 GB RAM
///
/// Activity / ping-pong timeout
/// ────────────────────────────
///  The merged writer task sends pusher:ping every HEARTBEAT_SECS.
///  The reader updates `last_activity` on every received frame.
///  If the writer tick fires and `now − last_activity > STALE_SECS`, the
///  connection is closed — no separate timeout task needed.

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
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::{
    sync::{broadcast, mpsc},
    task::JoinHandle,
    time::{interval, timeout, Duration},
};
use tracing::{debug, info, warn};

const HEARTBEAT_SECS: u64 = 60;
const WRITE_TIMEOUT_SECS: u64 = 10;
/// Connections silent for this many seconds after the last ping are closed.
const STALE_MULTIPLIER: u64 = 2; // stale = activity_timeout × 2

pub async fn handle_websocket(
    socket: WebSocket,
    app: AppConfig,
    channel_manager: Arc<ChannelManager>,
    connection_registry: Arc<ConnectionRegistry>,
    webhook_tx: mpsc::Sender<WebhookJob>,
    config: Arc<Config>,
) {
    // ── Connection limit ──────────────────────────────────────────────────────
    if !connection_registry.try_register(&app.id, app.max_connections) {
        warn!("Connection limit {} reached for app={}", app.max_connections, app.id);
        return;
    }

    let socket_id = new_socket_id();
    let socket_id_arc: Arc<str> = Arc::from(socket_id.as_str());

    metrics::CONNECTIONS_TOTAL.with_label_values(&[&app.id]).inc();
    metrics::CONNECTIONS_ACTIVE.with_label_values(&[&app.id]).inc();
    info!("connect socket={socket_id} app={}", app.id);

    // ── Per-connection bounded outbound channel ───────────────────────────────
    // Bounded: if the client can't drain this fast enough, messages are dropped
    // (not buffered indefinitely). This protects the server from slow clients.
    let (personal_tx, personal_rx) = mpsc::channel::<Arc<str>>(config.client_message_buffer);

    // ── Shared activity clock ─────────────────────────────────────────────────
    // Updated by the reader on every received frame.
    // Read by the writer to detect stale (zombie) connections.
    let last_activity = Arc::new(AtomicU64::new(unix_secs()));

    // ── Split WebSocket ───────────────────────────────────────────────────────
    let (mut ws_sink, mut ws_source) = socket.split();

    // ── Merged writer + heartbeat task ────────────────────────────────────────
    // One task instead of two: saves 1 M tasks at full scale.
    let write_task: JoinHandle<()> = {
        let last_act = last_activity.clone();
        let stale_secs = config.activity_timeout_secs * STALE_MULTIPLIER;
        let mut rx = personal_rx;

        tokio::spawn(async move {
            let mut hb = interval(Duration::from_secs(HEARTBEAT_SECS));
            hb.tick().await; // skip immediate first tick

            loop {
                tokio::select! {
                    // Drain outbound messages with priority over heartbeat.
                    biased;

                    msg = rx.recv() => {
                        match msg {
                            None => break, // sender dropped — connection is gone
                            Some(m) => {
                                let ok = timeout(
                                    Duration::from_secs(WRITE_TIMEOUT_SECS),
                                    ws_sink.send(Message::Text(m.as_ref().to_string().into())),
                                )
                                .await;
                                if ok.is_err() || matches!(ok, Ok(Err(_))) {
                                    break;
                                }
                            }
                        }
                    }

                    _ = hb.tick() => {
                        // Stale-connection check — close silently-dead clients.
                        if unix_secs().saturating_sub(last_act.load(Ordering::Relaxed)) > stale_secs {
                            debug!("stale connection — closing");
                            break;
                        }
                        // Send ping.
                        let ping: Arc<str> = Arc::from(r#"{"event":"pusher:ping"}"#);
                        let ok = timeout(
                            Duration::from_secs(WRITE_TIMEOUT_SECS),
                            ws_sink.send(Message::Text(ping.as_ref().to_string().into())),
                        )
                        .await;
                        if ok.is_err() || matches!(ok, Ok(Err(_))) {
                            break;
                        }
                    }
                }
            }

            let _ = ws_sink.close().await;
        })
    };

    // ── Send connection_established ───────────────────────────────────────────
    let conn_msg = ServerEvent::connection_established(&socket_id, config.activity_timeout_secs);
    let _ = personal_tx.send(conn_msg.to_arc_str()).await;

    // ── Rate limiter (one per connection, GCRA) ───────────────────────────────
    let limiter: Option<Limiter> = config
        .rate_limit
        .enabled
        .then(|| new_limiter(config.rate_limit.max_messages_per_second));

    // ── Subscription tracking ─────────────────────────────────────────────────
    let mut bridge_handles: HashMap<String, JoinHandle<()>> = HashMap::new();
    let mut subscribed: HashSet<String> = HashSet::new();

    // ── Main reader loop ──────────────────────────────────────────────────────
    loop {
        match ws_source.next().await {
            None | Some(Err(_)) => break,
            Some(Ok(Message::Close(_))) => break,

            Some(Ok(Message::Text(text))) => {
                // Stamp activity on every received frame.
                last_activity.store(unix_secs(), Ordering::Relaxed);
                metrics::MESSAGES_RECEIVED.with_label_values(&[&app.id]).inc();

                // Rate-limit check.
                if let Some(ref lim) = limiter {
                    if lim.check().is_err() {
                        metrics::RATE_LIMIT_HITS.with_label_values(&[&app.id]).inc();
                        let _ = personal_tx
                            .send(ServerEvent::error(4200, "Rate limit exceeded").to_arc_str())
                            .await;
                        continue;
                    }
                }

                dispatch(
                    &text,
                    &socket_id,
                    &socket_id_arc,
                    &app,
                    &personal_tx,
                    &channel_manager,
                    &mut bridge_handles,
                    &mut subscribed,
                    &webhook_tx,
                    &config,
                )
                .await;
            }

            Some(Ok(Message::Ping(_))) => {
                last_activity.store(unix_secs(), Ordering::Relaxed);
                let _ = personal_tx.send(ServerEvent::pong().to_arc_str()).await;
            }

            Some(Ok(_)) => {} // Binary / Pong — ignore
        }
    }

    // ── Cleanup ───────────────────────────────────────────────────────────────
    write_task.abort();

    for ch in &subscribed {
        if let Some(h) = bridge_handles.remove(ch) {
            h.abort();
        }
        channel_manager.unsubscribe(&app.id, ch, &socket_id);
    }

    connection_registry.unregister(&app.id);
    metrics::CONNECTIONS_ACTIVE.with_label_values(&[&app.id]).dec();
    info!("disconnect socket={socket_id} app={}", app.id);
}

// ── Message dispatch ──────────────────────────────────────────────────────────

#[allow(clippy::too_many_arguments)]
async fn dispatch(
    text: &str,
    socket_id: &str,
    socket_id_arc: &Arc<str>,
    app: &AppConfig,
    personal_tx: &mpsc::Sender<Arc<str>>,
    channel_manager: &Arc<ChannelManager>,
    bridge_handles: &mut HashMap<String, JoinHandle<()>>,
    subscribed: &mut HashSet<String>,
    webhook_tx: &mpsc::Sender<WebhookJob>,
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
        "pusher:ping" | "pusher:pong" => {
            // pong is the client's reply to our ping — activity already stamped in the reader.
            let _ = personal_tx.send(ServerEvent::pong().to_arc_str()).await;
        }

        "pusher:subscribe" => {
            on_subscribe(
                &event, socket_id, socket_id_arc, app,
                personal_tx, channel_manager, bridge_handles, subscribed,
                webhook_tx, config,
            )
            .await;
        }

        "pusher:unsubscribe" => {
            if let Some(ch) = event.channel.as_deref() {
                if subscribed.remove(ch) {
                    if let Some(h) = bridge_handles.remove(ch) { h.abort(); }
                    channel_manager.unsubscribe(&app.id, ch, socket_id);
                }
            }
        }

        name if name.starts_with("client-") => {
            if !app.enable_client_messages {
                let _ = personal_tx
                    .send(ServerEvent::error(4301, "Client messages are disabled").to_arc_str())
                    .await;
                return;
            }
            relay_client_event(&event, socket_id_arc, &app.id, channel_manager);
        }

        _ => warn!("unknown event '{}' from socket={socket_id}", event.event),
    }
}

// ── Subscribe ─────────────────────────────────────────────────────────────────

#[allow(clippy::too_many_arguments)]
async fn on_subscribe(
    event: &ClientEvent,
    socket_id: &str,
    socket_id_arc: &Arc<str>,
    app: &AppConfig,
    personal_tx: &mpsc::Sender<Arc<str>>,
    channel_manager: &Arc<ChannelManager>,
    bridge_handles: &mut HashMap<String, JoinHandle<()>>,
    subscribed: &mut HashSet<String>,
    webhook_tx: &mpsc::Sender<WebhookJob>,
    config: &Arc<Config>,
) {
    // ── Subscription cap ──────────────────────────────────────────────────────
    if subscribed.len() >= config.max_subscriptions_per_connection {
        let _ = personal_tx
            .send(
                ServerEvent::error(4004, "Max subscriptions per connection exceeded").to_arc_str(),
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
            let _ = personal_tx
                .send(ServerEvent::error(4200, "Invalid subscribe data").to_arc_str())
                .await;
            return;
        }
    };

    let channel = sub_data.channel.clone();

    if channel.len() > config.max_channel_name_length {
        let _ = personal_tx
            .send(ServerEvent::subscription_error(&channel, "Channel name too long").to_arc_str())
            .await;
        return;
    }

    let ch_type = ChannelType::from_name(&channel);

    // ── Auth check ────────────────────────────────────────────────────────────
    if ch_type.requires_auth() {
        let auth = sub_data.auth.as_deref().unwrap_or("");
        let sig = auth.splitn(2, ':').nth(1).unwrap_or("");
        let expected = sign_channel_auth(
            &app.secret, socket_id, &channel, sub_data.channel_data.as_deref(),
        );
        if expected != sig {
            metrics::AUTH_FAILURES.with_label_values(&[&app.id]).inc();
            let _ = personal_tx
                .send(
                    ServerEvent::subscription_error(&channel, "Invalid auth signature").to_arc_str(),
                )
                .await;
            return;
        }
    }

    // ── Presence member ───────────────────────────────────────────────────────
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

    // ── Subscribe + spawn bridge task ─────────────────────────────────────────
    let broadcast_rx =
        channel_manager.subscribe(&app.id, &channel, socket_id, presence_member);

    let bridge = spawn_bridge(
        broadcast_rx,
        personal_tx.clone(),
        socket_id_arc.clone(),
        app.id.clone(),
    );
    bridge_handles.insert(channel.clone(), bridge);
    subscribed.insert(channel.clone());

    // Metrics
    let type_label = match ch_type {
        ChannelType::Public => "public",
        ChannelType::Private | ChannelType::PrivateEncrypted => "private",
        ChannelType::Presence => "presence",
    };
    metrics::SUBSCRIPTIONS_TOTAL.with_label_values(&[&app.id, type_label]).inc();

    // ── Build subscription_succeeded ──────────────────────────────────────────
    let data = if ch_type == ChannelType::Presence {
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
        .send(ServerEvent::subscription_succeeded(&channel, data).to_arc_str())
        .await;

    // ── channel_occupied webhook ──────────────────────────────────────────────
    for hook in &app.webhooks {
        if hook.event_types.iter().any(|e| e == "channel_occupied") {
            let _ = webhook_tx.try_send(WebhookJob {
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

fn relay_client_event(
    event: &ClientEvent,
    socket_id_arc: &Arc<str>,
    app_id: &str,
    channel_manager: &Arc<ChannelManager>,
) {
    let channel = match event.channel.as_deref() { Some(c) => c, None => return };
    if ChannelType::from_name(channel) == ChannelType::Public { return; }

    let payload = serde_json::json!({
        "event": event.event,
        "channel": channel,
        "data": event.data,
    });
    channel_manager.publish(
        app_id,
        channel,
        ChannelMessage::excluding(Arc::from(payload.to_string().as_str()), socket_id_arc.clone()),
    );
}

// ── Bridge task ───────────────────────────────────────────────────────────────
// One lightweight task per channel subscription.
// Reads from the channel's broadcast receiver and forwards to the personal mpsc.
// Uses `try_send` so a slow client NEVER stalls the broadcast pipeline.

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
                    if msg.exclude_socket_id.as_deref().map_or(false, |e| e == my_socket_id.as_ref()) {
                        continue; // Skip own messages (client-event echo)
                    }
                    match tx.try_send(msg.payload) {
                        Ok(_) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            // Client too slow — drop and count.
                            metrics::MESSAGES_DROPPED.with_label_values(&[&app_id]).inc();
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    // Fell behind the ring buffer — skip and continue.
                    metrics::MESSAGES_DROPPED.with_label_values(&[&app_id]).inc_by(n);
                    warn!("bridge lagged {n} msgs app={app_id} socket={my_socket_id}");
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
        rng.gen_range(100_000_000u32..999_999_999),
    )
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

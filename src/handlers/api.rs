use crate::{
    channel_manager::ChannelManager,
    crypto::verify_pusher_signature,
    error::{AppError, ApiResult},
    handlers::websocket::AppState,
    metrics,
    protocol::{BatchBroadcastRequest, BroadcastRequest, ChannelType, RedisEnvelope},
    webhook::{WebhookEvent, WebhookJob},
};
use axum::{
    extract::{Path, Query, State},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse,
    },
    Json,
};
use chrono::Utc;
use futures_util::Stream;
use rand::Rng;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::StreamExt;
use tracing::info;

// ── Auth query params for signed REST requests ────────────────────────────────

#[derive(Deserialize, Debug, Clone)]
pub struct PusherAuthQuery {
    pub auth_key: Option<String>,
    pub auth_timestamp: Option<String>,
    pub auth_version: Option<String>,
    pub auth_signature: Option<String>,
    pub body_md5: Option<String>,
}

fn verify_request(
    state: &AppState,
    app_id: &str,
    method: &str,
    path: &str,
    query: &PusherAuthQuery,
) -> Result<(), AppError> {
    let app = state
        .app_manager
        .find_by_id(app_id)
        .ok_or_else(|| AppError::AppNotFound(app_id.to_string()))?;

    let signature = query
        .auth_signature
        .as_deref()
        .ok_or(AppError::InvalidSignature)?;

    let mut params: Vec<(&str, &str)> = vec![];
    if let Some(v) = query.auth_key.as_deref() { params.push(("auth_key", v)); }
    if let Some(v) = query.auth_timestamp.as_deref() { params.push(("auth_timestamp", v)); }
    if let Some(v) = query.auth_version.as_deref() { params.push(("auth_version", v)); }
    if let Some(v) = query.body_md5.as_deref() { params.push(("body_md5", v)); }
    params.sort_by_key(|(k, _)| *k);
    let query_string = params.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&");

    if !verify_pusher_signature(&app.secret, method, path, &query_string, signature) {
        return Err(AppError::InvalidSignature);
    }
    Ok(())
}

// ── Broadcast helpers ─────────────────────────────────────────────────────────

async fn do_broadcast(
    state: &AppState,
    app_id: &str,
    req: &BroadcastRequest,
) -> Result<(), AppError> {
    validate_event_name(&req.name, state)?;
    let channels = resolve_channels(req);

    if channels.len() > state.config.max_event_channels_at_once {
        return Err(AppError::TooManyChannels);
    }

    for channel in &channels {
        let payload_str = build_payload(&req.name, &req.data, channel);
        let payload: std::sync::Arc<str> = std::sync::Arc::from(payload_str.as_str());

        let ch_type_label = match ChannelType::from_name(channel) {
            ChannelType::Public => "public",
            ChannelType::Private | ChannelType::PrivateEncrypted => "private",
            ChannelType::Presence => "presence",
        };

        if let Some(redis) = &state.redis {
            // Publish through Redis so all nodes fan out
            let envelope = RedisEnvelope {
                app_id: app_id.to_string(),
                channel: channel.clone(),
                payload: payload_str.clone(),
                exclude_socket_id: req.socket_id.clone(),
            };
            if let Err(e) = redis.publish(&envelope).await {
                tracing::warn!("Redis publish error: {e}, falling back to local");
                state.channel_manager.publish_raw(
                    app_id, channel, payload,
                    req.socket_id.as_deref(),
                );
            }
        } else {
            state.channel_manager.publish_raw(
                app_id, channel, payload,
                req.socket_id.as_deref(),
            );
        }

        metrics::MESSAGES_PUBLISHED
            .with_label_values(&[app_id, ch_type_label])
            .inc();
    }

    info!("Broadcast '{}' to {} channel(s) in app {app_id}", req.name, channels.len());

    // Webhooks
    fire_broadcast_webhooks(state, app_id, req, &channels);

    Ok(())
}

fn fire_broadcast_webhooks(
    state: &AppState,
    app_id: &str,
    req: &BroadcastRequest,
    channels: &[String],
) {
    let app = match state.app_manager.find_by_id(app_id) { Some(a) => a, None => return };
    for hook in &app.webhooks {
        if hook.event_types.iter().any(|e| e == "client_event") {
            for ch in channels {
                let _ = state.webhook_tx.try_send(WebhookJob {
                    url: hook.url.clone(),
                    app_key: app.key.clone(),
                    app_secret: app.secret.clone(),
                    events: vec![WebhookEvent {
                        name: req.name.clone(),
                        channel: ch.clone(),
                        event: Some(req.name.clone()),
                        data: Some(req.data.clone()),
                        socket_id: req.socket_id.clone(),
                    }],
                });
            }
        }
    }
}

// ── POST /apps/{app_id}/events ────────────────────────────────────────────────

pub async fn broadcast_event(
    Path(app_id): Path<String>,
    Query(query): Query<PusherAuthQuery>,
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    verify_request(&state, &app_id, "POST", &format!("/apps/{app_id}/events"), &query)?;
    let req: BroadcastRequest = serde_json::from_slice(&body)?;
    do_broadcast(&state, &app_id, &req).await?;
    Ok(Json(json!({})))
}

// ── POST /apps/{app_id}/batch_events ─────────────────────────────────────────

pub async fn broadcast_batch(
    Path(app_id): Path<String>,
    Query(query): Query<PusherAuthQuery>,
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    verify_request(
        &state, &app_id, "POST",
        &format!("/apps/{app_id}/batch_events"), &query,
    )?;
    let batch: BatchBroadcastRequest = serde_json::from_slice(&body)?;
    for req in &batch.batch {
        do_broadcast(&state, &app_id, req).await?;
    }
    Ok(Json(json!({})))
}

// ── GET /apps/{app_id}/channels ───────────────────────────────────────────────

#[derive(Deserialize)]
pub struct ChannelsQuery {
    pub auth_key: Option<String>,
    pub auth_timestamp: Option<String>,
    pub auth_version: Option<String>,
    pub auth_signature: Option<String>,
    pub body_md5: Option<String>,
    pub filter_by_prefix: Option<String>,
    pub info: Option<String>,
}

pub async fn get_channels(
    Path(app_id): Path<String>,
    Query(q): Query<ChannelsQuery>,
    State(state): State<Arc<AppState>>,
    _body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    let auth_query = PusherAuthQuery {
        auth_key: q.auth_key.clone(),
        auth_timestamp: q.auth_timestamp.clone(),
        auth_version: q.auth_version.clone(),
        auth_signature: q.auth_signature.clone(),
        body_md5: q.body_md5.clone(),
    };
    verify_request(&state, &app_id, "GET", &format!("/apps/{app_id}/channels"), &auth_query)?;

    let channels = state.channel_manager.app_channels(&app_id);
    let prefix = q.filter_by_prefix.as_deref().unwrap_or("");
    let want_subs = q.info.as_deref().unwrap_or("").contains("subscription_count");
    let want_user_count = q.info.as_deref().unwrap_or("").contains("user_count");

    let map: HashMap<String, Value> = channels
        .into_iter()
        .filter(|c| c.starts_with(prefix))
        .map(|c| {
            let mut val = json!({});
            if want_subs {
                let info = state.channel_manager.channel_info(&app_id, &c);
                val["subscription_count"] = json!(info.subscriber_count);
            }
            if want_user_count && ChannelType::from_name(&c) == ChannelType::Presence {
                let info = state.channel_manager.channel_info(&app_id, &c);
                val["user_count"] = json!(info.presence.map(|p| p.len()).unwrap_or(0));
            }
            (c, val)
        })
        .collect();

    Ok(Json(json!({ "channels": map })))
}

// ── GET /apps/{app_id}/channels/{channel_name} ───────────────────────────────

pub async fn get_channel(
    Path((app_id, channel_name)): Path<(String, String)>,
    Query(query): Query<PusherAuthQuery>,
    State(state): State<Arc<AppState>>,
    _body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    verify_request(
        &state, &app_id, "GET",
        &format!("/apps/{app_id}/channels/{channel_name}"), &query,
    )?;

    let info = state.channel_manager.channel_info(&app_id, &channel_name);
    let ch_type = ChannelType::from_name(&channel_name);

    let mut result = json!({
        "occupied": info.occupied,
        "subscription_count": info.subscriber_count,
    });

    if ch_type == ChannelType::Presence {
        if let Some(members) = info.presence {
            result["user_count"] = json!(members.len());
        }
    }

    Ok(Json(result))
}

// ── GET /apps/{app_id}/channels/{channel_name}/users ─────────────────────────

pub async fn get_channel_users(
    Path((app_id, channel_name)): Path<(String, String)>,
    Query(query): Query<PusherAuthQuery>,
    State(state): State<Arc<AppState>>,
    _body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    verify_request(
        &state, &app_id, "GET",
        &format!("/apps/{app_id}/channels/{channel_name}/users"), &query,
    )?;

    if ChannelType::from_name(&channel_name) != ChannelType::Presence {
        return Err(AppError::InvalidChannelName(
            "Only presence channels have users".to_string(),
        ));
    }

    let info = state.channel_manager.channel_info(&app_id, &channel_name);
    let users: Vec<Value> = info
        .presence
        .unwrap_or_default()
        .into_iter()
        .map(|m| json!({ "id": m.user_id }))
        .collect();

    Ok(Json(json!({ "users": users })))
}

// ── GET /sse/{app_key}/{channel_name} ─────────────────────────────────────────
// Server-Sent Events fallback for clients that can't use WebSocket.
// Only public channels are supported without auth.

pub async fn sse_handler(
    Path((app_key, channel_name)): Path<(String, String)>,
    State(state): State<Arc<AppState>>,
) -> ApiResult<impl IntoResponse> {
    let app = state
        .app_manager
        .find_by_key(&app_key)
        .filter(|a| a.enabled)
        .ok_or_else(|| AppError::AppNotFound(app_key))?;

    if ChannelType::from_name(&channel_name).requires_auth() {
        return Err(AppError::Unauthorized);
    }

    // Each SSE connection needs a unique socket_id so presence/exclusion
    // tracking and subscriber_count are correct across concurrent connections.
    let socket_id = {
        let mut rng = rand::thread_rng();
        format!("sse-{}.{}", rng.gen::<u32>(), rng.gen::<u32>())
    };

    let rx = state
        .channel_manager
        .subscribe(&app.id, &channel_name, &socket_id, None);

    let guard = SseCleanup {
        channel_manager: state.channel_manager.clone(),
        app_id: app.id.clone(),
        channel_name: channel_name.clone(),
        socket_id,
    };

    let inner = BroadcastStream::new(rx).filter_map(|result| match result {
        Ok(msg) => Some(Ok::<_, std::convert::Infallible>(Event::default().data(msg.payload.as_ref().to_string()))),
        Err(_) => None, // lagged — skip
    });

    let stream = GuardedStream { inner, _guard: guard };

    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

// ── GET /stats ────────────────────────────────────────────────────────────────

#[derive(Serialize)]
pub struct StatsResponse {
    pub timestamp: String,
    pub total_connections: usize,
    pub apps: Vec<AppStats>,
}

#[derive(Serialize)]
pub struct AppStats {
    pub app_id: String,
    pub channels: usize,
    pub connections: usize,
}

pub async fn stats_handler(State(state): State<Arc<AppState>>) -> Json<StatsResponse> {
    let apps: Vec<AppStats> = state
        .config
        .apps
        .iter()
        .map(|app| AppStats {
            app_id: app.id.clone(),
            channels: state.channel_manager.app_channels(&app.id).len(),
            connections: state.connection_registry.count(&app.id),
        })
        .collect();

    let total = state.connection_registry.total();

    Json(StatsResponse {
        timestamp: Utc::now().to_rfc3339(),
        total_connections: total,
        apps,
    })
}

// ── GET /health ───────────────────────────────────────────────────────────────

pub async fn health_handler() -> Json<Value> {
    Json(json!({ "status": "ok", "timestamp": Utc::now().to_rfc3339() }))
}

// ── Helpers ───────────────────────────────────────────────────────────────────

fn resolve_channels(req: &BroadcastRequest) -> Vec<String> {
    if let Some(channels) = &req.channels {
        channels.clone()
    } else if let Some(ch) = &req.channel {
        vec![ch.clone()]
    } else {
        vec![]
    }
}

fn validate_event_name(name: &str, state: &AppState) -> Result<(), AppError> {
    if name.len() > state.config.max_event_name_length {
        return Err(AppError::InvalidEventName(name.to_string()));
    }
    Ok(())
}

fn build_payload(event_name: &str, data: &str, channel: &str) -> String {
    json!({
        "event": event_name,
        "channel": channel,
        "data": data,
    })
    .to_string()
}

// ── SSE lifecycle helpers ─────────────────────────────────────────────────────

/// Calls channel_manager.unsubscribe when the SSE connection drops.
struct SseCleanup {
    channel_manager: Arc<ChannelManager>,
    app_id: String,
    channel_name: String,
    socket_id: String,
}

impl Drop for SseCleanup {
    fn drop(&mut self) {
        self.channel_manager
            .unsubscribe(&self.app_id, &self.channel_name, &self.socket_id);
    }
}

/// Wraps a stream and keeps a cleanup guard alive for the stream's lifetime.
struct GuardedStream<S> {
    inner: S,
    _guard: SseCleanup,
}

impl<S: Unpin> Unpin for GuardedStream<S> {}

impl<S: Stream + Unpin> Stream for GuardedStream<S> {
    type Item = S::Item;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

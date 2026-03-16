use crate::{
    crypto::verify_pusher_signature,
    error::{ApiResult, AppError},
    metrics,
    observability::EventSource,
    protocol::ChannelType,
    pubsub::{
        redis::RedisEnvelope,
        webhook::{WebhookEvent, WebhookJob},
    },
    router::state::AppState,
};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use md5;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use tracing::info;

// ── REST request types ────────────────────────────────────────────────────────

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct BroadcastRequest {
    pub name: String,
    pub data: String,
    pub channels: Option<Vec<String>>,
    pub channel: Option<String>,
    #[serde(default)]
    pub socket_id: Option<String>,
    #[serde(default)]
    pub info: Option<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct BatchBroadcastRequest {
    pub batch: Vec<BroadcastRequest>,
}

// ── Auth query params ─────────────────────────────────────────────────────────

#[derive(Deserialize, Debug, Clone)]
pub struct SignedQuery {
    pub auth_key: Option<String>,
    pub auth_timestamp: Option<String>,
    pub auth_version: Option<String>,
    pub auth_signature: Option<String>,
    pub body_md5: Option<String>,
}

pub(super) fn verify_signed(
    state: &AppState,
    app_id: &str,
    method: &str,
    path: &str,
    q: &SignedQuery,
) -> Result<(), AppError> {
    let app = state
        .apps
        .get_by_id(app_id)
        .ok_or_else(|| AppError::AppNotFound(app_id.into()))?;

    let sig = q
        .auth_signature
        .as_deref()
        .ok_or(AppError::InvalidSignature)?;

    // Reject requests whose timestamp is outside a ±600 s window to prevent
    // replay attacks. A missing timestamp is accepted for backwards compat.
    if let Some(ts_str) = q.auth_timestamp.as_deref() {
        let ts: i64 = ts_str.parse().map_err(|_| AppError::InvalidSignature)?;
        let skew = (chrono::Utc::now().timestamp() - ts).abs();
        if skew > 600 {
            return Err(AppError::Unauthorized);
        }
    }

    let mut params: Vec<(&str, &str)> = vec![];
    if let Some(v) = q.auth_key.as_deref() {
        params.push(("auth_key", v));
    }
    if let Some(v) = q.auth_timestamp.as_deref() {
        params.push(("auth_timestamp", v));
    }
    if let Some(v) = q.auth_version.as_deref() {
        params.push(("auth_version", v));
    }
    if let Some(v) = q.body_md5.as_deref() {
        params.push(("body_md5", v));
    }
    params.sort_by_key(|(k, _)| *k);
    let qs = params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");

    if !verify_pusher_signature(&app.secret, method, path, &qs, sig) {
        return Err(AppError::InvalidSignature);
    }
    Ok(())
}

/// Verify the MD5 of the raw request body matches the `body_md5` query param.
///
/// The body_md5 is included in the signed string, so if the signature passes
/// and body_md5 is present, we still independently verify the body so a
/// transport-layer body swap (keeping the old body_md5) is caught.
fn verify_body_md5(q: &SignedQuery, body: &[u8]) -> Result<(), AppError> {
    if let Some(expected) = q.body_md5.as_deref() {
        let actual = format!("{:x}", md5::compute(body));
        if actual != expected {
            return Err(AppError::InvalidSignature);
        }
    }
    Ok(())
}

// ── POST /apps/{app_id}/events ────────────────────────────────────────────────

pub async fn broadcast_event(
    Path(app_id): Path<String>,
    Query(q): Query<SignedQuery>,
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    verify_signed(
        &state,
        &app_id,
        "POST",
        &format!("/apps/{app_id}/events"),
        &q,
    )?;
    verify_body_md5(&q, &body)?;
    let req: BroadcastRequest = serde_json::from_slice(&body)?;
    do_broadcast(&state, &app_id, &req).await?;
    Ok(Json(json!({})))
}

// ── POST /apps/{app_id}/batch_events ─────────────────────────────────────────

pub async fn broadcast_batch(
    Path(app_id): Path<String>,
    Query(q): Query<SignedQuery>,
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    verify_signed(
        &state,
        &app_id,
        "POST",
        &format!("/apps/{app_id}/batch_events"),
        &q,
    )?;
    verify_body_md5(&q, &body)?;
    let batch: BatchBroadcastRequest = serde_json::from_slice(&body)?;
    for req in &batch.batch {
        do_broadcast(&state, &app_id, req).await?;
    }
    Ok(Json(json!({})))
}

// ── Broadcast helpers ─────────────────────────────────────────────────────────

async fn do_broadcast(
    state: &AppState,
    app_id: &str,
    req: &BroadcastRequest,
) -> Result<(), AppError> {
    if req.name.len() > state.config.max_event_name_length {
        return Err(AppError::InvalidEventName(req.name.clone()));
    }

    let channels = resolve_channels(req);
    if channels.len() > state.config.max_event_channels_at_once {
        return Err(AppError::TooManyChannels);
    }

    // Per-app channel-name allowlist applies to publish too. We reject the
    // whole batch if any channel is outside the allowlist so partial-publish
    // semantics stay simple.
    if let Some(app) = state.apps.get_by_id(app_id) {
        if let Some(bad) = channels.iter().find(|c| !app.channel_allowed(c)) {
            state.recorder.record_error(
                crate::observability::ErrorKind::SubscribeFailed,
                app_id,
                "publish channel not in this app's allowlist",
                Some(bad),
                None,
            );
            return Err(AppError::Unauthorized);
        }
    }

    for channel in &channels {
        let payload_str = build_payload(&req.name, &req.data, channel);
        let size = payload_str.len();
        let payload: Arc<str> = Arc::from(payload_str.as_str());
        let ch_type = ChannelType::from_name(channel);

        // Tail every REST publish so the dashboard's "Events" view shows
        // server-driven traffic alongside client-relayed events.
        state.recorder.record_event(
            app_id,
            channel,
            &req.name,
            size,
            EventSource::Rest,
            req.socket_id.as_deref(),
        );

        if let Some(redis) = &state.redis {
            let envelope = RedisEnvelope {
                app_id: app_id.into(),
                channel: channel.clone(),
                payload: payload_str.clone(),
                exclude_socket_id: req.socket_id.clone(),
            };
            if let Err(e) = redis.publish(&envelope).await {
                tracing::warn!("Redis publish error: {e}, falling back to local");
                state
                    .channels
                    .publish_raw(app_id, channel, payload, req.socket_id.as_deref());
            }
        } else {
            state
                .channels
                .publish_raw(app_id, channel, payload, req.socket_id.as_deref());
        }

        metrics::MESSAGES_PUBLISHED
            .with_label_values(&[app_id, ch_type.label()])
            .inc();
    }

    info!(
        "broadcast '{}' to {} channel(s) in app={app_id}",
        req.name,
        channels.len()
    );
    fire_webhooks(state, app_id, req, &channels);
    Ok(())
}

fn fire_webhooks(state: &AppState, app_id: &str, req: &BroadcastRequest, channels: &[String]) {
    let app = match state.apps.get_by_id(app_id) {
        Some(a) => a,
        None => return,
    };
    for hook in &app.webhooks {
        if hook.event_types.iter().any(|e| e == "client_event") {
            for ch in channels {
                let signing_secret = hook.secret.clone().unwrap_or_else(|| app.secret.clone());
                let job = WebhookJob {
                    url: hook.url.clone(),
                    app_key: app.key.clone(),
                    app_secret: signing_secret,
                    events: vec![WebhookEvent {
                        name: req.name.clone(),
                        channel: ch.clone(),
                        event: Some(req.name.clone()),
                        data: Some(req.data.clone()),
                        socket_id: req.socket_id.clone(),
                    }],
                    app_id: Some(app_id.to_string()),
                };
                if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) =
                    state.webhook_tx.try_send(job)
                {
                    metrics::WEBHOOK_QUEUE_OVERFLOWS
                        .with_label_values(&[app_id])
                        .inc();
                    state.recorder.record_error(
                        crate::observability::ErrorKind::WebhookOverflow,
                        app_id,
                        format!("queue full, dropped client_event {}", req.name),
                        Some(ch),
                        None,
                    );
                    tracing::warn!(
                        "webhook queue full, dropped client_event {} for {app_id}/{ch}",
                        req.name
                    );
                }
            }
        }
    }
}

fn resolve_channels(req: &BroadcastRequest) -> Vec<String> {
    if let Some(channels) = &req.channels {
        channels.clone()
    } else if let Some(ch) = &req.channel {
        vec![ch.clone()]
    } else {
        vec![]
    }
}

fn build_payload(event: &str, data: &str, channel: &str) -> String {
    json!({ "event": event, "channel": channel, "data": data }).to_string()
}

use crate::{
    error::{ApiResult, AppError},
    metrics,
    observability::EventSource,
    protocol::{ChannelType, Frame},
    router::{signature::verify_signed, state::AppState},
};
use axum::{
    extract::{Path, RawQuery, State},
    Json,
};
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

// ── POST /apps/{app_id}/events ────────────────────────────────────────────────

pub async fn broadcast_event(
    Path(app_id): Path<String>,
    RawQuery(query): RawQuery,
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    verify_signed(
        &state,
        &app_id,
        "POST",
        &format!("/apps/{app_id}/events"),
        query.as_deref(),
        &body,
    )?;
    let req: BroadcastRequest = serde_json::from_slice(&body)?;
    let channels = validate_broadcast(&state, &app_id, &req)?;
    publish_broadcast(&state, &app_id, &req, &channels);

    // `info=subscription_count,user_count` → per-channel counts, as Pusher.
    match req.info.as_deref().filter(|i| !i.is_empty()) {
        Some(info) => {
            let attrs: serde_json::Map<String, Value> = channels
                .iter()
                .map(|ch| (ch.clone(), channel_attributes(&state, &app_id, info, ch)))
                .collect();
            Ok(Json(json!({ "channels": attrs })))
        }
        None => Ok(Json(json!({}))),
    }
}

// ── POST /apps/{app_id}/batch_events ─────────────────────────────────────────

pub async fn broadcast_batch(
    Path(app_id): Path<String>,
    RawQuery(query): RawQuery,
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    verify_signed(
        &state,
        &app_id,
        "POST",
        &format!("/apps/{app_id}/batch_events"),
        query.as_deref(),
        &body,
    )?;
    let batch: BatchBroadcastRequest = serde_json::from_slice(&body)?;
    if batch.batch.len() > MAX_BATCH_EVENTS {
        return Err(AppError::BatchTooLarge(MAX_BATCH_EVENTS));
    }
    // Validate every event before publishing any, so a bad event later in
    // the batch can't leave the earlier ones half-delivered.
    let validated = batch
        .batch
        .iter()
        .map(|req| validate_broadcast(&state, &app_id, req).map(|chs| (req, chs)))
        .collect::<Result<Vec<_>, _>>()?;
    for (req, channels) in &validated {
        publish_broadcast(&state, &app_id, req, channels);
    }

    // With `info` on any event, return attributes per event, in order.
    if !validated
        .iter()
        .any(|(req, _)| req.info.as_deref().is_some_and(|i| !i.is_empty()))
    {
        return Ok(Json(json!({})));
    }
    let attrs: Vec<Value> = validated
        .iter()
        .map(
            |(req, channels)| match (req.info.as_deref(), channels.first()) {
                (Some(info), Some(ch)) if !info.is_empty() => {
                    channel_attributes(&state, &app_id, info, ch)
                }
                _ => json!({}),
            },
        )
        .collect();
    Ok(Json(json!({ "batch": attrs })))
}

/// The attributes named in a comma-separated `info` (`subscription_count`,
/// `user_count`) for one channel. `user_count` applies to presence channels
/// only, as in Pusher.
fn channel_attributes(state: &AppState, app_id: &str, info: &str, channel: &str) -> Value {
    let wanted: Vec<&str> = info.split(',').map(str::trim).collect();
    let ch = state.channels.channel_info(app_id, channel);
    let mut out = serde_json::Map::new();
    if wanted.contains(&"subscription_count") {
        out.insert("subscription_count".into(), json!(ch.subscriber_count));
    }
    if wanted.contains(&"user_count") {
        if let Some(members) = &ch.presence {
            out.insert("user_count".into(), json!(members.len()));
        } else if ChannelType::from_name(channel) == ChannelType::Presence {
            out.insert("user_count".into(), json!(0));
        }
    }
    Value::Object(out)
}

// ── Broadcast helpers ─────────────────────────────────────────────────────────

/// Max events in one `batch_events` call (same as Pusher).
pub const MAX_BATCH_EVENTS: usize = 10;

/// Check one event against the size, name, channel-count and allowlist
/// limits. Returns the resolved channel list.
pub(super) fn validate_broadcast(
    state: &AppState,
    app_id: &str,
    req: &BroadcastRequest,
) -> Result<Vec<String>, AppError> {
    // `pusher:` / `pusher_internal:` are protocol events; letting a publish
    // use them would let it spoof subscriptions or presence members.
    if req.name.is_empty()
        || req.name.len() > state.config.max_event_name_length
        || req.name.starts_with("pusher:")
        || req.name.starts_with("pusher_internal:")
    {
        return Err(AppError::InvalidEventName(req.name.clone()));
    }
    if req.data.len() > state.config.max_event_payload_kb * 1024 {
        return Err(AppError::PayloadTooLarge(state.config.max_event_payload_kb));
    }

    let channels = resolve_channels(req);
    if channels.len() > state.config.max_event_channels_at_once {
        return Err(AppError::TooManyChannels);
    }

    if let Some(bad) = channels
        .iter()
        .find(|c| !ChannelType::is_valid_name(c) || c.len() > state.config.max_channel_name_length)
    {
        return Err(AppError::InvalidChannelName(bad.clone()));
    }

    // Per-app channel-name allowlist applies to publish too. We reject the
    // whole batch if any channel is outside the allowlist so partial-publish
    // semantics stay simple. Send-to-user channels are always allowed.
    if let Some(app) = state.apps.get_by_id(app_id) {
        if let Some(bad) = channels.iter().find(|c| {
            ChannelType::from_name(c) != ChannelType::ServerToUser && !app.channel_allowed(c)
        }) {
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

    Ok(channels)
}

/// Deliver an already-validated event to local subscribers. Returns how
/// many subscriber receivers it was handed to.
pub(super) fn publish_broadcast(
    state: &AppState,
    app_id: &str,
    req: &BroadcastRequest,
    channels: &[String],
) -> usize {
    let mut delivered = 0;
    for channel in channels {
        let payload_str = build_payload(&req.name, &req.data, channel);
        let size = payload_str.len();
        let payload = Frame::from(payload_str);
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

        delivered += state
            .channels
            .publish_raw(app_id, channel, payload, req.socket_id.as_deref());

        metrics::MESSAGES_PUBLISHED
            .with_label_values(&[app_id, ch_type.label()])
            .inc();
    }

    info!(
        "broadcast '{}' to {} channel(s) in app={app_id}",
        req.name,
        channels.len()
    );
    for ch in channels {
        crate::audit!(
            "publish",
            app_id = %app_id,
            channel = %ch,
            event = %req.name,
            source = "rest",
            size = req.data.len(),
        );
    }
    delivered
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

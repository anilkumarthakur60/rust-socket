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
    Ok(Json(json!({})))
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
    Ok(Json(json!({})))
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
    if req.name.len() > state.config.max_event_name_length {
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

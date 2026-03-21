//! Write endpoints behind the dashboard's Debug Console. Mounted only when
//! `admin.debug_console = true`, and only the global admin key can call them
//! (a per-app `viewer_key` never matches these paths).

use crate::{
    crypto::sign_channel_auth,
    error::{ApiResult, AppError},
    protocol::ChannelType,
    router::{
        events::{publish_broadcast, validate_broadcast, BroadcastRequest},
        state::AppState,
    },
};
use axum::{extract::State, Json};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;

#[derive(Deserialize)]
pub struct SignRequest {
    pub app_id: String,
    pub socket_id: String,
    pub channel: String,
    pub channel_data: Option<String>,
}

/// `POST /dashboard/api/sign` — sign a private/presence subscribe for the
/// console's own socket.
pub async fn sign(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SignRequest>,
) -> ApiResult<Json<Value>> {
    let app = state
        .apps
        .get_by_id(&req.app_id)
        .ok_or_else(|| AppError::AppNotFound(req.app_id.clone()))?;
    if !ChannelType::from_name(&req.channel).requires_auth() {
        return Err(AppError::InvalidChannelName(req.channel));
    }
    let sig = sign_channel_auth(
        &app.secret,
        &req.socket_id,
        &req.channel,
        req.channel_data.as_deref(),
    );
    Ok(Json(json!({ "auth": format!("{}:{sig}", app.key) })))
}

#[derive(Deserialize)]
pub struct PublishRequest {
    pub app_id: String,
    pub channel: String,
    pub event: String,
    /// Any JSON; strings are sent as-is, everything else JSON-encoded.
    #[serde(default)]
    pub data: Value,
}

/// `POST /dashboard/api/publish` — publish an event, with the same limits
/// as the REST `/events` endpoint.
pub async fn publish(
    State(state): State<Arc<AppState>>,
    Json(req): Json<PublishRequest>,
) -> ApiResult<Json<Value>> {
    if state.apps.get_by_id(&req.app_id).is_none() {
        return Err(AppError::AppNotFound(req.app_id));
    }
    let broadcast = BroadcastRequest {
        name: req.event,
        data: match req.data {
            Value::String(s) => s,
            other => other.to_string(),
        },
        channels: None,
        channel: Some(req.channel),
        socket_id: None,
        info: None,
    };
    let channels = validate_broadcast(&state, &req.app_id, &broadcast)?;
    let delivered = publish_broadcast(&state, &req.app_id, &broadcast, &channels);
    Ok(Json(json!({ "delivered": delivered })))
}

use crate::{
    crypto::sign_channel_auth,
    error::{AppError, ApiResult},
    handlers::websocket::AppState,
    protocol::ChannelType,
};
use axum::{extract::{Path, State}, Json};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

#[derive(Deserialize)]
pub struct AuthRequest {
    pub socket_id: String,
    pub channel_name: String,
    pub channel_data: Option<String>,
}

#[derive(Serialize)]
pub struct AuthResponse {
    pub auth: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel_data: Option<String>,
}

/// POST /apps/{app_id}/auth
/// Signs a channel auth token for private/presence channel subscriptions.
pub async fn auth_handler(
    Path(app_id): Path<String>,
    State(state): State<Arc<AppState>>,
    Json(body): Json<AuthRequest>,
) -> ApiResult<Json<AuthResponse>> {
    let app = state
        .app_manager
        .find_by_id(&app_id)
        .ok_or_else(|| AppError::AppNotFound(app_id.clone()))?;

    let ch_type = ChannelType::from_name(&body.channel_name);
    if !ch_type.requires_auth() {
        return Err(AppError::Unauthorized);
    }

    let sig = sign_channel_auth(
        &app.secret,
        &body.socket_id,
        &body.channel_name,
        body.channel_data.as_deref(),
    );

    Ok(Json(AuthResponse {
        auth: format!("{}:{}", app.key, sig),
        channel_data: body.channel_data,
    }))
}

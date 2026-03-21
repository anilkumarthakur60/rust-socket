use crate::{
    crypto::sign_channel_auth,
    error::{ApiResult, AppError},
    protocol::ChannelType,
    router::{signature::verify_signed, state::AppState},
};
use axum::{
    extract::{Path, RawQuery, State},
    Json,
};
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

/// `POST /apps/{app_id}/auth` — sign a channel auth token.
///
/// Server-to-server only: the request must carry a Pusher REST signature
/// (same as `/events`). Your backend authorizes the user first, then calls
/// this; a browser must never reach it directly, otherwise anyone could
/// subscribe to any private/presence channel.
pub async fn auth_handler(
    Path(app_id): Path<String>,
    RawQuery(query): RawQuery,
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> ApiResult<Json<AuthResponse>> {
    let app = verify_signed(
        &state,
        &app_id,
        "POST",
        &format!("/apps/{app_id}/auth"),
        query.as_deref(),
        &body,
    )?;
    let body: AuthRequest = serde_json::from_slice(&body)?;

    // Pusher socket ids are `<digits>.<digits>`; anything else can't belong
    // to a live connection.
    let valid_socket_id = body.socket_id.split_once('.').is_some_and(|(a, b)| {
        !a.is_empty()
            && !b.is_empty()
            && a.bytes().all(|c| c.is_ascii_digit())
            && b.bytes().all(|c| c.is_ascii_digit())
    });
    if !valid_socket_id {
        return Err(AppError::Unauthorized);
    }

    if !ChannelType::from_name(&body.channel_name).requires_auth() {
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

use crate::{
    connection::writer::CloseReason,
    error::ApiResult,
    router::{signature::verify_signed, state::AppState},
};
use axum::{
    extract::{Path, RawQuery, State},
    Json,
};
use serde_json::{json, Value};
use std::sync::Arc;

/// `POST /apps/{app_id}/users/{user_id}/terminate_connections` — close every
/// socket signed in as `user_id` (e.g. on logout or ban) with code 4009,
/// which tells Pusher SDKs not to reconnect. Signed like any REST call.
pub async fn terminate_user_connections(
    Path((app_id, user_id)): Path<(String, String)>,
    RawQuery(query): RawQuery,
    State(state): State<Arc<AppState>>,
    body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    verify_signed(
        &state,
        &app_id,
        "POST",
        &format!("/apps/{app_id}/users/{user_id}/terminate_connections"),
        query.as_deref(),
        &body,
    )?;
    let sockets = state.conn_registry.for_user(&app_id, &user_id);
    for entry in &sockets {
        entry.close_with(CloseReason::TERMINATED);
    }
    crate::audit!(
        "terminate_user",
        app_id = %app_id,
        user_id = %user_id,
        sockets = sockets.len(),
    );
    Ok(Json(json!({})))
}

use crate::{
    error::{ApiResult, AppError},
    protocol::ChannelType,
    router::{events::SignedQuery, state::AppState},
};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashMap, sync::Arc};

// ── GET /apps/{app_id}/channels ───────────────────────────────────────────────

/// `filter_by_prefix` and `info` extend the standard signed-query params.
#[derive(Deserialize)]
pub struct ChannelsQuery {
    #[serde(flatten)]
    pub auth: SignedQuery,
    pub filter_by_prefix: Option<String>,
    pub info: Option<String>,
}

pub async fn get_channels(
    Path(app_id): Path<String>,
    Query(q): Query<ChannelsQuery>,
    State(state): State<Arc<AppState>>,
    _body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    super::events::verify_signed(
        &state,
        &app_id,
        "GET",
        &format!("/apps/{app_id}/channels"),
        &q.auth,
    )?;

    let prefix = q.filter_by_prefix.as_deref().unwrap_or("");
    let want_subs = q
        .info
        .as_deref()
        .unwrap_or("")
        .contains("subscription_count");
    let want_users = q.info.as_deref().unwrap_or("").contains("user_count");

    let map: HashMap<String, Value> = state
        .channels
        .app_channels(&app_id)
        .into_iter()
        .filter(|c| c.starts_with(prefix))
        .map(|c| {
            let mut val = json!({});
            let is_presence = ChannelType::from_name(&c) == ChannelType::Presence;
            if want_subs || (want_users && is_presence) {
                let info = state.channels.channel_info(&app_id, &c);
                if want_subs {
                    val["subscription_count"] = json!(info.subscriber_count);
                }
                if want_users && is_presence {
                    val["user_count"] = json!(info.presence.map(|p| p.len()).unwrap_or(0));
                }
            }
            (c, val)
        })
        .collect();

    Ok(Json(json!({ "channels": map })))
}

// ── GET /apps/{app_id}/channels/{channel_name} ───────────────────────────────

pub async fn get_channel(
    Path((app_id, channel_name)): Path<(String, String)>,
    Query(q): Query<SignedQuery>,
    State(state): State<Arc<AppState>>,
    _body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    super::events::verify_signed(
        &state,
        &app_id,
        "GET",
        &format!("/apps/{app_id}/channels/{channel_name}"),
        &q,
    )?;

    let info = state.channels.channel_info(&app_id, &channel_name);
    let ch_type = ChannelType::from_name(&channel_name);

    let mut result = json!({
        "occupied":           info.occupied,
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
    Query(q): Query<SignedQuery>,
    State(state): State<Arc<AppState>>,
    _body: axum::body::Bytes,
) -> ApiResult<Json<Value>> {
    super::events::verify_signed(
        &state,
        &app_id,
        "GET",
        &format!("/apps/{app_id}/channels/{channel_name}/users"),
        &q,
    )?;

    if ChannelType::from_name(&channel_name) != ChannelType::Presence {
        return Err(AppError::InvalidChannelName(
            "Only presence channels have users".into(),
        ));
    }

    let users: Vec<Value> = state
        .channels
        .channel_info(&app_id, &channel_name)
        .presence
        .unwrap_or_default()
        .into_iter()
        .map(|m| json!({ "id": m.user_id }))
        .collect();

    Ok(Json(json!({ "users": users })))
}

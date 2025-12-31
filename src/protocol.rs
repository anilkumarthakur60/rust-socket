use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

// ── Inbound (client → server) ────────────────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct ClientEvent {
    pub event: String,
    pub data: Option<Value>,
    pub channel: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct SubscribeData {
    pub channel: String,
    pub auth: Option<String>,
    pub channel_data: Option<String>,
}

// ── Outbound (server → client) ───────────────────────────────────────────────

#[derive(Debug, Serialize, Clone)]
pub struct ServerEvent {
    pub event: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
}

impl ServerEvent {
    pub fn connection_established(socket_id: &str, activity_timeout: u64) -> Self {
        ServerEvent {
            event: "pusher:connection_established".to_string(),
            channel: None,
            data: Some(serde_json::json!({
                "socket_id": socket_id,
                "activity_timeout": activity_timeout,
            })),
        }
    }

    pub fn subscription_succeeded(channel: &str, data: Value) -> Self {
        ServerEvent {
            event: "pusher_internal:subscription_succeeded".to_string(),
            channel: Some(channel.to_string()),
            data: Some(data),
        }
    }

    pub fn subscription_error(channel: &str, message: &str) -> Self {
        ServerEvent {
            event: "pusher:subscription_error".to_string(),
            channel: Some(channel.to_string()),
            data: Some(serde_json::json!({
                "type": "AuthError",
                "error": message,
                "status": 403,
            })),
        }
    }

    pub fn pong() -> Self {
        ServerEvent {
            event: "pusher:pong".to_string(),
            channel: None,
            data: None,
        }
    }

    pub fn error(code: u32, message: &str) -> Self {
        ServerEvent {
            event: "pusher:error".to_string(),
            channel: None,
            data: Some(serde_json::json!({ "code": code, "message": message })),
        }
    }

    pub fn member_added(channel: &str, user_id: &str, user_info: Value) -> Self {
        ServerEvent {
            event: "pusher_internal:member_added".to_string(),
            channel: Some(channel.to_string()),
            data: Some(serde_json::json!({ "user_id": user_id, "user_info": user_info })),
        }
    }

    pub fn member_removed(channel: &str, user_id: &str) -> Self {
        ServerEvent {
            event: "pusher_internal:member_removed".to_string(),
            channel: Some(channel.to_string()),
            data: Some(serde_json::json!({ "user_id": user_id })),
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    pub fn to_arc_str(&self) -> Arc<str> {
        Arc::from(self.to_json().as_str())
    }
}

// ── Channel broadcast message ─────────────────────────────────────────────────
// Sent through tokio::sync::broadcast channels for zero-copy fan-out.

#[derive(Clone)]
pub struct ChannelMessage {
    /// Serialized JSON payload — shared via Arc to avoid cloning per subscriber.
    pub payload: Arc<str>,
    /// Optional socket_id to exclude (client events must not echo back to sender).
    pub exclude_socket_id: Option<Arc<str>>,
}

impl ChannelMessage {
    pub fn new(payload: Arc<str>) -> Self {
        ChannelMessage { payload, exclude_socket_id: None }
    }

    pub fn excluding(payload: Arc<str>, socket_id: Arc<str>) -> Self {
        ChannelMessage { payload, exclude_socket_id: Some(socket_id) }
    }
}

// ── Channel type ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelType {
    Public,
    Private,
    Presence,
    PrivateEncrypted,
}

impl ChannelType {
    pub fn from_name(name: &str) -> Self {
        if name.starts_with("presence-") {
            ChannelType::Presence
        } else if name.starts_with("private-encrypted-") {
            ChannelType::PrivateEncrypted
        } else if name.starts_with("private-") {
            ChannelType::Private
        } else {
            ChannelType::Public
        }
    }

    pub fn requires_auth(&self) -> bool {
        matches!(
            self,
            ChannelType::Private | ChannelType::Presence | ChannelType::PrivateEncrypted
        )
    }
}

// ── REST API types ────────────────────────────────────────────────────────────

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

// ── Presence ──────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceMember {
    pub user_id: String,
    pub user_info: Value,
}

// ── Redis envelope (cross-node broadcast) ────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct RedisEnvelope {
    pub app_id: String,
    pub channel: String,
    pub payload: String,
    pub exclude_socket_id: Option<String>,
}

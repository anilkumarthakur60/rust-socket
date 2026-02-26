use serde::Serialize;
use serde_json::Value;
use std::sync::Arc;

/// A frame sent from the server to a WebSocket client.
#[derive(Debug, Clone, Serialize)]
pub struct ServerEvent {
    pub event: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub channel: Option<String>,
}

impl ServerEvent {
    pub fn connection_established(socket_id: &str, activity_timeout: u64) -> Self {
        Self {
            event: "pusher:connection_established".into(),
            channel: None,
            data: Some(serde_json::json!({
                "socket_id": socket_id,
                "activity_timeout": activity_timeout,
            })),
        }
    }

    pub fn subscription_succeeded(channel: &str, data: Value) -> Self {
        Self {
            event: "pusher_internal:subscription_succeeded".into(),
            channel: Some(channel.into()),
            data: Some(data),
        }
    }

    pub fn subscription_error(channel: &str, message: &str) -> Self {
        Self {
            event: "pusher:subscription_error".into(),
            channel: Some(channel.into()),
            data: Some(serde_json::json!({
                "type": "AuthError",
                "error": message,
                "status": 403,
            })),
        }
    }

    pub fn pong() -> Self {
        Self {
            event: "pusher:pong".into(),
            channel: None,
            data: None,
        }
    }

    pub fn error(code: u32, message: &str) -> Self {
        Self {
            event: "pusher:error".into(),
            channel: None,
            data: Some(serde_json::json!({ "code": code, "message": message })),
        }
    }

    pub fn member_added(channel: &str, user_id: &str, user_info: Value) -> Self {
        Self {
            event: "pusher_internal:member_added".into(),
            channel: Some(channel.into()),
            data: Some(serde_json::json!({ "user_id": user_id, "user_info": user_info })),
        }
    }

    pub fn member_removed(channel: &str, user_id: &str) -> Self {
        Self {
            event: "pusher_internal:member_removed".into(),
            channel: Some(channel.into()),
            data: Some(serde_json::json!({ "user_id": user_id })),
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Serialize once into a reference-counted string for zero-copy broadcast.
    pub fn to_arc_str(&self) -> Arc<str> {
        Arc::from(self.to_json().as_str())
    }
}

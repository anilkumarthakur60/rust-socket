use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

/// A serialized frame ready to write to a WebSocket. Reference-counted
/// bytes: serialized once per publish, then cloned (one atomic increment)
/// into every subscriber's queue and written without copying.
pub type Frame = axum::extract::ws::Utf8Bytes;

/// A message fanned out through a channel's broadcast ring buffer.
#[derive(Clone)]
pub struct ChannelMessage {
    pub payload: Frame,
    /// When set, the per-connection bridge task skips delivery to this socket.
    pub exclude_socket_id: Option<Arc<str>>,
}

impl ChannelMessage {
    pub fn new(payload: Frame) -> Self {
        Self {
            payload,
            exclude_socket_id: None,
        }
    }

    pub fn excluding(payload: Frame, socket_id: Arc<str>) -> Self {
        Self {
            payload,
            exclude_socket_id: Some(socket_id),
        }
    }
}

/// Pusher channel prefix classification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelType {
    Public,
    Private,
    PrivateEncrypted,
    Presence,
}

impl ChannelType {
    pub fn from_name(name: &str) -> Self {
        if name.starts_with("presence-") {
            Self::Presence
        } else if name.starts_with("private-encrypted-") {
            Self::PrivateEncrypted
        } else if name.starts_with("private-") {
            Self::Private
        } else {
            Self::Public
        }
    }

    /// Cache channels (`cache-`, `private-cache-`, `private-encrypted-cache-`,
    /// `presence-cache-`) remember their last event for new subscribers.
    pub fn is_cache(name: &str) -> bool {
        [
            "cache-",
            "private-cache-",
            "private-encrypted-cache-",
            "presence-cache-",
        ]
        .iter()
        .any(|p| name.starts_with(p))
    }

    pub fn requires_auth(&self) -> bool {
        matches!(
            self,
            Self::Private | Self::PrivateEncrypted | Self::Presence
        )
    }

    /// Short string used as a Prometheus label value.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Private | Self::PrivateEncrypted => "private",
            Self::Presence => "presence",
        }
    }
}

/// A member of a presence channel.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceMember {
    pub user_id: String,
    pub user_info: Value,
}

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
    /// `#server-to-user-{id}`: only the socket signed in as `{id}` may
    /// subscribe; the app's backend publishes to it to reach that user.
    ServerToUser,
    /// Any other `#`-prefixed name: reserved, never subscribable.
    Reserved,
}

/// Prefix of the per-user channel used by `pusher:signin` / send-to-user.
pub const SERVER_TO_USER_PREFIX: &str = "#server-to-user-";

/// Non-empty and only characters Pusher allows in channel names and user
/// ids: ASCII letters, digits and `_ - = @ , . ;`.
pub fn is_valid_id(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-=@,.;".contains(&b))
}

impl ChannelType {
    pub fn from_name(name: &str) -> Self {
        if name.starts_with(SERVER_TO_USER_PREFIX) {
            Self::ServerToUser
        } else if name.starts_with('#') {
            Self::Reserved
        } else if name.starts_with("presence-") {
            Self::Presence
        } else if name.starts_with("private-encrypted-") {
            Self::PrivateEncrypted
        } else if name.starts_with("private-") {
            Self::Private
        } else {
            Self::Public
        }
    }

    /// Pusher's naming rule: letters, digits and `_ - = @ , . ;` only, plus
    /// the `#server-to-user-` prefix for per-user channels. Also keeps `\0`
    /// (the internal key separator) and control characters out.
    pub fn is_valid_name(name: &str) -> bool {
        let body = name.strip_prefix(SERVER_TO_USER_PREFIX).unwrap_or(name);
        is_valid_id(body)
    }

    /// The user id of a `#server-to-user-{id}` channel.
    pub fn server_to_user_id(name: &str) -> Option<&str> {
        name.strip_prefix(SERVER_TO_USER_PREFIX)
            .filter(|id| !id.is_empty())
    }

    /// Channels that accept `client-*` events.
    pub fn allows_client_events(&self) -> bool {
        matches!(
            self,
            Self::Private | Self::PrivateEncrypted | Self::Presence
        )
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
            Self::ServerToUser => "user",
            Self::Reserved => "reserved",
        }
    }
}

/// A member of a presence channel.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PresenceMember {
    pub user_id: String,
    pub user_info: Value,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_name_rules() {
        for ok in [
            "news",
            "private-App.Models.User.1",
            "presence-room_1=a@b,c;d",
            "private-encrypted-cache-x",
            "#server-to-user-42",
            "#server-to-user-a.b@c",
        ] {
            assert!(ChannelType::is_valid_name(ok), "{ok}");
        }
        for bad in [
            "",
            "has space",
            "slash/name",
            "nul\0byte",
            "#internal",
            "#server-to-user-",
            "#server-to-user-a b",
            "emoji-\u{1F600}",
        ] {
            assert!(!ChannelType::is_valid_name(bad), "{bad:?}");
        }
    }
}

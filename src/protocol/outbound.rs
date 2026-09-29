use super::types::Frame;
use serde::Serialize;
use serde_json::Value;

/// The Pusher protocol carries `data` of connection, subscription and
/// presence events as a JSON-*encoded string*, not a nested object.
/// pusher-js accepts either, but other SDKs (Swift, Android, Flutter)
/// expect the string form.
fn encoded(v: Value) -> Option<Value> {
    Some(Value::String(v.to_string()))
}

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
            data: encoded(serde_json::json!({
                "socket_id": socket_id,
                "activity_timeout": activity_timeout,
            })),
        }
    }

    pub fn subscription_succeeded(channel: &str, data: Value) -> Self {
        Self {
            event: "pusher_internal:subscription_succeeded".into(),
            channel: Some(channel.into()),
            data: encoded(data),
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
            data: encoded(serde_json::json!({})),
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
            data: encoded(serde_json::json!({ "user_id": user_id, "user_info": user_info })),
        }
    }

    pub fn member_removed(channel: &str, user_id: &str) -> Self {
        Self {
            event: "pusher_internal:member_removed".into(),
            channel: Some(channel.into()),
            data: encoded(serde_json::json!({ "user_id": user_id })),
        }
    }

    /// Successful `pusher:signin`; pusher-js reads `user_data` back.
    pub fn signin_success(user_data: &str) -> Self {
        Self {
            event: "pusher:signin_success".into(),
            channel: None,
            data: encoded(serde_json::json!({ "user_data": user_data })),
        }
    }

    /// Sent instead of a cached event when a cache channel has none.
    pub fn cache_miss(channel: &str) -> Self {
        Self {
            event: "pusher:cache_miss".into(),
            channel: Some(channel.into()),
            data: None,
        }
    }

    /// The number of sockets subscribed to `channel` changed (apps with
    /// `subscription_count` on). pusher-js keeps it in
    /// `channel.subscriptionCount` and emits `pusher:subscription_count`.
    pub fn subscription_count(channel: &str, count: usize) -> Self {
        Self {
            event: "pusher_internal:subscription_count".into(),
            channel: Some(channel.into()),
            data: encoded(serde_json::json!({ "subscription_count": count })),
        }
    }

    /// Users on the signed-in user's watchlist came `online` or went
    /// `offline` (pusher-js: `pusher.user.watchlist.bind(name, …)`).
    pub fn watchlist_events(name: &str, user_ids: &[String]) -> Self {
        Self {
            event: "pusher_internal:watchlist_events".into(),
            channel: None,
            data: encoded(serde_json::json!({
                "events": [{ "name": name, "user_ids": user_ids }],
            })),
        }
    }

    pub fn to_json(&self) -> String {
        serde_json::to_string(self).unwrap_or_default()
    }

    /// Serialize once into a reference-counted frame for zero-copy broadcast.
    pub fn to_frame(&self) -> Frame {
        Frame::from(self.to_json())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(e: &ServerEvent) -> Value {
        serde_json::from_str(&e.to_json()).unwrap()
    }

    #[test]
    fn spec_events_carry_string_data() {
        let est = frame(&ServerEvent::connection_established("1.2", 120));
        let inner: Value = serde_json::from_str(est["data"].as_str().unwrap()).unwrap();
        assert_eq!(inner["socket_id"], "1.2");
        assert_eq!(inner["activity_timeout"], 120);

        for e in [
            ServerEvent::subscription_succeeded("c", serde_json::json!({})),
            ServerEvent::member_added("presence-c", "1", Value::Null),
            ServerEvent::member_removed("presence-c", "1"),
            ServerEvent::pong(),
            ServerEvent::subscription_count("c", 2),
            ServerEvent::watchlist_events("online", &["1".into()]),
        ] {
            assert!(frame(&e)["data"].is_string(), "{}", e.to_json());
        }
    }

    #[test]
    fn subscription_count_and_watchlist_match_pusher() {
        let count = frame(&ServerEvent::subscription_count("news", 3));
        assert_eq!(count["event"], "pusher_internal:subscription_count");
        assert_eq!(count["channel"], "news");
        let data: Value = serde_json::from_str(count["data"].as_str().unwrap()).unwrap();
        assert_eq!(data, serde_json::json!({ "subscription_count": 3 }));

        let online = frame(&ServerEvent::watchlist_events("online", &["ada".into()]));
        assert_eq!(online["event"], "pusher_internal:watchlist_events");
        assert!(online.get("channel").is_none());
        let data: Value = serde_json::from_str(online["data"].as_str().unwrap()).unwrap();
        assert_eq!(
            data,
            serde_json::json!({ "events": [{ "name": "online", "user_ids": ["ada"] }] })
        );
    }

    #[test]
    fn errors_carry_object_data() {
        assert_eq!(frame(&ServerEvent::error(4001, "x"))["data"]["code"], 4001);
        assert_eq!(
            frame(&ServerEvent::subscription_error("c", "x"))["data"]["status"],
            403
        );
    }
}

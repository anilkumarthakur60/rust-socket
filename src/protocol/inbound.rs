use serde::Deserialize;
use serde_json::Value;

/// A frame received from a WebSocket client.
#[derive(Debug, Deserialize)]
pub struct ClientEvent {
    pub event: String,
    pub data: Option<Value>,
    pub channel: Option<String>,
}

/// Payload inside a `pusher:subscribe` event's `data` field.
#[derive(Debug, Deserialize)]
pub struct SubscribeData {
    pub channel: String,
    pub auth: Option<String>,
    pub channel_data: Option<String>,
}

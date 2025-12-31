use serde::{Deserialize, Serialize};
use std::path::Path;
use anyhow::{Context, Result};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,

    pub apps: Vec<AppConfig>,

    #[serde(default)]
    pub redis: RedisConfig,
    #[serde(default)]
    pub rate_limit: RateLimitConfig,
    #[serde(default)]
    pub tls: TlsConfig,

    // Broadcast ring-buffer capacity per channel (messages).
    // Subscribers that fall behind by more than this many messages will lag.
    #[serde(default = "default_channel_capacity")]
    pub channel_capacity: usize,

    // Outbound mpsc buffer per WebSocket connection (messages).
    #[serde(default = "default_client_buffer")]
    pub client_message_buffer: usize,

    #[serde(default = "default_activity_timeout")]
    pub activity_timeout_secs: u64,

    #[serde(default = "default_max_channel_name_length")]
    pub max_channel_name_length: usize,
    #[serde(default = "default_max_event_channels_at_once")]
    pub max_event_channels_at_once: usize,
    #[serde(default = "default_max_event_name_length")]
    pub max_event_name_length: usize,
    #[serde(default = "default_max_event_payload_kb")]
    pub max_event_payload_kb: usize,
    #[serde(default = "default_max_presence_members")]
    pub max_presence_members: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub id: String,
    pub key: String,
    pub secret: String,
    pub name: String,
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    #[serde(default = "default_true")]
    pub enable_client_messages: bool,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub webhooks: Vec<WebhookConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookConfig {
    pub url: String,
    pub event_types: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RedisConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_redis_url")]
    pub url: String,
    /// Redis channel name for cross-node broadcast.
    #[serde(default = "default_redis_channel")]
    pub channel: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TlsConfig {
    #[serde(default)]
    pub enabled: bool,
    pub cert_path: Option<String>,
    pub key_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Max inbound messages per second per WebSocket connection.
    #[serde(default = "default_msg_per_sec")]
    pub max_messages_per_second: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        RateLimitConfig {
            enabled: true,
            max_messages_per_second: default_msg_per_sec(),
        }
    }
}

// ── Defaults ─────────────────────────────────────────────────────────────────

fn default_host() -> String { "0.0.0.0".to_string() }
fn default_port() -> u16 { 6001 }
fn default_max_connections() -> usize { 10_000 }
fn default_channel_capacity() -> usize { 256 }
fn default_client_buffer() -> usize { 64 }
fn default_activity_timeout() -> u64 { 120 }
fn default_max_channel_name_length() -> usize { 200 }
fn default_max_event_channels_at_once() -> usize { 100 }
fn default_max_event_name_length() -> usize { 200 }
fn default_max_event_payload_kb() -> usize { 100 }
fn default_max_presence_members() -> usize { 100 }
fn default_msg_per_sec() -> u32 { 200 }
fn default_redis_url() -> String { "redis://127.0.0.1:6379".to_string() }
fn default_redis_channel() -> String { "pusher:broadcast".to_string() }
fn default_true() -> bool { true }

impl Config {
    pub fn load() -> Result<Self> {
        if let Ok(json) = std::env::var("PUSHER_CONFIG") {
            return serde_json::from_str(&json).context("PUSHER_CONFIG parse error");
        }

        let path = std::env::var("CONFIG_PATH").unwrap_or_else(|_| "config.json".to_string());
        if Path::new(&path).exists() {
            let content = std::fs::read_to_string(&path)
                .with_context(|| format!("Cannot read config file: {path}"))?;
            return serde_json::from_str(&content).context("Config file parse error");
        }

        Ok(Config {
            host: std::env::var("HOST").unwrap_or_else(|_| default_host()),
            port: std::env::var("PORT")
                .ok().and_then(|p| p.parse().ok()).unwrap_or_else(default_port),
            apps: vec![AppConfig {
                id: std::env::var("APP_ID").unwrap_or_else(|_| "app-1".to_string()),
                key: std::env::var("APP_KEY").unwrap_or_else(|_| "app-key".to_string()),
                secret: std::env::var("APP_SECRET").unwrap_or_else(|_| "app-secret".to_string()),
                name: "Default App".to_string(),
                max_connections: default_max_connections(),
                enable_client_messages: true,
                enabled: true,
                webhooks: vec![],
            }],
            redis: RedisConfig {
                enabled: std::env::var("REDIS_ENABLED")
                    .map(|v| v == "true" || v == "1")
                    .unwrap_or(false),
                url: std::env::var("REDIS_URL").unwrap_or_else(|_| default_redis_url()),
                channel: default_redis_channel(),
            },
            rate_limit: RateLimitConfig::default(),
            tls: TlsConfig::default(),
            channel_capacity: default_channel_capacity(),
            client_message_buffer: default_client_buffer(),
            activity_timeout_secs: default_activity_timeout(),
            max_channel_name_length: default_max_channel_name_length(),
            max_event_channels_at_once: default_max_event_channels_at_once(),
            max_event_name_length: default_max_event_name_length(),
            max_event_payload_kb: default_max_event_payload_kb(),
            max_presence_members: default_max_presence_members(),
        })
    }

    pub fn addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

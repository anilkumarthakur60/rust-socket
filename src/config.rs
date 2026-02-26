use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    #[default]
    Pretty,
    Json,
}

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

    // ── Tokio runtime ─────────────────────────────────────────────────────────
    /// Number of worker threads. Defaults to logical CPU count.
    /// For 1M connections pin this to the number of physical cores.
    #[serde(default)]
    pub worker_threads: Option<usize>,

    // ── Memory tuning ─────────────────────────────────────────────────────────
    /// broadcast ring-buffer capacity per channel.
    /// Lower = less memory, higher drop rate on slow consumers.
    /// 128 is a good balance for 1M-connection deployments.
    #[serde(default = "default_channel_capacity")]
    pub channel_capacity: usize,

    /// Bounded outbound mpsc buffer per WebSocket connection (messages).
    /// Slow clients that fill this buffer get messages dropped (not stalled).
    /// Keep low (≤32) to bound per-connection heap to ~6 KB.
    #[serde(default = "default_client_buffer")]
    pub client_message_buffer: usize,

    // ── Connection lifecycle ──────────────────────────────────────────────────
    /// Seconds of total silence before we send a pusher:ping.
    #[serde(default = "default_activity_timeout")]
    pub activity_timeout_secs: u64,

    /// Max channels a single connection may subscribe to.
    /// Prevents a single client from creating thousands of bridge tasks.
    #[serde(default = "default_max_subs_per_conn")]
    pub max_subscriptions_per_connection: usize,

    // ── Protocol limits ───────────────────────────────────────────────────────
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

    // ── Webhook ───────────────────────────────────────────────────────────────
    /// Bounded webhook job queue depth.  Overflow jobs are dropped + counted.
    #[serde(default = "default_webhook_queue_depth")]
    pub webhook_queue_depth: usize,

    // ── Logging ───────────────────────────────────────────────────────────────
    /// `"pretty"` (default) for human-readable dev output; `"json"` for
    /// structured log aggregation (Loki, Datadog, CloudWatch, etc.).
    #[serde(default)]
    pub log_format: LogFormat,

    // ── Webhook delivery ──────────────────────────────────────────────────────
    /// Max number of webhook deliveries that run concurrently.
    #[serde(default = "default_webhook_concurrency")]
    pub webhook_concurrency: usize,

    // ── Admin dashboard ───────────────────────────────────────────────────────
    #[serde(default)]
    pub admin: AdminConfig,

    // ── Process-wide load shedding ────────────────────────────────────────────
    /// Hard cap on total concurrent WebSocket connections across all apps.
    /// Prevents OS file-descriptor exhaustion when per-app limits sum higher
    /// than the kernel ulimit. `0` (default) disables the cap.
    #[serde(default)]
    pub max_total_connections: usize,

    // ── Graceful shutdown ─────────────────────────────────────────────────────
    /// On SIGTERM / Ctrl-C, the server tells every connection to reconnect
    /// (Pusher error 4200), stops accepting new ones, and waits up to this
    /// many seconds for in-flight messages to drain before exiting.
    #[serde(default = "default_shutdown_grace")]
    pub shutdown_grace_period_secs: u64,
}

/// Configuration for the built-in monitoring dashboard (`/dashboard`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AdminConfig {
    /// Set `false` to disable the dashboard entirely.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Bearer key required on all `/dashboard/api/*` requests via
    /// `X-Admin-Key` header (or `?key=` for the SSE stream).
    /// `null` = no auth (unsafe — dev only).
    pub key: Option<String>,
}

impl Default for AdminConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            key: None,
        }
    }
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
    #[serde(default = "default_redis_channel")]
    pub channel: String,
    /// Max reconnect backoff in seconds.
    #[serde(default = "default_redis_max_backoff")]
    pub max_backoff_secs: u64,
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

// ── Defaults ──────────────────────────────────────────────────────────────────

fn default_host() -> String {
    "0.0.0.0".to_string()
}
fn default_port() -> u16 {
    6001
}
fn default_max_connections() -> usize {
    10_000
}
fn default_channel_capacity() -> usize {
    128
}
fn default_client_buffer() -> usize {
    32
}
fn default_activity_timeout() -> u64 {
    120
}
fn default_max_subs_per_conn() -> usize {
    100
}
fn default_max_channel_name_length() -> usize {
    200
}
fn default_max_event_channels_at_once() -> usize {
    100
}
fn default_max_event_name_length() -> usize {
    200
}
fn default_max_event_payload_kb() -> usize {
    100
}
fn default_max_presence_members() -> usize {
    100
}
fn default_msg_per_sec() -> u32 {
    200
}
fn default_redis_url() -> String {
    "redis://127.0.0.1:6379".to_string()
}
fn default_redis_channel() -> String {
    "pusher:broadcast".to_string()
}
fn default_redis_max_backoff() -> u64 {
    30
}
fn default_webhook_queue_depth() -> usize {
    10_000
}
fn default_webhook_concurrency() -> usize {
    16
}
fn default_shutdown_grace() -> u64 {
    30
}
fn default_true() -> bool {
    true
}

impl Config {
    pub fn load() -> Result<Self> {
        let mut cfg: Self = if let Ok(json) = std::env::var("PUSHER_CONFIG") {
            serde_json::from_str(&json).context("PUSHER_CONFIG parse error")?
        } else {
            let path = std::env::var("CONFIG_PATH").unwrap_or_else(|_| "config.json".to_string());
            if Path::new(&path).exists() {
                let content = std::fs::read_to_string(&path)
                    .with_context(|| format!("Cannot read config: {path}"))?;
                serde_json::from_str(&content).context("Config parse error")?
            } else {
                Self::from_env_fallback()
            }
        };
        cfg.resolve_env_indirection()?;
        Ok(cfg)
    }

    /// Replace `${VAR}` placeholders in fields that commonly hold secrets so
    /// operators can keep config.json checked-in without leaking the admin key.
    fn resolve_env_indirection(&mut self) -> Result<()> {
        if let Some(ref k) = self.admin.key {
            if let Some(var) = k.strip_prefix("${").and_then(|s| s.strip_suffix('}')) {
                let resolved = std::env::var(var).with_context(|| {
                    format!("admin.key references env var {var} but it is unset")
                })?;
                self.admin.key = Some(resolved);
            }
        }
        Ok(())
    }

    fn from_env_fallback() -> Self {
        Config {
            host: std::env::var("HOST").unwrap_or_else(|_| default_host()),
            port: std::env::var("PORT")
                .ok()
                .and_then(|p| p.parse().ok())
                .unwrap_or_else(default_port),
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
                max_backoff_secs: default_redis_max_backoff(),
            },
            rate_limit: RateLimitConfig::default(),
            tls: TlsConfig::default(),
            worker_threads: None,
            channel_capacity: default_channel_capacity(),
            client_message_buffer: default_client_buffer(),
            activity_timeout_secs: default_activity_timeout(),
            max_subscriptions_per_connection: default_max_subs_per_conn(),
            max_channel_name_length: default_max_channel_name_length(),
            max_event_channels_at_once: default_max_event_channels_at_once(),
            max_event_name_length: default_max_event_name_length(),
            max_event_payload_kb: default_max_event_payload_kb(),
            max_presence_members: default_max_presence_members(),
            webhook_queue_depth: default_webhook_queue_depth(),
            log_format: LogFormat::default(),
            webhook_concurrency: default_webhook_concurrency(),
            admin: AdminConfig::default(),
            max_total_connections: 0,
            shutdown_grace_period_secs: default_shutdown_grace(),
        }
    }

    pub fn addr(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    pub fn worker_threads(&self) -> usize {
        self.worker_threads.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(4)
        })
    }
}

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::{Path, PathBuf};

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

    /// Apps may be declared inline here OR — preferred — as one file per app
    /// under `apps.d/` alongside the root config. The directory wins on id
    /// conflict so an apps.d/ file can override an inline duplicate.
    #[serde(default)]
    pub apps: Vec<AppConfig>,

    /// Override the apps directory location. When unset, the loader looks for
    /// `apps.d/` next to the root config file (or `./apps.d/` if config came
    /// from `PUSHER_CONFIG` / env fallback).
    #[serde(default)]
    pub apps_dir: Option<String>,

    /// When `true`, watch `apps.d/` and auto-reload on any file change
    /// (debounced ~500 ms). When `false` (default), reload only on SIGHUP.
    /// Recommended for production; SIGHUP-only is simpler if you control
    /// deploys via an orchestrator that sends signals.
    #[serde(default)]
    pub auto_reload: bool,

    #[serde(default)]
    pub rate_limit: RateLimitConfig,
    /// Max `client-*` events per second per connection (on top of
    /// `rate_limit`). Each client event fans out to every subscriber, so
    /// this bounds amplification; Pusher's own limit is 10. 1..=10000.
    #[serde(default = "default_client_events_per_sec")]
    pub max_client_events_per_second: u32,
    #[serde(default)]
    pub tls: TlsConfig,

    // ── Tokio runtime ─────────────────────────────────────────────────────────
    /// Number of worker threads. Defaults to logical CPU count.
    /// For 1M connections pin this to the number of physical cores.
    #[serde(default)]
    pub worker_threads: Option<usize>,

    // ── Memory tuning ─────────────────────────────────────────────────────────
    /// Messages a channel buffers for its subscribers. A client that falls
    /// further behind than this on a channel is disconnected with 4100
    /// (SDKs reconnect with backoff). Slots hold references to shared
    /// payloads, so raising it costs little memory. 1..=65536.
    #[serde(default = "default_channel_capacity")]
    pub channel_capacity: usize,

    /// Per-connection queue for the server's own replies (subscription
    /// results, errors, pongs, cached events). Channel messages don't use it.
    #[serde(default = "default_client_buffer")]
    pub client_message_buffer: usize,

    /// Send each message as soon as it's written (TCP_NODELAY), instead of
    /// letting the kernel hold small writes until the previous one is
    /// acknowledged (Nagle). On: lowest latency. Off: fewer, larger packets,
    /// for very high message rates where throughput matters more.
    #[serde(default = "default_true")]
    pub tcp_nodelay: bool,

    // ── Connection lifecycle ──────────────────────────────────────────────────
    /// Sent to clients in `connection_established` as their ping interval.
    /// A connection silent for twice this long is closed; the server itself
    /// pings every 60 s.
    #[serde(default = "default_activity_timeout")]
    pub activity_timeout_secs: u64,

    /// Max channels a single connection may subscribe to.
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

    /// Hard cap on concurrent WebSocket connections from any single source
    /// IP, across all apps. Defends against a misconfigured client loop or
    /// a coordinated abuse pattern from one host. `0` (default) disables.
    /// Behind a reverse proxy, the proxy must be listed in `trusted_proxies`
    /// and forward `X-Forwarded-For` / `X-Real-IP`, otherwise every client
    /// shares the proxy's IP.
    #[serde(default)]
    pub max_connections_per_ip: usize,

    /// TCP peers allowed to set `X-Forwarded-For` / `X-Real-IP` (single IPs
    /// or CIDR ranges). Defaults to loopback, which covers nginx / Caddy on
    /// the same host. Add the proxy container's network (e.g.
    /// `172.16.0.0/12`) when the proxy runs in Docker. `[]` ignores the
    /// headers entirely.
    #[serde(default = "default_trusted_proxies")]
    pub trusted_proxies: Vec<String>,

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
    /// Bearer key required on all `/dashboard/api/*` requests via the
    /// `X-Admin-Key` header (never the URL, which proxies log).
    /// Required whenever `enabled` is true — the server refuses to start
    /// without it.
    pub key: Option<String>,
    /// Enable the Debug Console's write endpoints (`/dashboard/api/sign`,
    /// `/dashboard/api/publish`). Off by default so a leaked admin key can
    /// only read, not push events to your users.
    #[serde(default)]
    pub debug_console: bool,
}

impl Default for AdminConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            key: None,
            debug_console: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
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
    /// Optional per-app, read-only dashboard credential. When set, the
    /// `/dashboard/apps/{id}/*` endpoints accept this in addition to the
    /// global admin key. Use it to give an app's owning team visibility into
    /// only their own tenant.
    #[serde(default)]
    pub viewer_key: Option<String>,
    /// Per-app rate-limit override. When unset, the global `rate_limit` applies.
    /// Lets a chatty app raise its inbound budget without affecting quieter
    /// neighbors on the same node.
    #[serde(default)]
    pub rate_limit: Option<RateLimitConfig>,
    /// Per-app override of `max_client_events_per_second`.
    #[serde(default)]
    pub max_client_events_per_second: Option<u32>,
    /// Send `pusher_internal:subscription_count` to a public or private
    /// channel's subscribers when their number changes (at most once a
    /// second per channel), as Pusher does when the feature is turned on.
    #[serde(default)]
    pub subscription_count: bool,
    /// Per-app cap on the number of distinct channels this app may have live
    /// at once. `0` (default) = unlimited. Protects against a single tenant
    /// exhausting RAM or metric-label cardinality by subscribing to unbounded
    /// dynamically-named channels.
    #[serde(default)]
    pub max_channels: usize,
    /// Per-app override of the maximum number of presence members per
    /// presence channel. `None` (default) inherits the global
    /// `max_presence_members` setting. Lets a chatty presence app raise the
    /// cap without affecting quieter ones.
    #[serde(default)]
    pub max_presence_members: Option<usize>,
    /// Optional channel-name allowlist for this app. Each entry is a glob
    /// pattern (`*` matches any substring). Empty list (default) = allow any
    /// channel name. Applies to both subscribe and publish.
    ///
    /// Example: `["private-user.*", "presence-org.*", "build.*"]`.
    #[serde(default)]
    pub channel_allow: Vec<String>,
    #[serde(default)]
    pub webhooks: Vec<WebhookConfig>,
}

impl AppConfig {
    /// Returns true when the channel name is allowed by this app's
    /// `channel_allow` patterns. Empty list = allow everything (default).
    pub fn channel_allowed(&self, channel: &str) -> bool {
        if self.channel_allow.is_empty() {
            return true;
        }
        self.channel_allow.iter().any(|p| glob_match(p, channel))
    }
}

/// Webhook event types the server can fire.
pub const WEBHOOK_EVENT_TYPES: [&str; 7] = [
    "channel_occupied",
    "channel_vacated",
    "member_added",
    "member_removed",
    "client_event",
    "cache_miss",
    "subscription_count",
];

const MAX_ID_LEN: usize = 128;

/// App ids and keys: URL-path safe (RFC 3986 unreserved characters).
fn is_url_safe_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_ID_LEN
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._~-".contains(&b))
}

fn check_client_events(n: u32, field: &str) -> Result<()> {
    if !(1..=10_000).contains(&n) {
        anyhow::bail!("{field} must be between 1 and 10000 (got {n})");
    }
    Ok(())
}

fn check_rate_limit(rl: &RateLimitConfig, field: &str) -> Result<()> {
    if rl.enabled && rl.max_messages_per_second == 0 {
        anyhow::bail!("{field}.max_messages_per_second must be at least 1 when enabled");
    }
    Ok(())
}

/// Minimal `*`-glob matcher. No `?`, no character classes, no escape — just
/// substring matching split on `*`. Sufficient for channel-name patterns and
/// avoids pulling in `glob` for one expression.
fn glob_match(pattern: &str, s: &str) -> bool {
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return pattern == s;
    }
    let last = parts[parts.len() - 1];
    // Prefix and suffix must not overlap: "a*a" can't match "a".
    if s.len() < parts[0].len() + last.len() {
        return false;
    }
    if !s.starts_with(parts[0]) || !s.ends_with(last) {
        return false;
    }
    // The middle parts must appear in order inside the remaining slice.
    let mut idx = parts[0].len();
    let end = s.len() - last.len();
    for p in &parts[1..parts.len() - 1] {
        if p.is_empty() {
            continue;
        }
        match s.get(idx..end).and_then(|slice| slice.find(p)) {
            Some(pos) => idx += pos + p.len(),
            None => return false,
        }
    }
    true
}

#[cfg(test)]
mod glob_tests {
    use super::glob_match;
    #[test]
    fn exact() {
        assert!(glob_match("foo", "foo"));
        assert!(!glob_match("foo", "foobar"));
    }
    #[test]
    fn prefix_star() {
        assert!(glob_match("private-*", "private-room.42"));
        assert!(!glob_match("private-*", "public-room"));
    }
    #[test]
    fn suffix_star() {
        assert!(glob_match("*.events", "build.events"));
        assert!(!glob_match("*.events", "build.logs"));
    }
    #[test]
    fn middle_star() {
        assert!(glob_match("private-*.42", "private-user.42"));
        assert!(!glob_match("private-*.42", "private-user.43"));
    }
    #[test]
    fn star_only() {
        assert!(glob_match("*", "anything"));
        // Prefix and suffix may not share characters.
        assert!(!glob_match("private-a*a", "private-a"));
        assert!(glob_match("private-a*a", "private-aa"));
        assert!(!glob_match("ab*ba", "aba"));
        assert!(glob_match("*", ""));
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct WebhookConfig {
    pub url: String,
    pub event_types: Vec<String>,
    /// Optional secret used to HMAC-sign the webhook payload. When unset, the
    /// app secret is used (Pusher default).
    #[serde(default)]
    pub secret: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct TlsConfig {
    #[serde(default)]
    pub enabled: bool,
    pub cert_path: Option<String>,
    pub key_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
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
fn default_client_events_per_sec() -> u32 {
    10
}
fn default_msg_per_sec() -> u32 {
    200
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
fn default_trusted_proxies() -> Vec<String> {
    vec!["127.0.0.1".to_string(), "::1".to_string()]
}
fn default_true() -> bool {
    true
}

impl Config {
    pub fn load() -> Result<Self> {
        let (mut cfg, root_dir) = Self::load_root()?;
        cfg.merge_apps_dir(root_dir.as_deref())?;
        cfg.resolve_env_indirection()?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Read just the root config (no apps.d merge, no validation). Returns the
    /// parsed config and the directory the config file lives in (so the apps.d
    /// search knows where to look).
    fn load_root() -> Result<(Self, Option<PathBuf>)> {
        if let Ok(json) = std::env::var("PUSHER_CONFIG") {
            let cfg = serde_json::from_str(&json).context("PUSHER_CONFIG parse error")?;
            return Ok((cfg, None));
        }
        let path = std::env::var("CONFIG_PATH").unwrap_or_else(|_| "config.json".to_string());
        let path = PathBuf::from(&path);
        if path.exists() {
            let content = std::fs::read_to_string(&path)
                .with_context(|| format!("Cannot read config: {}", path.display()))?;
            let cfg: Self = serde_json::from_str(&content).context("Config parse error")?;
            let dir = path.parent().map(Path::to_path_buf);
            return Ok((cfg, dir));
        }
        Ok((Self::from_env_fallback(), None))
    }

    /// Load `*.json` files from `apps.d/` and merge them into `self.apps`.
    /// The directory is resolved in this order:
    ///   1. `self.apps_dir` if set (taken as-is or relative to root_dir)
    ///   2. `<root_dir>/apps.d/` if the root config was loaded from a file
    ///   3. `./apps.d/` as a last resort
    ///
    /// A duplicate `id` between an inline entry and a file makes the file win
    /// (apps.d is the operator's authoritative source). Inside apps.d/, a
    /// duplicate id between two files is a hard error — we won't silently pick
    /// one.
    fn merge_apps_dir(&mut self, root_dir: Option<&Path>) -> Result<()> {
        let dir = self.resolve_apps_dir(root_dir);
        let Some(dir) = dir else { return Ok(()) };
        if !dir.exists() {
            return Ok(());
        }

        let mut file_apps: Vec<AppConfig> = Vec::new();
        let mut seen_ids: std::collections::HashSet<String> = std::collections::HashSet::new();

        let mut entries: Vec<PathBuf> = std::fs::read_dir(&dir)
            .with_context(|| format!("Cannot list apps dir: {}", dir.display()))?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("json"))
            .collect();
        entries.sort();

        for path in entries {
            let content = std::fs::read_to_string(&path)
                .with_context(|| format!("Cannot read app file: {}", path.display()))?;
            let app: AppConfig = serde_json::from_str(&content)
                .with_context(|| format!("Parse error in {}", path.display()))?;
            if !seen_ids.insert(app.id.clone()) {
                anyhow::bail!("duplicate app id `{}` in {}", app.id, dir.display());
            }
            file_apps.push(app);
        }

        // File-defined apps win; remove inline duplicates by id.
        let dir_ids: std::collections::HashSet<String> =
            file_apps.iter().map(|a| a.id.clone()).collect();
        self.apps.retain(|a| !dir_ids.contains(&a.id));
        self.apps.extend(file_apps);
        Ok(())
    }

    fn resolve_apps_dir(&self, root_dir: Option<&Path>) -> Option<PathBuf> {
        if let Some(ref d) = self.apps_dir {
            let p = PathBuf::from(d);
            if p.is_absolute() {
                return Some(p);
            }
            return Some(root_dir.unwrap_or(Path::new(".")).join(p));
        }
        Some(root_dir.unwrap_or(Path::new(".")).join("apps.d"))
    }

    /// Public re-derivation of the effective `apps.d/` path, using the same
    /// env-var lookup as `load()`. Returns `None` when the config was sourced
    /// from `PUSHER_CONFIG` (inline JSON has no companion directory).
    ///
    /// Used by the optional inotify watcher in `main.rs` so it points at the
    /// same directory the loader does.
    pub fn effective_apps_dir(&self) -> Option<PathBuf> {
        if std::env::var("PUSHER_CONFIG").is_ok() {
            return None;
        }
        let path = std::env::var("CONFIG_PATH").unwrap_or_else(|_| "config.json".to_string());
        let path = PathBuf::from(&path);
        let root_dir = if path.exists() {
            path.parent().map(Path::to_path_buf)
        } else {
            None
        };
        self.resolve_apps_dir(root_dir.as_deref())
    }

    /// Replace `${VAR}` placeholders in fields that commonly hold secrets so
    /// operators can keep config checked-in without leaking real credentials.
    fn resolve_env_indirection(&mut self) -> Result<()> {
        if let Some(ref k) = self.admin.key {
            self.admin.key = Some(expand_env(k, "admin.key")?);
        }
        for app in &mut self.apps {
            app.secret = expand_env(&app.secret, &format!("apps[{}].secret", app.id))?;
            if let Some(ref vk) = app.viewer_key {
                app.viewer_key = Some(expand_env(vk, &format!("apps[{}].viewer_key", app.id))?);
            }
            for wh in &mut app.webhooks {
                if let Some(ref s) = wh.secret {
                    wh.secret = Some(expand_env(s, &format!("apps[{}].webhooks.secret", app.id))?);
                }
            }
        }
        Ok(())
    }

    /// Catch problems that the type system can't: duplicate ids, duplicate
    /// keys (would silently route the wrong tenant), empty required strings.
    fn validate(&self) -> Result<()> {
        crate::client_ip::TrustedProxies::parse(&self.trusted_proxies)?;
        self.validate_limits()?;
        if self.admin.enabled && self.admin.key.as_deref().is_none_or(str::is_empty) {
            anyhow::bail!(
                "admin dashboard is enabled but admin.key is unset — set admin.key \
                 (e.g. \"${{ADMIN_KEY}}\") or set admin.enabled = false"
            );
        }
        let mut ids: std::collections::HashSet<&str> = std::collections::HashSet::new();
        let mut keys: std::collections::HashSet<&str> = std::collections::HashSet::new();
        for app in &self.apps {
            if app.id.is_empty() {
                anyhow::bail!("app has empty id");
            }
            if app.key.is_empty() {
                anyhow::bail!("app `{}` has empty key", app.id);
            }
            if app.secret.is_empty() {
                anyhow::bail!("app `{}` has empty secret", app.id);
            }
            // id and key are URL path segments (`/apps/{id}/…`, `/app/{key}`)
            // and part of every signed string.
            for (field, v) in [("id", &app.id), ("key", &app.key)] {
                if !is_url_safe_id(v) {
                    anyhow::bail!(
                        "app {field} `{v}` may only contain ASCII letters, digits and `._~-` \
                         (max {MAX_ID_LEN} characters)"
                    );
                }
            }
            if app.viewer_key.as_deref() == Some("") {
                anyhow::bail!(
                    "app `{}` has an empty viewer_key; remove it or set a value",
                    app.id
                );
            }
            if let Some(rl) = &app.rate_limit {
                check_rate_limit(rl, &format!("apps[{}].rate_limit", app.id))?;
            }
            if let Some(n) = app.max_client_events_per_second {
                check_client_events(n, &format!("apps[{}].max_client_events_per_second", app.id))?;
            }
            if app.channel_allow.iter().any(|p| p.is_empty()) {
                anyhow::bail!("app `{}` has an empty pattern in channel_allow", app.id);
            }
            for wh in &app.webhooks {
                let url = reqwest::Url::parse(&wh.url).map_err(|e| {
                    anyhow::anyhow!("app `{}` webhook url `{}` is invalid: {e}", app.id, wh.url)
                })?;
                if !matches!(url.scheme(), "http" | "https") {
                    anyhow::bail!("app `{}` webhook url `{}` must be http(s)", app.id, wh.url);
                }
                if wh.event_types.is_empty() {
                    anyhow::bail!("app `{}` webhook `{}` has no event_types", app.id, wh.url);
                }
                if let Some(bad) = wh
                    .event_types
                    .iter()
                    .find(|t| !WEBHOOK_EVENT_TYPES.contains(&t.as_str()))
                {
                    anyhow::bail!(
                        "app `{}` webhook `{}`: unknown event type `{bad}` (known: {})",
                        app.id,
                        wh.url,
                        WEBHOOK_EVENT_TYPES.join(", ")
                    );
                }
            }
            if !ids.insert(app.id.as_str()) {
                anyhow::bail!("duplicate app id `{}`", app.id);
            }
            if !keys.insert(app.key.as_str()) {
                anyhow::bail!(
                    "duplicate app key `{}` (would route the wrong tenant)",
                    app.key
                );
            }
        }
        Ok(())
    }

    /// Numeric settings must be positive (zero would crash: tokio panics on
    /// zero-capacity channels and release builds abort on panic; or hang
    /// webhooks; or close every connection) and below sane maximums (some
    /// are preallocated per channel or multiplied without overflow checks).
    fn validate_limits(&self) -> Result<()> {
        let limits: [(&str, u64, u64); 12] = [
            ("channel_capacity", self.channel_capacity as u64, 65_536),
            (
                "client_message_buffer",
                self.client_message_buffer as u64,
                65_536,
            ),
            ("activity_timeout_secs", self.activity_timeout_secs, 86_400),
            (
                "max_subscriptions_per_connection",
                self.max_subscriptions_per_connection as u64,
                100_000,
            ),
            (
                "max_channel_name_length",
                self.max_channel_name_length as u64,
                1_024,
            ),
            (
                "max_event_channels_at_once",
                self.max_event_channels_at_once as u64,
                10_000,
            ),
            (
                "max_event_name_length",
                self.max_event_name_length as u64,
                1_024,
            ),
            (
                "max_event_payload_kb",
                self.max_event_payload_kb as u64,
                10_240,
            ),
            (
                "webhook_queue_depth",
                self.webhook_queue_depth as u64,
                1_000_000,
            ),
            (
                "webhook_concurrency",
                self.webhook_concurrency as u64,
                1_024,
            ),
            (
                "shutdown_grace_period_secs",
                self.shutdown_grace_period_secs.max(1),
                3_600,
            ),
            (
                "worker_threads",
                self.worker_threads.map_or(1, |n| n as u64),
                1_024,
            ),
        ];
        for (name, value, max) in limits {
            if value == 0 || value > max {
                anyhow::bail!("{name} must be between 1 and {max} (got {value})");
            }
        }
        check_client_events(
            self.max_client_events_per_second,
            "max_client_events_per_second",
        )?;
        check_rate_limit(&self.rate_limit, "rate_limit")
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
                viewer_key: None,
                rate_limit: None,
                max_client_events_per_second: None,
                subscription_count: false,
                max_channels: 0,
                max_presence_members: None,
                channel_allow: vec![],
                webhooks: vec![],
            }],
            apps_dir: None,
            auto_reload: false,
            rate_limit: RateLimitConfig::default(),
            max_client_events_per_second: default_client_events_per_sec(),
            tls: TlsConfig::default(),
            worker_threads: None,
            channel_capacity: default_channel_capacity(),
            client_message_buffer: default_client_buffer(),
            tcp_nodelay: true,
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
            // No config file: the dashboard is on only when ADMIN_KEY is set,
            // so a bare `pusher-server` never exposes it unauthenticated.
            admin: {
                let key = std::env::var("ADMIN_KEY").ok().filter(|k| !k.is_empty());
                AdminConfig {
                    enabled: key.is_some(),
                    key,
                    debug_console: false,
                }
            },
            max_total_connections: 0,
            max_connections_per_ip: 0,
            trusted_proxies: default_trusted_proxies(),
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

    /// Top-level settings that differ in `new`. A reload only applies `apps`
    /// (and `apps.d/`); everything listed here needs a restart.
    pub fn restart_needed_for(&self, new: &Config) -> Vec<String> {
        let (Ok(Value::Object(old)), Ok(Value::Object(new))) =
            (serde_json::to_value(self), serde_json::to_value(new))
        else {
            return Vec::new();
        };
        let mut changed: Vec<String> = old
            .keys()
            .chain(new.keys())
            .filter(|k| k.as_str() != "apps" && old.get(*k) != new.get(*k))
            .cloned()
            .collect();
        changed.sort();
        changed.dedup();
        changed
    }

    /// Serialize the config with every secret-bearing field replaced by a
    /// fixed placeholder. Safe to return from HTTP responses or print at
    /// startup. Operators can use this to confirm what loaded.
    pub fn redacted(&self) -> Value {
        let mut v = serde_json::to_value(self).unwrap_or(Value::Null);
        redact(&mut v, &["admin", "key"]);
        if let Some(apps) = v.get_mut("apps").and_then(Value::as_array_mut) {
            for app in apps {
                redact(app, &["secret"]);
                redact(app, &["viewer_key"]);
                if let Some(hooks) = app.get_mut("webhooks").and_then(Value::as_array_mut) {
                    for wh in hooks {
                        redact(wh, &["secret"]);
                    }
                }
            }
        }
        v
    }

    /// Per-app redacted view from the *boot-time* config snapshot. Prefer
    /// `redact_app` on a freshly-cloned `AppConfig` for the dashboard view
    /// since SIGHUP-added apps don't exist in this snapshot.
    pub fn redacted_app(&self, app_id: &str) -> Option<Value> {
        let app = self.apps.iter().find(|a| a.id == app_id)?;
        Some(redact_app(app))
    }
}

/// Serialize an `AppConfig` to JSON with every secret field replaced by
/// `"***"`. Use this for any dashboard response — boot-time *or* live —
/// so the redaction logic doesn't drift between the two sources.
pub fn redact_app(app: &AppConfig) -> Value {
    let mut v = serde_json::to_value(app).unwrap_or(Value::Null);
    redact(&mut v, &["secret"]);
    redact(&mut v, &["viewer_key"]);
    if let Some(hooks) = v.get_mut("webhooks").and_then(Value::as_array_mut) {
        for wh in hooks {
            redact(wh, &["secret"]);
        }
    }
    v
}

/// Expand a `${VAR}` reference. Plain strings pass through. Missing env vars
/// are a hard error — failing loudly beats booting with a silently empty
/// secret.
fn expand_env(raw: &str, field: &str) -> Result<String> {
    if let Some(var) = raw.strip_prefix("${").and_then(|s| s.strip_suffix('}')) {
        std::env::var(var)
            .with_context(|| format!("{field} references env var {var} but it is unset"))
    } else {
        Ok(raw.to_string())
    }
}

fn redact(v: &mut Value, key_path: &[&str]) {
    let Some((last, parents)) = key_path.split_last() else {
        return;
    };
    let mut cur = v;
    for p in parents {
        match cur.get_mut(*p) {
            Some(child) => cur = child,
            None => return,
        }
    }
    if let Some(obj) = cur.as_object_mut() {
        if let Some(val) = obj.get_mut(*last) {
            if !val.is_null() {
                *val = Value::String("***".to_string());
            }
        }
    }
}

#[cfg(test)]
mod validation_tests {
    use super::*;

    fn config(json: &str) -> Config {
        serde_json::from_str(json).unwrap()
    }

    fn with_app(app: &str) -> String {
        format!(r#"{{ "admin": {{ "enabled": false }}, "apps": [{app}] }}"#)
    }

    const APP: &str = r#"{ "id": "app-1", "key": "key-1", "secret": "s", "name": "n" }"#;

    #[test]
    fn defaults_are_valid() {
        config(&with_app(APP)).validate().unwrap();
    }

    #[test]
    fn tcp_nodelay_is_on_unless_turned_off() {
        assert!(config(&with_app(APP)).tcp_nodelay);
        let off = format!(
            r#"{{ "admin": {{ "enabled": false }}, "tcp_nodelay": false, "apps": [{APP}] }}"#
        );
        assert!(!config(&off).tcp_nodelay);
    }

    #[test]
    fn restart_needed_for_lists_changed_globals_but_not_apps() {
        let old = config(&with_app(APP));
        let mut new = old.clone();
        new.port += 1;
        new.rate_limit.max_messages_per_second += 1;
        new.max_client_events_per_second += 1;
        new.apps[0].max_connections += 1;
        assert_eq!(
            old.restart_needed_for(&new),
            ["max_client_events_per_second", "port", "rate_limit"]
        );
        assert!(old.restart_needed_for(&old.clone()).is_empty());
    }

    #[test]
    fn zero_or_huge_limits_are_rejected() {
        for field in [
            r#""channel_capacity": 0"#,
            r#""client_message_buffer": 0"#,
            r#""activity_timeout_secs": 0"#,
            r#""webhook_queue_depth": 0"#,
            r#""webhook_concurrency": 0"#,
            r#""max_event_payload_kb": 0"#,
            r#""worker_threads": 0"#,
            r#""channel_capacity": 10000000"#,
            r#""rate_limit": { "enabled": true, "max_messages_per_second": 0 }"#,
        ] {
            let json = format!(r#"{{ "admin": {{ "enabled": false }}, {field} }}"#);
            let err = config(&json).validate().unwrap_err().to_string();
            assert!(!err.is_empty(), "{field} should be rejected");
        }
        // Zero grace period is a valid choice (exit immediately).
        config(r#"{ "admin": { "enabled": false }, "shutdown_grace_period_secs": 0 }"#)
            .validate()
            .unwrap();
    }

    #[test]
    fn app_ids_and_keys_must_be_url_safe() {
        for app in [
            r#"{ "id": "a/b", "key": "k", "secret": "s", "name": "n" }"#,
            r#"{ "id": "a b", "key": "k", "secret": "s", "name": "n" }"#,
            r#"{ "id": "a", "key": "k?x", "secret": "s", "name": "n" }"#,
        ] {
            assert!(config(&with_app(app)).validate().is_err(), "{app}");
        }
    }

    #[test]
    fn webhooks_are_validated() {
        let hook = |url: &str, types: &str| {
            format!(
                r#"{{ "id": "a", "key": "k", "secret": "s", "name": "n",
                      "webhooks": [{{ "url": "{url}", "event_types": {types} }}] }}"#
            )
        };
        assert!(
            config(&with_app(&hook("not a url", r#"["channel_occupied"]"#)))
                .validate()
                .is_err()
        );
        assert!(config(&with_app(&hook(
            "ftp://x.example",
            r#"["channel_occupied"]"#
        )))
        .validate()
        .is_err());
        assert!(config(&with_app(&hook(
            "https://x.example/h",
            r#"["channel_ocupied"]"#
        )))
        .validate()
        .is_err());
        assert!(config(&with_app(&hook("https://x.example/h", "[]")))
            .validate()
            .is_err());
        config(&with_app(&hook(
            "https://x.example/h",
            r#"["channel_occupied", "cache_miss"]"#,
        )))
        .validate()
        .unwrap();
    }
}

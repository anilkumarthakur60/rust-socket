# Changelog

## v0.4.0

**Operational hardening** — graceful shutdown, runtime app management, load shedding, and security fixes.

### Operations
- WebSocket-aware graceful shutdown: on SIGTERM/SIGINT every connection now receives a Pusher `error(4200)` "please reconnect" frame, the writer drains its outbound queue, and the socket emits a clean Close frame. The drain window is bounded by `shutdown_grace_period_secs` (default 30 s).
- New connections accepted *during* the drain window are refused with `503 Service Unavailable` and `Retry-After: 1`.
- Runtime app management via the dashboard API: `POST /dashboard/api/apps` to add a tenant, `DELETE /dashboard/api/apps/{id}` to remove one. No restart required. Existing connections for a removed app continue until natural close; new upgrades and REST publishes are rejected immediately.

### Capacity & load shedding
- New `max_total_connections` config caps process-wide concurrent WebSockets (default `0` = unlimited). Reservations are made before per-app counters so a CAS race can't oversubscribe the OS file-descriptor budget.
- WebSocket upgrades past the global cap return `503 Service Unavailable` + `Retry-After: 5` *before* allocating per-connection state.

### Security
- Admin dashboard key comparison is now constant-time (`constant_time_eq`) — closes a timing side-channel on `/dashboard/api/*`.
- `admin.key` supports `${ENV_VAR}` indirection, so the secret can stay out of `config.json` on disk.

### Observability
- New `pusher_webhook_queue_overflows_total{app_id}` counter + warn log when webhook back-pressure causes a job to be dropped (previously silent).
- New `pusher_connections_shed_total{reason}` counter for capacity- and shutdown-driven rejections (`global_cap`, `upgrade_refused`, `shutting_down`).
- `GET /stats` now reads from the live `AppRegistry` instead of the immutable startup config snapshot, so it reflects runtime add/remove/update.

### Performance
- Heartbeat ping frame is now a single shared `Arc<str>` (`once_cell::Lazy`) instead of being reallocated per heartbeat per connection — saves ~1 M small allocations per minute at full scale.
- Connection cleanup now drains the writer task with a bounded timeout (was `abort()`), so the shutdown frame and any queued messages actually reach the client.

---

## v0.3.0

**Production hardening release** — security fixes, correctness improvements, and observability additions.

### Security
- `auth_timestamp` is now validated within a ±600 second window to prevent replay attacks
- `body_md5` is independently verified against the raw request body (body substitution prevention)
- Inbound WebSocket frames are now size-limited to `max_event_payload_kb`

### Correctness
- `max_presence_members` config is now enforced on subscribe (previously ignored)
- Connection limit rejection now sends `pusher:error(4004)` before closing the socket
- `channel_occupied` webhook now fires only on the 0→1 subscriber transition (not on every subscribe)
- `channel_vacated` webhook now fires when the last subscriber leaves a channel
- `ChannelManager::unsubscribe` returns `bool` (vacated) for caller-driven lifecycle logic

### Observability
- New `pusher_connections_rejected_total` Prometheus counter
- `log_format: "json"` config option for structured log output (Loki, Datadog, CloudWatch)
- `X-Request-ID` header is now generated on every request and propagated to responses

### Performance
- Webhook delivery is now concurrent — a semaphore-capped pool (default 16) instead of a single serial task
- Configurable via `webhook_concurrency`

---

## v0.2.0

**Codebase restructure** — 18 flat files reorganised into 6 semantic domain modules.

### Breaking changes (internal)
- `app_manager.rs` → `app/registry.rs`, `AppManager` → `AppRegistry`
- `channel_manager.rs` → `channel/manager.rs`
- `connection_registry.rs` → `connection/tracker.rs`, `ConnectionRegistry` → `ConnectionTracker`
- `redis_adapter.rs` → `pubsub/redis.rs`
- `webhook.rs` → `pubsub/webhook.rs`
- All handlers moved from `handlers/` to `router/`

### Added
- `ConnectionActor` struct replaces 8-argument free functions
- `spawn_bridge` isolated to `connection/bridge.rs`
- `server::build()` assembles all state (was inline in `main.rs`)
- `ChannelType::label()` as single source of truth for Prometheus label strings

### Fixed
- `ChannelsQuery` now uses `#[serde(flatten)]` instead of duplicating 5 auth fields
- Double `channel_info()` call eliminated in `get_channels` handler
- Redundant full-path import in `pubsub/redis.rs`

---

## v0.1.0

**Initial release** — 1M-scale foundation.

### Added
- Full Pusher WebSocket protocol (subscribe, unsubscribe, ping/pong, client events)
- Public, private, and presence channels
- HMAC-SHA256 channel auth (`/apps/{id}/auth`)
- REST broadcast API (`/apps/{id}/events`, `/apps/{id}/batch_events`)
- Channel introspection (`/apps/{id}/channels[/{name}[/users]]`)
- Redis pub/sub adapter for horizontal scaling
- Prometheus metrics (`/metrics`)
- Per-connection GCRA rate limiting via `governor`
- `mimalloc` global allocator
- Manual Tokio runtime builder with configurable worker threads
- Bounded webhook mpsc channel with `try_send` (slow clients dropped)
- Exponential backoff + jitter on Redis reconnect
- SSE fallback endpoint (`/sse/{key}/{channel}`)
- Graceful shutdown on `SIGTERM` / `SIGINT`
- `DashMap` with 1 024 shards for low contention at scale
- `Arc<str>` zero-copy broadcast payloads

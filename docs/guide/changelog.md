# Changelog

## Unreleased (next)

### Breaking
- **Project, Rust package, and executable renamed** from `pusher-server` to `rust-socket`. Update build, deployment, Docker image, and systemd service references accordingly. The Pusher wire protocol and client compatibility are unchanged.
- **Channel names** must follow Pusher's rule: ASCII letters, digits and `_ - = @ , . ;` (plus the `#server-to-user-` prefix). Enforced on subscribe, REST publish and SSE; REST also applies `max_channel_name_length`. The docs always stated this rule; it is now enforced.
- **Event names** starting with `pusher:` or `pusher_internal:` (or empty) are rejected on publish, so a publish can't spoof subscriptions or presence members.
- **Slow clients are disconnected** with close code `4100` (SDKs reconnect with backoff) when they fall more than `channel_capacity` messages behind on a channel, instead of silently missing messages. `client_message_buffer` now only sizes the queue for the server's own replies.
- **WebSocket frames** more than 16 KB over `max_event_payload_kb` are refused by the WebSocket layer (it used to accept up to 64 MB before the size check).
- **Refused connections close with a code**, so SDKs know whether to retry: over the app's `max_connections` → `4004` (don't retry); over `max_connections_per_ip` (was `4004`) or `max_total_connections` → `4100` (retry with backoff). Before, the socket closed without a code and SDKs reconnected at once, turning a full server into a reconnect storm.
- **Unknown and disabled app keys** get `pusher:error` and close code `4001` / `4003` instead of an HTTP 404, which SDKs treated as a network error and retried forever.
- **`enabled: false` turns an app off**: a reload that disables it closes its open sockets with `4003` (SDKs stop) and its REST calls get `403`. Before, it only refused new connections.
- **Removing an app** closes its sockets with `4001`, so SDKs stop. It used to send `4200`, and every client reconnected at once only to be refused.
- **Client events are limited** to `max_client_events_per_second` per connection (default 10, Pusher's limit). Extra events are dropped and the sender gets `pusher:error` 4301. Before, only the general 200 msg/s limit applied, so one socket could make the server deliver millions of messages a second.
- **Presence subscriptions need a member**: `channel_data` with a non-empty `user_id`. A signed subscribe without one used to join as an invisible member that received presence events.
- **Config is validated** at startup and on reload: numeric limits must be in range (`channel_capacity = 0` used to crash the server), app ids and keys are limited to `A-Z a-z 0-9 . _ ~ -`, and webhook URLs and event types are checked. See [Validation](/guide/configuration#validation).
- **The admin key is accepted in the `X-Admin-Key` header only**; `?key=` on the dashboard stream is gone, since proxies log URLs.
- **HTTP/1.1 only.** HTTP/2 with prior knowledge (h2c), which neither the SDKs nor the deploy kit's proxies use, is no longer accepted.

### Added
- **Cache channels** (`cache-`, `private-cache-`, `private-encrypted-cache-`, `presence-cache-`): the last event is kept for 30 minutes and sent to new subscribers (WebSocket and SSE), or `pusher:cache_miss` plus a `cache_miss` webhook.
- **User authentication**: `pusher:signin`, per-user `#server-to-user-{id}` channels (send to a user on every device), and `POST /apps/{id}/users/{user_id}/terminate_connections` (closes with `4009`). Signed-in users appear in the dashboard's connection lists.
- **`info` on publish**: `/events` and `/batch_events` return `subscription_count` / `user_count` when asked, as in Pusher.
- Client events on presence channels carry the sender's `user_id` (pusher-js `metadata.user_id`).
- `examples/bench.rs`: load tester reporting delivery rate, loss and end-to-end latency; works against `wss://` deployments.
- `pusher_slow_client_disconnects_total` metric; slow-client disconnects are logged as `message_dropped` errors (Errors tab, app health), naming the channel and the messages missed.
- `scripts/deploy_smoke.py`: dependency-free end-to-end check of a live deployment.
- CI `deploy` job: validates the compose file, Caddyfile, nginx site and systemd unit, then builds and starts the Compose + Caddy stack and runs the smoke test through HTTPS.
- `max_client_events_per_second`, global and per app.
- **Watchlists** (Pusher user authentication): a `watchlist` of up to 100 user ids in `user_data` makes the connection receive `pusher_internal:watchlist_events` when those users come online or go offline (`pusher.user.watchlist` in pusher-js). Neither Soketi nor Reverb sends these.
- **Subscription counts** (per app, `subscription_count: true`, off by default as on Pusher): subscribers of a public or private channel receive `pusher_internal:subscription_count` when their number changes, at most once a second per channel (`channel.subscriptionCount` in pusher-js), and a `subscription_count` webhook fires.
- `tcp_nodelay` (default `true`). `false` trades latency for throughput at very high message rates.
- Dashboard: an expanded app links to the app's own page, which reuses the admin key.
- `GET /dashboard/api/apps/{id}/channels?limit=` returns the busiest channels first, with `total`.
- `examples/bench --help`, and `--timeline` for latency by the second, to tell a stall from a steady slowdown.
- [Compared with Soketi and Reverb](/guide/comparison): features checked against their source, and memory, latency and CPU measured on one machine under the same load.
- `/dashboard/api/apps` lists each webhook's URL and event types and whether it has its own secret (never the secret itself).
- CI `audit` job: `cargo audit` against the RustSec advisory database.

### Performance
- Each event is serialized once into a reference-counted frame and written to every subscriber without copying.
- One writer task per socket reads its channel subscriptions directly (the relay task per subscription is gone) and batches ready frames into one flush.
- Memory per connection went from ~100 KB to ~6 KB (10 000 subscribed sockets: 1 092 MB → ~70 MB). WebSocket buffers went from 128 KB to a 512-byte read buffer; each socket's writer is fed by one queue instead of three channels that allocated up front; and the connection task went from 2.7 KB to 1.2 KB by allocating message handling only while a message is handled.
- `TCP_NODELAY` on every accepted socket. With Nagle's algorithm on, a small frame could wait for the previous one's ACK: 10 000 subscribers at 10 events/s went from p99 80–280 ms to about 45–60 ms. The trade-off: every message is its own packet, so on the laptop benchmark (bench and server on one machine) the most the server delivers without loss went from ~495 000 to ~200 000 messages/s. `tcp_nodelay: false` chooses throughput instead.
- Rate limiters use the standard monotonic clock instead of `quanta`, which calibrated the CPU cycle counter the first time a limiter was built: the first connection to a fresh server took ~220 ms instead of a few. `quanta` and two other dependencies are gone.
- Signed-in users are indexed, so terminating a user's connections no longer scans every connection; a presence channel's member cap is checked without copying its member list.
- Per-app channel counts are kept as counters. `/stats` (public), the dashboard and the `max_channels` check used to scan every channel name.
- Dashboard channel lists return the busiest channels (100 by default) instead of all of them, and the per-app page asks for the 12 it shows instead of every channel every 2 s. Ranking channels no longer copies and sorts the whole list, and REST `GET /apps/{id}/channels` counts subscribers and presence users without building member lists.
- Graceful shutdown exits as soon as every connection has closed, instead of always waiting the full `shutdown_grace_period_secs` (30 s by default), so restarts are that much shorter.
- Measured on a laptop (server and bench together): 10 000 subscribers on one channel at 100 000 deliveries/s, 0% loss, p50 ~20 ms, p99 ~50 ms; 200 000 deliveries/s at p99 ~40 ms is this laptop's limit. A 20-minute soak (2 000 subscribers at 40 000 deliveries/s, plus 500 sockets joining and leaving every 15 s) delivered all 48 million messages with flat memory. See [load testing](/guide/operations#load-testing).

### Changed
- **Wire format:** `pusher:connection_established`, `pusher_internal:subscription_succeeded`, `member_added`, `member_removed` and `pusher:pong` now carry `data` as a JSON-encoded string, as the Pusher protocol specifies. Native mobile SDKs (Swift, Android, Flutter) expect this; pusher-js accepts both. Error events still carry an object.
- Client events count toward `pusher_messages_published_total` (and the dashboard's throughput chart).
- The server no longer answers a client's `pusher:pong` with another pong, or a WebSocket ping with an extra `pusher:pong`.
- **Reloads reach open connections**: a rotated secret, `channel_allow`, `enable_client_messages`, `max_channels`, presence cap, rate limits and webhooks now apply to sockets that are already connected, not just new ones. Settings outside `apps` still need a restart, and the reload warning now names every one that changed (it used to check only a few).
- **Webhooks:** each destination URL has its own queue and at most a quarter of the delivery slots, so a slow or dead endpoint no longer holds up other apps' webhooks. A webhook is retried for about 20 s (4 attempts) instead of 0.6 s, so a receiver restart doesn't lose them; a 4xx other than 408/429 is final, and waiting to retry holds no delivery slot. `time_ms` is when the event happened, not when the webhook was sent. SSE subscribers fire `channel_occupied` / `channel_vacated` like WebSocket subscribers.
- **SSE streams end** on shutdown, when the app is removed or disabled, and when the client falls `channel_capacity` messages behind (counted as a slow-client disconnect, like a WebSocket's 4100). They used to skip the missed messages silently. `EventSource` reconnects by itself.
- Rate-limit notices (`4200`, `4301`) are sent at most once a second per connection, not once per dropped message.
- Unknown client events and webhook queue overflows are logged at debug, so a client can't flood the logs.
- **Dashboard:** Alpine.js and Chart.js are compiled into the binary instead of loaded from CDNs (Tailwind's CDN is gone), and pages are served with a Content-Security-Policy. The dashboard works offline, and a compromised CDN can't read the admin key.
- `prometheus` 0.14 (`protobuf` 3.7.2; 2.28 had RUSTSEC-2024-0437).

### Fixed
- A subscriber joining a channel just as its last subscriber left could stay attached to the removed channel and silently receive nothing (about 7% of such joins under churn in the new stress test).
- With an SSE or dashboard stream open, or a client that never finished sending a request, `SIGTERM` never finished: graceful shutdown waited for the response until the service manager killed the process.
- A client could hold a connection open forever by connecting and sending nothing, or half a request (slowloris), outside every connection cap. Request headers must now arrive within 30 seconds, and idle keep-alive connections are closed after 30 seconds.
- `channel_occupied` could be lost when two clients subscribed to a new channel at the same moment.
- A `channel_allow` glob whose prefix and suffix overlap (`private-a*a`) matched names that are too short (`private-a`).
- Reload: two apps swapping keys lost one of the keys, and a `SIGHUP` reload racing the file watcher wasn't serialized.
- `/dashboard/api/apps` returned webhook secrets, and `/dashboard/api/config` showed the apps loaded at boot instead of after reloads.
- Dashboard: initialized twice (two metric streams, doubled timers), kept streaming and polling after sign-out (retrying a wrong key every 4 s), and the per-app throughput chart didn't render.
- Heartbeat pings no longer go out in a burst after a stall.
- An extreme `auth_timestamp` can't overflow the REST timestamp check.
- A busy app pushed a quiet app's recent events and errors out of the dashboard within seconds: its own page went blank, and its health status could miss its errors. Each app now keeps its own last 200 of each.
- `examples/bench` panicked on `--help`, an unknown flag or a non-numeric value.
- Docs: the dashboard page described a Settings tab and app create/delete controls that no longer exist; rate limiting is per app too; webhook overflows are counted in `pusher_webhook_queue_overflows_total`.
- The `message_dropped` error kind was never recorded, so the dashboard's dropped counts and app "degraded" status could not fire.
- Per-IP connection counters are removed when they reach zero, so memory no longer grows with every distinct client IP.
- `GET /version` reports `git_sha` and `build_time` (via `build.rs`; Docker builds take `--build-arg GIT_SHA=…`).
- Docs: README config defaults (`channel_capacity` 128, `client_message_buffer` 32), the rate-limit metric name (`pusher_rate_limit_hits_total`), memory-per-connection figures, the `/apps/{id}/auth` description, and remaining multi-node wording.

## Previous release (single-instance focus)

**Single-instance focus and security hardening.** rust-socket now targets one instance on a VPS; the multi-node Redis adapter is gone.

### Breaking
- **Redis adapter removed.** The `redis` config block (and `REDIS_ENABLED` / `REDIS_URL`) is ignored. Run a single instance.
- **`POST /apps/{id}/auth` must be signed** like any other REST call. Unsigned requests get `403`.
- **REST signature checks are stricter:** `auth_timestamp` is required, `auth_key` must match the app key, and `body_md5` is required for non-empty bodies.
- **Admin dashboard requires a key.** The server refuses to start with `admin.enabled = true` and no `admin.key`. Without a config file, the dashboard is on only when `ADMIN_KEY` is set.
- **Debug Console publish/sign are opt-in** via `admin.debug_console` (default `false`), admin key only.
- **Dashboard Settings page removed**, along with the "New app" / "Delete app" controls. They called the app-mutation API that no longer exists; manage apps in `apps.d/`.

### Fixed
- REST signatures now cover every query parameter, so `GET /apps/{id}/channels?filter_by_prefix=…&info=…` from the official Pusher libraries verifies.
- `batch_events` is no longer capped at the single-event body size; it accepts up to 10 events, each with its own `max_event_payload_kb` limit, and validates the whole batch before publishing any of it.
- Event `data` larger than `max_event_payload_kb` is rejected with `413`.
- SSE streams now count toward the global, per-app and per-IP connection caps, and respect the app's `channel_allow`.
- **Security:** `client-*` events are only relayed on channels the sender has subscribed to. Before, any connected client could inject events into any private/presence channel.
- `pusher:unsubscribe` sent the pusher-js way (`data.channel`) now works. Before, it was ignored until the socket disconnected.
- Presence: integer `user_id`s (Laravel's default) are accepted instead of collapsing to `""`. `member_added` / `member_removed` fire once per user, not per tab, and member counts/lists are per user.
- `member_added`, `member_removed` and `client_event` webhooks now actually fire. REST publishes no longer (wrongly) fire `client_event`.
- Channel auth signatures on subscribe are compared in constant time.
- The Debug Console's sign/publish work again (they called endpoints that had been removed).

### Added
- `deploy/`: a single-VPS kit (Docker Compose + Caddy with automatic HTTPS, or systemd + nginx), hardened config, and a [Connect your app](/guide/connect-your-app) guide.
- `trusted_proxies` — resolve the real client IP from `X-Forwarded-For` / `X-Real-IP` when behind nginx / Caddy, so `max_connections_per_ip` and the dashboard see real IPs.

## v0.5.0

**Pulse-style operational telemetry.** A full Horizon/Pulse-equivalent observability layer is now built into the dashboard. Everything is in-memory, bounded, and zero new external dependencies (besides `sysinfo` for cross-platform CPU/RSS readings).

### New dashboard tabs
- **Throughput** — stacked area chart of messages-per-second per app, with `1m / 1h / 24h` window selector. Backed by 1 Hz server-side bucketing (60 × 1s, 60 × 1m, 24 × 1h). Refreshes on page load — no more zero-filled charts after restart.
- **Events** — live tail of the last 1000 published events with source label (`rest` / `client` / `redis`), app filter, channel filter, pause button, payload size column.
- **Errors** — last 500 errors classified by kind (`auth_failure`, `rate_limit`, `payload_too_large`, `app_limit_reached`, `global_limit_reached`, `webhook_failed`, `webhook_overflow`, `subscribe_failed`, `invalid_json`, `message_dropped`). Includes a kind breakdown summary and per-kind/per-app filters.
- **Active Connections** — paginated list of every live socket: `socket_id`, app, client IP, age, current subscription count.

### Overview enhancements
- **Process card**: live CPU%, RSS in MB, open file-descriptor count (Linux/macOS) via `sysinfo`. PID, version, uptime.
- **Top Channels** widget: ranked by subscribers or by cumulative message activity.

### New admin API endpoints
| Endpoint | Purpose |
|---|---|
| `GET /dashboard/api/recent-events?limit&app_id&channel` | Last N events |
| `GET /dashboard/api/recent-errors?limit&app_id&kind` | Last N errors + kind breakdown |
| `GET /dashboard/api/top-channels?by=subs\|activity&app_id&limit` | Top-N channels |
| `GET /dashboard/api/connections?limit&offset&app_id` | Paginated live connection list |
| `GET /dashboard/api/throughput?window=1m\|1h\|24h` | Rolling per-app throughput buckets |
| `GET /dashboard/api/process` | Extended with CPU%, RSS, FD count |

### Architecture
- New `src/observability/` module: `Recorder` (events + errors ring buffers), `ConnectionRegistry` (per-socket metadata DashMap), `ProcessSampler` (sysinfo wrapper), `ThroughputHistory` (3-tier rolling buckets sampled at 1 Hz).
- Instrumentation hooks at every error path in the connection actor, REST publish, Redis listener, webhook delivery.
- `ws_handler` now uses `ConnectInfo<SocketAddr>` for client IP capture (`main.rs` switches to `into_make_service_with_connect_info`).
- `Channel` struct gains a `messages_published: AtomicU64` field for activity ranking.

### Memory cost
At full scale (1M connections): events ring ~250 KB, errors ring ~75 KB, connection registry ~150 MB (the bulk — bounded by connection count, not retention), throughput history ~250 KB. Connection registry is unbounded by design — operators expect the dashboard to show *who* is connected.

---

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

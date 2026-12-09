# Changelog

## v0.1.0

rust-socket is a single-instance, Pusher-compatible WebSocket server for one VPS. Its only users so far are the author's own apps, so everything below ships as one first release: `0.1.0`. Work happened in three stretches, May 2026 (core, dashboard, CI, Docker), October 2026 (Pusher-spec compliance, hardening, performance, deploy kit) and December 2026 (rename to `rust-socket`, docs deployment, counter-underflow fix).

### Foundation
- Full Pusher WebSocket protocol: subscribe, unsubscribe, ping/pong and client events on public, private and presence channels, with HMAC-SHA256 channel auth.
- REST API: `/apps/{id}/events`, `/batch_events`, channel and presence introspection, `/auth`, with Pusher signature checks (timestamp window, `body_md5`).
- SSE fallback (`/sse/{key}/{channel}`), Prometheus metrics (`/metrics`), `/health`, `/stats` and `/version` (git sha and build time).
- Domain-module layout (`app`, `channel`, `connection`, `protocol`, `pubsub`, `router`, `observability`), a manual Tokio runtime and `mimalloc`.
- Per-connection rate limiting, global, per-app and per-IP connection caps, with load shedding (`503` plus `Retry-After`).
- Graceful shutdown: connections get a reconnect frame and a clean close, within `shutdown_grace_period_secs`.
- Concurrent, per-destination webhook delivery with `channel_occupied` and `channel_vacated` fired on the 0 to 1 and 1 to 0 transitions; `log_format: "json"` and `X-Request-ID`.
- Built-in dashboard at `/dashboard` (admin key required): throughput chart, live events, errors, active connections, top channels, process CPU, memory and file descriptors, and a per-app page. Everything is in memory and bounded.
- VitePress documentation site, CI (check, test, build, `cargo audit`, deploy-kit test), Docker image and a single-VPS deploy kit (Compose and Caddy, or systemd and nginx).

### Pusher-compatibility and limits (enforced behaviour)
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

### Features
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

### Protocol, reload, webhook and SSE behaviour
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

### Fixes
- Channel and connection counters decrement with a saturating `fetch_update`, so a duplicate unsubscribe can no longer wrap them below zero.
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

### Single-instance and security defaults
- **Redis adapter removed.** The `redis` config block (and `REDIS_ENABLED` / `REDIS_URL`) is ignored. Run a single instance.
- **`POST /apps/{id}/auth` must be signed** like any other REST call. Unsigned requests get `403`.
- **REST signature checks are stricter:** `auth_timestamp` is required, `auth_key` must match the app key, and `body_md5` is required for non-empty bodies.
- **Admin dashboard requires a key.** The server refuses to start with `admin.enabled = true` and no `admin.key`. Without a config file, the dashboard is on only when `ADMIN_KEY` is set.
- **Debug Console publish/sign are opt-in** via `admin.debug_console` (default `false`), admin key only.
- **Dashboard Settings page removed**, along with the "New app" / "Delete app" controls. They called the app-mutation API that no longer exists; manage apps in `apps.d/`.

### Correctness and security fixes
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

### Deployment
- `deploy/`: a single-VPS kit (Docker Compose + Caddy with automatic HTTPS, or systemd + nginx), hardened config, and a [Connect your app](/guide/connect-your-app) guide.
- `trusted_proxies` — resolve the real client IP from `X-Forwarded-For` / `X-Real-IP` when behind nginx / Caddy, so `max_connections_per_ip` and the dashboard see real IPs.

# rust-socket

**A production-ready WebSocket server that speaks the Pusher protocol — written in Rust.**

Drop-in alternative to Laravel Reverb, Soketi, or Pusher Cloud. One single binary, embedded admin dashboard, in-process telemetry, ~25 MB Docker image.

**Multi-tenant by design.** Each application lives in its own `apps.d/*.json` file with its own credentials, limits, webhooks, and an optional per-app `viewer_key` that lets the owning team see only their app's dashboard. There is **no runtime mutation API** — apps are added, changed, or removed only by editing files (GitOps), never via the dashboard or any HTTP call.

[![CI](https://github.com/anilkumarthakur60/rust-socket/actions/workflows/ci.yml/badge.svg)](https://github.com/anilkumarthakur60/rust-socket/actions/workflows/ci.yml)
[![License: Apache-2.0 OR MIT](https://img.shields.io/badge/license-Apache--2.0%20OR%20MIT-blue.svg)](#license)

📘 **[Documentation](https://anilkumarthakur60.github.io/rust-socket/)** · Local preview: `pnpm --dir docs install --frozen-lockfile && pnpm --dir docs run docs:dev` (`http://localhost:5173`).

---

## Table of contents

- [What is this](#what-is-this)
- [What it can do](#what-it-can-do)
- [How it compares](#how-it-compares)
- [Security model](#security-model)
- [Quick start](#quick-start)
- [Installation](#installation)
- [Configuration](#configuration)
- [Per-application configuration](#per-application-configuration)
- [CLI subcommands](#cli-subcommands)
- [Connecting clients](#connecting-clients)
- [Publishing events](#publishing-events)
- [Channel types](#channel-types)
- [Admin dashboard](#admin-dashboard)
- [REST API reference](#rest-api-reference)
- [Admin API reference](#admin-api-reference)
- [Observability](#observability)
- [Scaling](#scaling)
- [Webhooks](#webhooks)
- [Graceful shutdown](#graceful-shutdown)
- [Architecture](#architecture)
- [Sizing guidance](#sizing-guidance)
- [Deploying on a Linux server](#deploying-on-a-linux-server)
- [Production deployment](#production-deployment)
- [Testing](#testing) · [Benchmarks](#benchmarks)
- [Troubleshooting](#troubleshooting)
- [Roadmap](#roadmap)
- [License](#license)

---

## What is this

`rust-socket` is a real-time messaging server. Clients connect over WebSocket, subscribe to channels, and receive broadcasts published from your backend over an HTTP REST API. The wire protocol is **Pusher** — meaning every existing Pusher-compatible client SDK (`pusher-js`, Laravel Echo, `pusher` for Node/Python/Ruby/Go/PHP, the iOS / Android SDKs, …) speaks to it without modification.

It exists because the popular self-hosted options (Soketi on Node.js, Reverb on PHP) work, but each needs its runtime and neither has a built-in dashboard. This server is one Rust binary doing the same job: 13 MB at start and about 6 KB per connection (10 000 subscribed sockets in ~70 MB; Soketi used 153 MB on the same machine), with a built-in dashboard that means you don't need Grafana to see what's happening. It runs as a single instance: no Redis, no database.

It is appropriate for:

- Self-hosting Pusher-compatible real-time messaging behind your existing app
- Replacing Soketi / Reverb without changing client or server SDK code
- Workloads where memory footprint, single-binary deploy, or built-in observability matter
- Teams that want to operate a real-time tier without standing up a Prometheus + Grafana stack first

It is **not** a managed service replacement for everything Pusher Cloud offers — there's no global edge, no built-in storage tier, and no per-tenant billing. It's a server you run.

## What it can do

**Pusher protocol — feature complete for the common case**

- WebSocket handshake at `/app/{key}` returning a `pusher:connection_established` frame with a server-generated `socket_id`.
- Subscribe / unsubscribe to public, private, presence, and encrypted channels.
- HMAC-SHA256 channel authentication for `private-` and `presence-` channels.
- Presence channels with member tracking (one member per user, however many tabs), member-added / member-removed events, and a configurable cap.
- **Cache channels** (`cache-`, `private-cache-`, `presence-cache-`, …): new subscribers get the last event immediately, or `pusher:cache_miss`.
- **User authentication** (`pusher:signin`): send an event to every connection of a user, and terminate a user's connections from your backend. **Watchlists**: a user's connection is told when the users on its `watchlist` come online or go offline (`pusher.user.watchlist`).
- **Subscription counts** (per app, opt-in as on Pusher): subscribers of a channel get its live subscriber count (`channel.subscriptionCount` in pusher-js), plus a `subscription_count` webhook.
- Client events (`client-*`) relayed to the other subscribers of private/presence channels the sender has joined, gated by per-app `enable_client_messages`.
- Heartbeat: `pusher:ping` / `pusher:pong`; connections silent for twice `activity_timeout_secs` are closed.
- Pusher close codes: slow clients get `4100` (reconnect with backoff), terminated users `4009` (stay disconnected).
- Server-Sent Events (`/sse/{key}/{channel}`) as a one-way alternative to WebSocket for restrictive client networks.

**REST API — Pusher-compatible**

- Single publish at `POST /apps/{id}/events`, including send-to-user (`#server-to-user-{id}`) and `info` counts in the response.
- Batch publish at `POST /apps/{id}/batch_events` (up to 10 events, validated as a whole).
- Channel introspection at `GET /apps/{id}/channels` and `GET /apps/{id}/channels/{name}[/users]`.
- `POST /apps/{id}/users/{user_id}/terminate_connections` to disconnect a signed-in user everywhere.
- Optional signed channel-auth endpoint at `POST /apps/{id}/auth`, for backends that don't sign locally.
- All requests are HMAC-SHA256 signed exactly the way Pusher's official server SDKs sign them.

**Admin dashboard** at `/dashboard`

- Single-page app embedded in the binary (Alpine.js + Chart.js). No separate frontend to deploy.
- **Overview** — live connections / channels / publish rate / delivery rate sparklines, error and rate-limit counters, webhook stats, capacity-event counters, top channels, process card with CPU / RSS / FD gauges.
- **Throughput** — per-app stacked area chart at 1-minute, 1-hour, or 24-hour resolutions.
- **Events** — live tail of the last 1 000 published events, filterable by app / channel. Each app also keeps its own last 200, so a busy app can't push a quiet one's out.
- **Errors** — classified log of the last 500 errors (auth failures, rate limits, payload-too-large, app-cap, etc.) with a kind histogram.
- **Connections** — paginated list of every live socket with IP, signed-in user, age, app, subscribed channel count.
- **Apps** — fleet view of every configured application with live counts; click an app to see its busiest channels and a link to its own page. `/dashboard/apps/{id}` is a per-app page that scopes every panel (events, errors, channels, throughput, connections) to that one tenant. Read-only — apps are managed via `apps.d/`, not the dashboard.
- **Per-app viewer keys** — each app may declare a `viewer_key` in its config. Holders of that key can view *only* their app's dashboard (`/dashboard/apps/{id}/*`), never the fleet, other apps, or global config. Lets the team owning an app see their tenant without granting platform-admin access.

**In-process telemetry**

- Ring buffers retain the last 1 000 events / 500 errors overall, plus the last 200 of each per app, with per-record metadata (timestamp, source, app, channel, kind).
- Rolling throughput windows: 1-second buckets for 60 s, 1-minute buckets for 60 m, 1-hour buckets for 24 h. ~250 KB of memory for 100 apps.
- Per-socket registry: `id`, app, IP, age, subscription count for every live connection.
- Process snapshot: CPU percent, RSS, file-descriptor count, refreshed once per second.
- Capacity events: counters for `connections_shed` and `webhook_queue_overflows` so you know when limits are biting.

**Prometheus** at `/metrics`

- All of the above plus cumulative counters: messages published, messages dropped, auth failures, rate-limit drops, webhook successes / failures.
- Per-app gauges for active connections and channels.

**Operational features**

- **Declarative apps (`apps.d/`)** — one JSON file per application. The directory is the source of truth; no HTTP endpoint can create, update, or delete an app.
- **`SIGHUP` hot reload** — re-reads `config.json` + `apps.d/` and applies the diff. Added apps come live; removed or disabled apps have their open sockets closed and new connections refused, with Pusher 4001 / 4003 so SDKs stop retrying; changed apps update in place, including on sockets that are already open (a rotated secret, `channel_allow`, limits). Global settings (everything outside `apps`) still need a restart; the reloader's warning names the ones that changed.
- **Optional `auto_reload`** (off by default) — watches `apps.d/` with the OS file-notification API (inotify on Linux, kqueue on macOS) and triggers the same reload path automatically with a 500 ms debounce, so editor saves coalesce. SIGHUP still works either way.
- **Per-IP connection cap** — process-wide `max_connections_per_ip` shed-counter. New connections past the cap get Pusher 4100 ("Too many connections from this IP") and close code 4100, so SDKs back off before retrying, plus a `connections_shed{reason="per_ip_cap"}` increment. Defends against a misconfigured client loop or single-host abuse without touching per-app caps.
- **`/version` HTTP endpoint** — public read-only `{ "version", "name", "git_sha", "build_time" }`. Same posture as `/health` — useful for confirming which build is deployed.
- **Audit log (`target = "audit"`)** — every connect / subscribe / unsubscribe / publish / disconnect emits a structured `tracing::info!` event on a dedicated target. Tail-grep friendly. Filter with `RUST_LOG="warn,audit=info"` to get the audit stream alone, or feed into Loki/Datadog/CloudWatch via the JSON `log_format`.
- **`rust-socket check`** — pre-deploy validator. Loads the same config the server would load, expands `${VAR}` references, runs duplicate-id / duplicate-key / empty-secret checks, prints the redacted effective config, exits non-zero on any error. Wire into CI so a broken config can't reach prod.
- **Per-app rate limits, channel caps, allowlists** — every app file can override the global rate-limit, cap distinct channels, and pin which channel names this app is allowed to publish or subscribe to (glob patterns). One noisy tenant can't starve quieter ones, and a stolen app secret can't be used to subscribe outside its agreed channel namespace.
- **Graceful shutdown** — `SIGTERM` triggers a coordinated drain. Clients receive `error(4200)` "please reconnect", so SDKs reconnect automatically once the server is back up.
- **Load shedding** — process-wide `max_total_connections` cap with structured rejection logs and `503 Retry-After`.
- **Per-connection rate limiting** — token bucket on inbound frames, configurable per second.
- **Zero-copy fan-out** — each event is serialized once and written to every subscriber without copying; each socket's writer reads its channels directly and batches ready frames into one write.
- **Slow clients can't hurt others** — publishing never waits for a slow socket; a client that falls more than `channel_capacity` messages behind is disconnected with `4100` (and logged), instead of silently missing messages.
- **Webhook fan-out** — bounded per-destination queues + retries for about 20 s (4 attempts) + overflow counter for `channel_occupied` / `channel_vacated` / `member_added` / `member_removed` / `client_event` / `cache_miss`.
- **Single binary** — `cargo build --release` produces one ~5 MB executable. Distroless runtime image at ~25 MB total, runs as UID 65532, no shell, no package manager.
- **CI** — fmt, `clippy -D warnings`, an end-to-end integration test (real WebSocket round-trip with signed REST publish), and Linux + macOS release builds on every push.
- **Load tester** ships in the repo (`examples/bench.rs`, plus a k6 script) — N subscribers, signed REST publishers, delivery / loss / latency report. See [Benchmarks](#benchmarks).
- **Deploy kit** (`deploy/`) — Docker Compose + Caddy with automatic HTTPS, or systemd + nginx, and a dependency-free smoke test for the live deployment.

## How it compares

Soketi and Laravel Reverb are the other self-hosted servers that speak the Pusher protocol. All three were run side by side on one laptop under the same load (medians of three runs; method, ranges and caveats in [docs/guide/comparison.md](docs/guide/comparison.md)):

| | **rust-socket** | Soketi 1.6 (Node.js) | Reverb 1.12 (PHP) |
|---|:---:|:---:|:---:|
| Memory with 1 connection | **13 MB** | 114 MB | 61 MB |
| Memory with 10 000 subscribed connections | **~70 MB** | 153 MB | — ¹ |
| Latency p50 / p99, 900 subscribers on 10 channels, 200 events/s | **0.76 / 2.5 ms** | 1.68 / 4.8 ms | 2.14 / 5.3 ms |
| Latency p50 / p99, 10 000 subscribers on 1 channel, 10 events/s | **19.3** / 53 ms | 23.9 / **48** ms | — ¹ |
| Latency p50 / p99, 10 000 subscribers on 1 channel, 20 events/s | **18.9 / 41 ms** | 24.1 / 55 ms | — ¹ |
| CPU cycles per message, 900 subscribers on 10 channels | **27–31 k** | 38 k | 57–65 k |
| CPU cycles per message, 900 subscribers on 1 channel | 20–21 k | **19–20 k** | 23–26 k |
| Several nodes behind a load balancer | ❌ one instance | ✅ Redis, NATS | ✅ Redis |
| User sign-in · watchlists · subscription counts | ✅ · ✅ · ✅ | ✅ · ❌ · ❌ | ❌ · ❌ · ❌ |
| Webhooks, retried | ✅ | with the Redis or SQS queue | ❌ no webhooks |
| Prometheus `/metrics` | ✅ | ✅ | ❌ |
| Built-in dashboard, Debug Console, live event tail | ✅ | ❌ | Laravel Pulse cards |
| Apps changed without a restart | ✅ | with a database app store | ❌ |

¹ Reverb's default event loop holds at most ~1 000 connections; more needs the `ev`, `event` or `uv` PHP extension.

Soketi's memory grows by about 4 KB per connection against about 6 KB here, so somewhere past 55 000 connections it would use less (extrapolated). And Soketi and Reverb can spread one app over several servers through Redis; rust-socket runs as one instance.

## Security model

Three personas, three trust levels — declarative, all the way down.

| Persona | Manages via | Can see |
|---|---|---|
| **Platform operator** (you) | GitOps: `config.json` + `apps.d/*.json`, env vars, secret backends | Every app, global config (redacted), every metric |
| **App owner** (team using one app) | Files a PR — never the dashboard | Only their own app's dashboard (`/dashboard/apps/{id}`) via the per-app `viewer_key` |
| **End client** (browser / server SDK) | The Pusher protocol | Only channels they're HMAC-authorized for |

What this means in practice:

- **No runtime mutation.** There is no `POST/PATCH/DELETE` on apps. Apps come from files; changes need a deploy or reload. The Debug Console's `/dashboard/api/sign` and `/dashboard/api/publish` exist only when `admin.debug_console` is `true` (off by default), so by default a leaked admin key can read, but cannot publish or reshape the system.
- **Two key tiers.** `admin.key` (full read) and per-app `viewer_key` (single-tenant read). Both compared in constant time. The middleware refuses a `viewer_key` on any path that isn't `/dashboard/api/apps/{its own id}/*`.
- **Secrets stay out of disk.** Every secret-bearing field accepts `${VAR}` indirection: `admin.key`, `apps[].secret`, `apps[].viewer_key`, `webhooks[].secret`. The validator resolves these and the dashboard never returns the raw value — `GET /dashboard/api/config` and `GET /dashboard/api/apps/{id}` return a redacted view with `"***"` in their place.
- **Pre-deploy validation.** `rust-socket check` exits non-zero on any error (duplicate id, duplicate key, empty secret, missing env var). Wire it into CI; a broken config never starts a real server.
- **Audit trail = git history.** Every app change is one commit. There is no "drift" between what's running and what's checked in, because the only way to change what's running is to change what's checked in.

What this does **not** cover (yet): scoped tokens per consumer (one CI key vs one browser key with different patterns), structured audit log to an external sink (today: the `audit` log target, shipped via your log collector). See [Roadmap](#roadmap).

## Quick start

Get from clone to live dashboard in under a minute:

```bash
git clone https://github.com/anilkumarthakur60/rust-socket.git
cd rust-socket
ADMIN_KEY="$(openssl rand -hex 24)" cargo run --release
```

Open `http://localhost:6001/dashboard`, paste the `ADMIN_KEY` you generated, and you're operating. Then click **Debug Console**, connect, and subscribe to a public channel.

With no `config.json`, the server runs one demo app from environment defaults (`app-1` / `app-key` / `app-secret`, overridable with `APP_ID` / `APP_KEY` / `APP_SECRET`) so you can connect a client immediately. The dashboard is enabled because `ADMIN_KEY` is set. To publish from the Debug Console, use a config file with `"admin": { "debug_console": true }`.

## Installation

### Option A — From source

Requires [Rust 1.80+](https://rustup.rs/).

```bash
git clone https://github.com/anilkumarthakur60/rust-socket.git
cd rust-socket
cargo build --release
./target/release/rust-socket
```

The release build links with LTO, single codegen unit, and `panic=abort`, so the first build takes ~30 s. Subsequent builds are incremental.

### Option B — Docker

```bash
docker build -t rust-socket:0.5.0 .
docker run --rm -p 6001:6001 \
  -e APP_ID=my-app \
  -e APP_KEY=my-app-key \
  -e APP_SECRET=my-app-secret \
  -e ADMIN_KEY="$(openssl rand -hex 24)" \
  rust-socket:0.5.0
```

The Dockerfile is a 3-stage build (chef → planner → builder → distroless runtime) with dependency caching. Final image is `gcr.io/distroless/cc-debian12:nonroot` — no shell, no package manager, runs as UID 65532.

For real deployments, mount a config file:

```bash
docker run --rm -p 6001:6001 \
  -v "$(pwd)/config.json:/app/config.json:ro" \
  -e CONFIG_PATH=/app/config.json \
  -e ADMIN_KEY="$(openssl rand -hex 24)" \
  rust-socket:0.5.0
```

### Option C — Docker Compose

```yaml
services:
  rust-socket:
    build: .
    ports: ["6001:6001"]
    environment:
      RUST_LOG: info
      ADMIN_KEY: ${ADMIN_KEY}
    volumes:
      - ./config.json:/app/config.json:ro
      - ./apps.d:/app/apps.d:ro
    restart: unless-stopped
```

```bash
ADMIN_KEY="$(openssl rand -hex 24)" docker compose up -d
```

## Configuration

The server reads two layers:

1. **`config.json`** — global settings only (host, port, rate limits, admin key, etc.). Path comes from `CONFIG_PATH` or defaults to `./config.json`. Alternative: set the whole thing as inline JSON in `PUSHER_CONFIG`.
2. **`apps.d/*.json`** — one file per application, sitting next to `config.json` (or at the path named by `apps_dir` in the root config). Each file is a self-contained app definition. See [Per-application configuration](#per-application-configuration).

You can also inline an `apps[]` array inside `config.json` for the simplest setups; `apps.d/` entries win on id conflict.

For dev without any config file at all, the server falls back to env vars (`HOST`, `PORT`, `APP_ID`, `APP_KEY`, `APP_SECRET`, `ADMIN_KEY`, `RUST_LOG`) and synthesizes a one-app config.

The `${ENV_VAR}` syntax inside JSON values is expanded at load time so secrets stay out of disk. It's honored in: `admin.key`, `apps[].secret`, `apps[].viewer_key`, `webhooks[].secret`. A missing env var is a hard error (the server refuses to boot rather than running with a silent-empty secret).

```json
{ "admin": { "key": "${ADMIN_KEY}" } }
```

### Global schema (`config.json`)

```json
{
  "host": "0.0.0.0",
  "port": 6001,

  "admin": {
    "enabled": true,
    "key": "${ADMIN_KEY}"
  },

  "rate_limit": {
    "enabled": true,
    "max_messages_per_second": 200
  },

  "tls": {
    "enabled": false
  },

  "channel_capacity":              256,
  "client_message_buffer":         64,
  "activity_timeout_secs":         120,
  "max_channel_name_length":       200,
  "max_event_channels_at_once":    100,
  "max_event_name_length":         200,
  "max_event_payload_kb":          100,
  "max_presence_members":          100,
  "max_total_connections":         0,
  "shutdown_grace_period_secs":    30
}
```

Apps may also be declared inline as `"apps": [...]` for one-shot setups, but the recommended layout is one app per file in `apps.d/`.

### Field reference

| Field | Default | Purpose |
|---|---|---|
| `host` / `port` | `0.0.0.0` / `6001` | Bind address |
| `apps_dir` | `./apps.d/` next to config.json | Override the per-app directory location |
| `apps[].id` | — | Internal identifier used in REST URLs |
| `apps[].key` | — | Public key the WebSocket client uses |
| `apps[].secret` | — | HMAC signing key — generate with `openssl rand -hex 24`. Supports `${ENV_VAR}`. |
| `apps[].name` | — | Human-readable label shown in the dashboard |
| `apps[].max_connections` | `10000` | Per-app cap. New connections past this get 4004 and close code 4004 (SDKs don't retry) |
| `apps[].enable_client_messages` | `true` | Allow `client-*` events to be relayed between subscribers |
| `apps[].max_client_events_per_second` | inherits global | Per-app override of the `client-*` event limit |
| `apps[].subscription_count` | `false` | Send `pusher_internal:subscription_count` to a channel's subscribers when their number changes (at most once a second), and `subscription_count` webhooks |
| `apps[].enabled` | `true` | Kill switch that keeps the config: `false` closes the app's open sockets on reload, refuses new ones (4003, SDKs stop retrying) and REST calls (`403`) |
| `apps[].viewer_key` | `null` | Optional read-only dashboard key, scoped to `/dashboard/apps/{id}`. Supports `${ENV_VAR}`. |
| `apps[].rate_limit` | inherits global | Per-app override of inbound msg/s budget |
| `apps[].max_channels` | `0` (unlimited) | Per-app cap on distinct live channels |
| `apps[].channel_allow` | `[]` (any) | Glob allowlist of channel names this app may publish/subscribe |
| `apps[].max_presence_members` | inherits global | Per-app presence-channel member cap |
| `apps[].webhooks` | `[]` | HTTP endpoints to POST app events to. `webhooks[].secret` overrides `app.secret` for HMAC signing this hook (lets you rotate a receiver's signing key without rotating the whole app). Supports `${ENV_VAR}`. |
| `admin.enabled` | `true` | Mount `/dashboard` and `/dashboard/api/*` |
| `admin.key` | — | Required whenever `admin.enabled` is true (the server refuses to start without it). Compared in constant time |
| `admin.debug_console` | `false` | Enables the Debug Console's publish / sign endpoints (`/dashboard/api/publish`, `/dashboard/api/sign`). Admin key only |
| `rate_limit.max_messages_per_second` | `200` | Per-connection inbound token-bucket rate |
| `max_client_events_per_second` | `10` | Per-connection `client-*` event rate (Pusher's limit). Extra events are dropped; the sender gets `pusher:error` 4301 |
| `channel_capacity` | `128` | How many messages a client may fall behind on a channel before it is disconnected with `4100`. Raise for bursty channels or slow client networks |
| `client_message_buffer` | `32` | Per-socket queue for the server's own replies (subscription results, errors, pongs, cached events); channel messages don't use it |
| `tcp_nodelay` | `true` | Send each message immediately, for the lowest latency. `false` lets the kernel batch small writes: far higher throughput at very high message rates, at the cost of latency (see [Benchmarks](#benchmarks)) |
| `activity_timeout_secs` | `120` | Sent to clients as their ping interval; a connection silent for twice this long is closed |
| `max_event_payload_kb` | `100` | Reject inbound frames larger than this |
| `max_presence_members` | `100` | Per-channel cap on presence members |
| `max_total_connections` | `0` (off) | Process-wide cap. **Set in production.** |
| `max_connections_per_ip` | `0` (off) | Per-source-IP cap across all apps. Behind a reverse proxy, the proxy must be in `trusted_proxies`. |
| `trusted_proxies` | `["127.0.0.1", "::1"]` | Peers (IPs or CIDRs) whose `X-Forwarded-For` / `X-Real-IP` is trusted for the client IP. Add the proxy's Docker network (e.g. `172.16.0.0/12`) if the proxy runs in a container. |
| `auto_reload` | `false` | When `true`, watch `apps.d/` and reload automatically on file change (in addition to SIGHUP). |
| `shutdown_grace_period_secs` | `30` | Longest the shutdown waits for connections to close; it exits as soon as they have |

## Per-application configuration

Each application lives in its own JSON file under `apps.d/` (next to `config.json`, or wherever `apps_dir` points). One file per app means one PR per change, CODEOWNERS-routable reviews, and isolated parse-error blast radius.

```
/etc/rust-socket/
  config.json              # global settings only
  apps.d/
    github-app.json        # per-app credentials + settings
    chat-app.json
    e-learning.json
```

### Per-app file schema

```json
{
  "id": "github-app",
  "key": "gh-pub-key",
  "secret": "${GH_APP_SECRET}",
  "name": "GitHub App",

  "max_connections": 10000,
  "enable_client_messages": false,
  "enabled": true,

  "viewer_key": "${GH_DASHBOARD_VIEWER}",

  "rate_limit": {
    "enabled": true,
    "max_messages_per_second": 500
  },
  "max_channels": 5000,
  "channel_allow": ["build.*", "deploy.*", "private-org.*", "presence-team.*"],

  "webhooks": [
    {
      "url": "https://github.example.com/hooks/pusher",
      "event_types": ["channel_occupied", "channel_vacated"],
      "secret": "${GH_WEBHOOK_SECRET}"
    }
  ]
}
```

| Per-app field | Default | Purpose |
|---|---|---|
| `rate_limit` | `null` (inherit global) | Override the global inbound-frame token bucket for *this* app's connections. Quiet apps inherit; chatty apps raise their own ceiling without affecting neighbors. |
| `max_channels` | `0` (unlimited) | Cap on the number of distinct channels this app may have live at once. Prevents a tenant from cardinality-bombing RAM or metric labels with unbounded dynamically-named channels. Enforced on subscribe; only new channels (no existing subscribers) count toward the cap. |
| `channel_allow` | `[]` (allow any) | Glob allowlist (`*` matches any substring) for channel names. Applies to **both** subscribe and publish. Pin an app to `["private-user.*", "presence-team.*"]` and any other channel name is refused — even with a valid signature. |
| `viewer_key` | `null` | Read-only dashboard key, scoped to `/dashboard/apps/{id}` (see [Security model](#security-model)). |

### Hot reload (`SIGHUP`)

```bash
sudo systemctl reload rust-socket   # or: kill -HUP $(pidof rust-socket)
```

The reloader re-reads `config.json` + `apps.d/` and applies a diff:

```
INFO SIGHUP reload applied added=["new-app"] removed=["old-app"] updated=["github-app"]
```

- **Added** apps come live on the next connection / publish.
- **Removed** apps disappear from the registry — every live socket for that tenant is closed with Pusher 4001, so SDKs stop instead of reconnecting, and REST calls get `404`. Other apps' sockets are untouched (per-app drain channel; see `tests/protocol.rs::per_app_drain_on_removal_closes_with_4001`).
- **Disabled** apps (`enabled: false`) are closed the same way with 4003, and REST calls get `403`. Set `enabled: true` again and they work as before.
- **Updated** apps take effect on the next operation, on open sockets too — a `max_connections` raise lets the next upgrade through, `enable_client_messages: false` denies the next `client-*` frame, and a rotated secret applies to the next subscribe.
- Global settings (everything outside `apps`: `port`, rate limits, `max_total_connections`, `channel_capacity`, …) **do not** hot-reload; the reloader logs a `WARN` naming the ones that changed on disk, so you know a restart is required.

### Per-app dashboard

- `https://dashboard.example.com/dashboard/apps/github-app` — single page for one application. Header counts, redacted config card, throughput, top channels, connections, events tail, errors, webhooks, health.
- Accepts either the global `admin.key` or that app's `viewer_key`. The middleware rejects a `viewer_key` on any path that isn't `/dashboard/api/apps/{its own id}/*`, so giving an app's team their `viewer_key` does not leak any other tenant's data.
- All endpoints under `/dashboard/api/apps/{id}/*` are listed in the [Admin API reference](#admin-api-reference).

### Constraints and validation

The loader enforces these at startup (and inside `rust-socket check`):

- `id`, `key`, `secret` must be non-empty.
- `id` must be unique across all files (and any inline `apps[]`).
- `key` must be unique across all apps — duplicate keys would silently route the wrong tenant.
- `${VAR}` references must resolve to a set env var; missing env is a hard error.
- Files in `apps.d/` must be valid JSON. A parse error in one file fails the whole load (loud failure beats partial silence).

When the same `id` appears both inline in `config.json` and in `apps.d/`, the file wins. Apps inside `apps.d/` cannot duplicate each other.

## CLI subcommands

```bash
rust-socket [serve]    # default — run the WebSocket server
rust-socket check      # load + validate config and apps.d/, print redacted effective config, exit
rust-socket version    # print version
rust-socket help       # this help
```

`check` is the one to wire into CI. It runs the same loader the server uses, expands env, runs every validation, prints the effective redacted config to stdout, and exits non-zero on any error. A bad config never reaches a running process.

```bash
$ ADMIN_KEY=$(openssl rand -hex 24) CONFIG_PATH=/etc/rust-socket/config.json \
    rust-socket check
{ "host": "0.0.0.0", "admin": { "key": "***" }, "apps": [ ... "secret": "***" ... ] }
ok — 3 app(s) loaded, admin dashboard enabled
```

### Single-app via env vars

For dev / quick testing, `.env.example` covers the minimum:

```bash
HOST=0.0.0.0
PORT=6001
APP_ID=app-1
APP_KEY=app-key-1
APP_SECRET=app-secret-1
ADMIN_KEY=change-me
RUST_LOG=info
```

```bash
cp .env.example .env
cargo run --release
```

## Connecting clients

### JavaScript / browser (`pusher-js`)

```bash
npm install pusher-js
```

```js
import Pusher from "pusher-js";

const pusher = new Pusher("my-app-key", {
  wsHost: "localhost",
  wsPort: 6001,
  forceTLS: false,                  // true behind nginx/Cloudflare
  disableStats: true,               // skip Pusher Cloud telemetry
  enabledTransports: ["ws"],        // skip xhr fallbacks
  cluster: "mt1",                   // ignored by self-hosted but the SDK requires it
});

const channel = pusher.subscribe("my-channel");
channel.bind("my-event", (data) => console.log("got", data));

pusher.connection.bind("connected", () => {
  console.log("socket_id =", pusher.connection.socket_id);
});
```

### Laravel Echo

```js
import Echo from "laravel-echo";
import Pusher from "pusher-js";
window.Pusher = Pusher;

window.Echo = new Echo({
  broadcaster: "pusher",
  key: "my-app-key",
  wsHost: "localhost",
  wsPort: 6001,
  forceTLS: false,
  disableStats: true,
  enabledTransports: ["ws"],
});
```

In `config/broadcasting.php`, point Laravel's `pusher` driver at this server's host/port — **no other Laravel code changes**.

### Server-side SDKs

Every official Pusher server SDK works unmodified. Configure host + port + (optionally) `useTLS: false` and you're done.

```js
// Node
const Pusher = require("pusher");
const pusher = new Pusher({
  appId:   "my-app",
  key:     "my-app-key",
  secret:  "my-app-secret",
  host:    "localhost",
  port:    "6001",
  useTLS:  false,
});

await pusher.trigger("my-channel", "my-event", { hello: "world" });
```

```python
# Python
import pusher
p = pusher.Pusher(
    app_id="my-app", key="my-app-key", secret="my-app-secret",
    host="localhost", port=6001, ssl=False,
)
p.trigger("my-channel", "my-event", {"hello": "world"})
```

### SSE fallback

For clients that can't open WebSockets (locked-down corporate networks, etc.):

```bash
curl -N "http://localhost:6001/sse/my-app-key/my-channel"
```

Each broadcast on `my-channel` arrives as an SSE `data:` line. Read-only — there's no way to publish via SSE.

## Publishing events

The Pusher REST API requires HMAC-SHA256 over `path + sorted query string + body MD5`. Use any official SDK and you'll never see this. For a one-off curl, this Python snippet is the most reliable:

```python
import hashlib, hmac, time, urllib.request, json

APP_ID, APP_KEY, APP_SECRET = "my-app", "my-app-key", "my-app-secret"
HOST = "http://localhost:6001"

body = json.dumps({
    "name":     "my-event",
    "data":     json.dumps({"message": "hello world"}),  # data must be a string
    "channels": ["my-channel"],
})
body_md5 = hashlib.md5(body.encode()).hexdigest()
ts = str(int(time.time()))

params = sorted([
    ("auth_key", APP_KEY), ("auth_timestamp", ts),
    ("auth_version", "1.0"), ("body_md5", body_md5),
])
qs = "&".join(f"{k}={v}" for k, v in params)
path = f"/apps/{APP_ID}/events"
sig = hmac.new(
    APP_SECRET.encode(),
    f"POST\n{path}\n{qs}".encode(),
    hashlib.sha256,
).hexdigest()

req = urllib.request.Request(
    f"{HOST}{path}?{qs}&auth_signature={sig}",
    data=body.encode(),
    method="POST",
    headers={"Content-Type": "application/json"},
)
print(urllib.request.urlopen(req).read().decode())   # → {}
```

If you don't want to sign anything, the dashboard's **Debug Console** has a one-click admin-authenticated publish.

## Channel types

| Prefix | Auth | Member tracking | Use case |
|---|---|---|---|
| `chat-1` (none) | none | no | Public broadcasts (news ticker, sports score) |
| `private-orders.42` | HMAC | no | User-scoped streams (own notifications, own dashboard) |
| `presence-room.alpha` | HMAC + JSON `channel_data` | yes | Chatrooms, collaborative editors, "who's online" |
| `private-encrypted-secret` | HMAC + key | no | End-to-end encrypted payloads |
| `cache-btc-usd` (also `private-cache-`, `presence-cache-`, `private-encrypted-cache-`) | as the base type | as the base type | Last event kept 30 min and sent to new subscribers (current price, status, score) |
| `#server-to-user-42` | user sign-in | no | Everything for one user, on all their devices; your backend uses `sendToUser` |

Channel names may use ASCII letters, digits and `_ - = @ , . ;` only (the same rule as hosted Pusher); `#` only for user channels.

For private/presence channels, the standard Pusher flow is:

1. `pusher-js` calls your app's auth endpoint (e.g. `POST /broadcasting/auth` in Laravel).
2. Your endpoint authorizes the user, then signs the token — either locally with the app secret (what every Pusher server library does), or by asking `rust-socket` with a **signed** REST call:
   ```
   POST /apps/{id}/auth?auth_key=…&auth_timestamp=…&auth_version=1.0&body_md5=…&auth_signature=…
   { "socket_id": "...", "channel_name": "private-x" }
   → { "auth": "key:hexsig" }
   ```
   Unsigned calls are rejected with `403`, so a browser can't mint tokens for channels it isn't allowed on.
3. The signed token goes back to the browser, which sends `pusher:subscribe`.

The Debug Console short-circuits this for development by signing server-side via `/dashboard/api/sign` (admin key only, and only when `admin.debug_console` is enabled).

### User authentication

To send to a specific user or disconnect them, sign connections in as users: pusher-js calls `pusher.signin()`, your backend's user-auth endpoint returns `pusher.authenticateUser(socket_id, { id, ... })`, and the server verifies it (`pusher:signin`). Then from your backend:

```js
await pusher.sendToUser('42', 'notification', { text: 'Your order shipped' })  // every tab and device of user 42
await pusher.terminateUserConnections('42')                                      // logout / ban: close them all (4009)
```

Details: [docs/api/authentication.md](docs/api/authentication.md#user-authentication).

## Admin dashboard

Visit `http://your-host:6001/dashboard` and paste your admin key. The key is stored in `sessionStorage` so you don't re-enter it on every refresh.

### Layout

| URL | Purpose |
|---|---|
| `/dashboard`                  | Fleet view — Overview, Applications, Throughput, Events, Errors, Connections (all read-only). Filterable globally or by app. |
| `/dashboard/apps/{id}`        | Per-app view — same panels scoped to one application. Accepts the app's `viewer_key` *or* the global admin key. |

Both serve the same embedded SPA; the per-app URL pre-applies a tenant filter so app-owning teams can be given a deep link to only their data.

There is no Settings tab and no mutation UI. Apps are managed by editing `apps.d/` and reloading — never by clicking buttons.

### When to use the dashboard vs Prometheus

The dashboard is for **operating right now** — incident response, debugging a specific tenant, watching a deploy go through. Per-node, non-persistent.

For long-term retention, point Prometheus at `/metrics` and query via Grafana.

::: warning
The admin API is gated by `admin.key` (global) and optional per-app `viewer_key`s (single-tenant). Both are constant-time compared. If your network perimeter is untrusted, run the dashboard behind your own SSO gateway or set `admin.enabled: false` and use Prometheus exclusively. Even so, the API is read-only — there is no mutation endpoint a stolen key could use to reshape the system.
:::

## REST API reference

All client-facing REST endpoints require Pusher-style HMAC auth. Use any official server SDK.

| Method | Path | Purpose |
|---|---|---|
| `GET`  | `/app/{key}` | WebSocket upgrade |
| `GET`  | `/sse/{key}/{channel}` | Server-Sent Events alternative |
| `POST` | `/apps/{id}/events` | Publish one event to up to `max_event_channels_at_once` channels; `#server-to-user-{id}` sends to a user; optional `info` counts in the response |
| `POST` | `/apps/{id}/batch_events` | Publish up to 10 events in one call |
| `GET`  | `/apps/{id}/channels` | List active channels |
| `GET`  | `/apps/{id}/channels/{name}` | Channel introspection (subscriber count, presence user count) |
| `GET`  | `/apps/{id}/channels/{name}/users` | Presence channel members |
| `POST` | `/apps/{id}/users/{user_id}/terminate_connections` | Close every connection of a signed-in user (code 4009) |
| `POST` | `/apps/{id}/auth` | HMAC-sign a channel auth token (signed server-to-server call from your backend) |

Public, unauthenticated endpoints:

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/health`  | `{"status":"ok"}` for liveness probes |
| `GET` | `/version` | `{"version","name","git_sha","build_time"}`, to confirm which build is deployed |
| `GET` | `/stats`   | Per-app connection / channel counts (JSON) |
| `GET` | `/metrics` | Prometheus text format |

`/stats` and `/metrics` reveal app ids and traffic levels; the `deploy/` proxy configs return 404 for them publicly. Scrape them from the VPS itself.

## Admin API reference

Every dashboard view is a thin wrapper around a JSON endpoint. **All endpoints are `GET` and read-only — there is no runtime mutation API.** Authentication via the `X-Admin-Key: <key>` header only; a key in the URL is rejected, because proxies log URLs.

**Pages (HTML):**

| Method | Path | Purpose |
|---|---|---|
| `GET`  | `/dashboard`                  | Fleet SPA — all apps, with optional filters |
| `GET`  | `/dashboard/apps/{id}`        | Per-app SPA — purpose-built single-tenant view (header card, redacted config, throughput chart, top channels, events tail, errors, connections). Accepts the app's `viewer_key` *or* the platform `admin.key`. |

**Platform-admin endpoints (require `admin.key`):**

| Method | Path | Purpose |
|---|---|---|
| `GET`  | `/dashboard/api/overview`             | Headline counts + sparklines + error/rate metrics |
| `GET`  | `/dashboard/api/process`              | CPU, RSS, FDs, uptime, version, worker threads |
| `GET`  | `/dashboard/api/config`               | Effective loaded config with every secret redacted to `"***"` |
| `GET`  | `/dashboard/api/apps`                 | List all apps with live counts |
| `GET`  | `/dashboard/api/recent-events`        | Last N events (filterable by app/channel) |
| `GET`  | `/dashboard/api/recent-errors`        | Last N errors (filterable by app/kind) |
| `GET`  | `/dashboard/api/top-channels`         | Hot channels by subscribers or activity |
| `GET`  | `/dashboard/api/connections`          | Paginated active sockets |
| `GET`  | `/dashboard/api/throughput?window=1m\|1h\|24h` | Per-app message rate buckets |
| `GET`  | `/dashboard/api/stream`               | Server-Sent Events feed for the live UI |

**Per-app endpoints (accept `admin.key` OR the app's `viewer_key`):**

| Method | Path | Purpose |
|---|---|---|
| `GET`  | `/dashboard/api/apps/{id}`              | Header + live counts + redacted per-app config |
| `GET`  | `/dashboard/api/apps/{id}/channels`     | Active channels for this app |
| `GET`  | `/dashboard/api/apps/{id}/connections`  | Paginated sockets for this app |
| `GET`  | `/dashboard/api/apps/{id}/events`       | Recent events for this app |
| `GET`  | `/dashboard/api/apps/{id}/errors`       | Recent errors for this app |
| `GET`  | `/dashboard/api/apps/{id}/throughput?window=1m\|1h\|24h` | Per-app message-rate buckets, projected to one row |
| `GET`  | `/dashboard/api/apps/{id}/health`       | Computed status (`ok` / `degraded` / `saturated` / `disabled`) with the inputs |

A `viewer_key` is rejected by the middleware on every endpoint outside that app's namespace — including the bare `/dashboard/api/apps` collection. There is no way for an app-team key to enumerate other apps or read global metrics.

## Observability

### Prometheus metrics

Scrape `/metrics` every 15 s. Notable metric families:

| Metric | Type | Meaning |
|---|---|---|
| `pusher_connections_active`           | gauge   | Live WebSockets right now (per app label) |
| `pusher_channels_active`              | gauge   | Subscribed channels right now (per app) |
| `pusher_messages_published_total`     | counter | Events published (REST and client events) |
| `pusher_messages_delivered_total`     | counter | Frames sent to subscribers (fan-out) |
| `pusher_messages_dropped_total`       | counter | Messages slow clients missed before being disconnected |
| `pusher_slow_client_disconnects_total`| counter | Connections closed with 4100 for falling `channel_capacity` behind |
| `pusher_auth_failures_total`          | counter | HMAC mismatches on private/presence subscribe or `pusher:signin` |
| `pusher_rate_limit_hits_total`        | counter | Per-connection rate limiter rejections |
| `pusher_connections_shed_total`       | counter | Connections refused at capacity (`reason`: `upgrade_refused`, `global_cap`, `per_ip_cap`, `shutting_down`) |
| `pusher_webhook_deliveries_total`     | counter | Webhook attempts (success/fail label) |
| `pusher_webhook_queue_overflows_total`| counter | Webhook jobs dropped because queue was full |

### Recommended alerts

```yaml
- alert: PusherCapacityShedding
  expr: rate(pusher_connections_shed_total[5m]) > 0
  for: 5m

- alert: PusherWebhookBackpressure
  expr: rate(pusher_webhook_queue_overflows_total[5m]) > 0
  for: 5m

- alert: PusherAuthAttack
  expr: rate(pusher_auth_failures_total[1m]) > 10
  for: 5m

- alert: PusherSlowClients
  expr: rate(pusher_slow_client_disconnects_total[5m]) > 1
  for: 15m

- alert: PusherUnexpectedlyEmpty
  expr: pusher_connections_active == 0
  for: 15m
```

## Scaling

rust-socket is designed to run as **one instance**. All channel, presence, and connection state lives in that process's memory, so there is no external broker to operate. A single node on a modest VPS comfortably handles tens of thousands of concurrent sockets; scale vertically (more cores / RAM, higher `ulimit -n`) and set `max_total_connections` to what the box can take.

Running several instances behind a load balancer is **not** supported: a publish to one instance would only reach sockets connected to that instance.

## Webhooks

Per-app webhooks fire on app events:

| Event | When |
|---|---|
| `channel_occupied`  | First subscriber joins a channel |
| `channel_vacated`   | Last subscriber leaves |
| `member_added`      | Presence channel: a user joins (first connection only) |
| `member_removed`    | Presence channel: a user leaves (last connection) |
| `client_event`      | A client relays a `client-*` event (not REST publishes) |
| `cache_miss`        | A client subscribed to a cache channel with nothing cached; publish the current state |

```json
{
  "webhooks": [
    {
      "url": "https://your-app.example.com/webhooks/pusher",
      "event_types": ["channel_occupied", "channel_vacated"]
    }
  ]
}
```

Delivery semantics:

- POST to `url` with the standard Pusher webhook payload, signed via `X-Pusher-Key` + `X-Pusher-Signature` headers.
- Bounded in-process queue. If your receiver is slow and the queue fills, jobs are dropped and `pusher_webhook_queue_overflows_total` increments.
- Up to 4 attempts over about 20 s (after 1 s, 5 s and 15 s) on network errors and 5xx; a 4xx other than 408 / 429 is final. A webhook waiting to retry doesn't hold a delivery slot.

## Graceful shutdown

On `SIGTERM` (sent by Kubernetes, Docker, systemd):

1. Every connected WebSocket receives a `pusher:error(4200)` "please reconnect" frame, so SDKs reconnect once the server is back. Each connection's writer drains its outbound queue and emits a clean WebSocket close.
2. SSE streams, including the dashboard's, end.
3. New WebSocket upgrades and SSE requests get `503` with `Retry-After: 1` while the drain runs.
4. The process exits as soon as every connection has closed (usually well under a second), and after `shutdown_grace_period_secs` (default 30) at most, even if some sockets haven't closed.

For Kubernetes, set `terminationGracePeriodSeconds` *higher* than `shutdown_grace_period_secs` so the kubelet waits for the drain instead of `SIGKILL`-ing mid-flight:

```yaml
spec:
  terminationGracePeriodSeconds: 45  # > shutdown_grace_period_secs
```

For systemd, `TimeoutStopSec=` should also exceed it.

## Architecture

```
src/
  main.rs                   — entry point: runtime, signals, SIGHUP / auto reload
  server.rs                 — router + shared state assembly
  serve.rs                  — HTTP/1.1 accept loop with the 30 s header deadline
  lib.rs                    — public surface for integration tests
  config.rs                 — JSON / env config + ${ENV_VAR} expansion + validation
  client_ip.rs              — real client IP behind trusted reverse proxies
  crypto.rs                 — HMAC-SHA256 sign / verify (constant-time)
  error.rs                  — typed errors → HTTP responses
  metrics.rs                — Prometheus counters / gauges
  rate_limiter.rs           — per-connection token bucket
  app/                      — multi-app registry (DashMap, 1024 shards)
  channel/                  — channels, presence, cache channels, broadcast fan-out
  connection/               — actor (protocol), writer (fan-out + close codes),
                              tracker (app / per-IP / global caps)
  protocol/                 — Pusher wire types, frames, channel naming rules
  pubsub/                   — webhook delivery worker
  observability/            — recorder ring buffers, throughput sampler,
                              process snapshot (CPU/RSS/FDs), socket registry
  router/
    ws.rs                   — WebSocket upgrade
    sse.rs                  — Server-Sent Events alternative
    events.rs               — REST broadcast (single + batch)
    channels.rs             — channel listing + introspection
    auth.rs                 — private/presence channel auth (signed)
    users.rs                — terminate a signed-in user's connections
    signature.rs            — Pusher REST signature verification
    admin.rs                — /dashboard + /dashboard/api/*
    debug_console.rs        — opt-in Debug Console sign / publish
    observability.rs        — /metrics + /stats + /health
    state.rs                — shared AppState
tests/                      — integration tests: protocol round-trip, REST signing,
                              limits, client events, cache channels, user auth,
                              slow clients, dashboard
examples/
  bench.rs                  — load tester (delivery rate, loss, latency)
scripts/
  deploy_smoke.py           — end-to-end check of a live deployment
  loadtest.js               — k6 alternative to examples/bench.rs
deploy/                     — single-VPS kit: Compose + Caddy, systemd + nginx
build.rs                    — embeds git sha / build time for /version
docs/                       — VitePress documentation site (pnpm run docs:dev)
Dockerfile                  — 3-stage multi-stage, distroless runtime
.github/workflows/ci.yml    — fmt + clippy + test + Linux/macOS build matrix
```

**Hot loops:**

- An event is serialized once into a reference-counted frame; `tokio::broadcast` hands every subscriber a refcount bump, and the frame is written to each socket without copying.
- One writer task per socket reads all its channel subscriptions directly (no relay task per subscription) and batches whatever is ready into a single flush.
- Publishing never waits on a socket: a client that falls `channel_capacity` messages behind is disconnected with 4100 instead.
- Little state per socket keeps memory at about 6 KB per connection: a 512-byte read buffer, one queue for the socket's own frames, and message handlers allocated only while they run.
- App and channel registries are `DashMap` with 1 024 shards — minimum lock contention at high concurrency.
- The runtime uses the **mimalloc** allocator (faster small allocations and lower fragmentation than glibc malloc on many WebSocket workloads).

## Sizing guidance

Server memory is about **13 MB plus 6 KB per connection** (measured: 10 000 subscribed sockets ≈ 70 MB peak RSS), plus kernel socket buffers.

| Concurrent connections | Server RSS (≈) | Suggested instance |
|---|---|---|
| 1 k     | 21 MB   | 1 vCPU / 512 MB / 4 k file descriptors |
| 10 k    | 70 MB   | 1–2 vCPU / 1 GB / 32 k file descriptors |
| 100 k   | 600 MB  | 4 vCPU / 4 GB / 200 k file descriptors |
| 1 M     | 6 GB    | 8+ vCPU / 16 GB / 1.1 M file descriptors (raise `LimitNOFILE`) |

The 1k and 10k rows are measured; 100k and 1M are extrapolated, not tested. CPU depends on message rate more than connection count: each delivered message is one socket write, and a laptop sustained ~200 000 deliveries/s at low latency. Run the [benchmark](#benchmarks) against your workload before committing to a size.

## Deploying on a Linux server

The [`deploy/`](deploy/) folder is a complete single-VPS setup, with a step-by-step guide in [`deploy/README.md`](deploy/README.md):

- **Option A: Docker Compose + Caddy (recommended).** Automatic Let's Encrypt HTTPS, only ports 80/443 exposed, `/metrics` and `/stats` kept private, hardened `config.json`, one `apps.d/*.json` per application, secrets in `.env`.
- **Option B: binary + systemd + nginx.** Hardened unit file (`ExecReload` = SIGHUP, `LimitNOFILE`), nginx site with WebSocket upgrade and forwarded client IP, certbot for TLS.

```bash
cd deploy
cp .env.example .env                                # PUSHER_DOMAIN, ADMIN_KEY, app secrets
cp apps.d/my-app.json.example apps.d/my-app.json
docker compose up -d --build
curl https://ws.example.com/health
```

Then point your applications at it: see [Connect your app](docs/guide/connect-your-app.md).

## Production deployment

A short, opinionated checklist:

1. **Configuration audit** — confirm what the server actually loaded. Watch the startup log for `apps=N`, `worker_threads`, `global_cap`, `grace_secs`. If `apps=0`, your config didn't parse.

2. **OS tuning** —
   ```bash
   ulimit -n 65536                                           # at minimum
   sysctl -w net.core.somaxconn=8192
   sysctl -w net.ipv4.tcp_max_syn_backlog=8192
   sysctl -w net.ipv4.ip_local_port_range="1024 65535"
   ```
   For systemd: `LimitNOFILE=1100000`.

3. **TLS termination** at a reverse proxy (nginx, Caddy, AWS ALB). Pass through `Upgrade: websocket` and `Connection: Upgrade`; set a long `proxy_read_timeout` (3 600 s).

4. **Monitoring** — dashboard for incident response, Prometheus + alerts (above) for retention and pages.

5. **Load test** — run the [benchmark](#benchmarks) from another machine against your environment and check loss stays at 0% at your expected message rates.

6. **Smoke test the live deployment** — `scripts/deploy_smoke.py` checks HTTPS, a WebSocket round-trip, signed publishing, private-channel auth, that `/metrics` isn't public, and that real client IPs reach the server (see `deploy/README.md`).

7. **Graceful shutdown verification** — `kill -TERM <pid>`. Logs should show `Shutdown signalled… All connections closed… Server stopped`, within a second or so. Clients should see Pusher `error(4200)` followed by a clean close, not raw 1006.

8. **Integration test in CI/CD** — `cargo test --release` boots the router on an ephemeral port, opens a real WebSocket, signs a REST call, asserts the broadcast round-trips. Wire it into your deploy pipeline.

9. **SDK compatibility check** — manually verify `pusher-js`, Laravel Echo, your server-side SDK before going live.

10. **Audit-log retention** — the in-process recorder is capped (last 500 errors / 1 000 events). For compliance retention, tail `RUST_LOG=info` JSON to your log aggregator (Loki, Datadog, CloudWatch).

## Testing

### Unit + integration

```bash
cargo test --release
```

Every integration test boots the real router on an ephemeral port and talks to it over real WebSockets and signed REST calls: the protocol round-trip, REST signing rules, size and connection limits, client events and presence, cache channels, user authentication, slow-client disconnects, and the dashboard's write endpoints. Unit tests cover the connection tracker, channel naming, client-IP resolution, and a stress test for subscribe/unsubscribe races. Wire `cargo test --release` into your deploy pipeline.

### Lint and format

```bash
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

Both run in CI on every push. Clippy is treated as errors, not warnings.

### Benchmarks

`examples/bench.rs` is a load tester that needs nothing but Cargo: it opens N WebSocket subscribers spread over some channels, publishes signed REST events at a fixed rate, and reports delivery rate, loss and end-to-end latency (publish → received).

```bash
ulimit -n 65536
cargo run --release --example bench -- \
  --url http://127.0.0.1:6001 --app-id app-1 --key app-key --secret app-secret \
  --subs 10000 --channels 1 --rate 10 --duration 15 --admin-key "$ADMIN_KEY"
```

Measured on one laptop (Apple M4, 10 cores, 16 GB, macOS), server and bench on the same machine, so pessimistic. Ranges are across three runs:

| Load | Delivered | Loss | Latency p50 | Latency p99 | Server RSS |
|---|---|---|---|---|---|
| 900 subs, 10 channels, 200 events/s | 18 000 msg/s | 0% | 0.73–0.86 ms | 2.4–2.5 ms ¹ | 21 MB |
| 900 subs, 1 channel, 100 events/s | 90 000 msg/s | 0% | 2.30–2.42 ms | 5.8–24 ms | 17–22 MB |
| 10 000 subs, 1 channel, 10 events/s | 100 000 msg/s | 0% | 19.3–21.2 ms | 46–140 ms | 56–73 MB |
| 10 000 subs, 1 channel, 20 events/s | 200 000 msg/s | 0% | 18.8–21.7 ms | 36–62 ms | 65–73 MB |

¹ A third run stalled for about 2 s (p99 1.97 s); five more runs didn't (p99 1.9–4.6 ms). The same loads against Soketi and Reverb: [docs/guide/comparison.md](docs/guide/comparison.md).

With 10 000 subscribers on one channel every event is 10 000 socket writes, so latency is the time to reach the last one. `TCP_NODELAY` sends each message as its own packet, which keeps latency low; past about 200 000 messages/s this laptop's loopback can't keep up and clients are disconnected as too slow. With `tcp_nodelay: false` the same laptop delivered 495 000 msg/s without loss, at p99 1.2–1.5 s. All flags and how to read the output: [docs/guide/operations.md](docs/guide/operations.md) (section 5). The k6 script `scripts/loadtest.js` remains as an alternative.

## Troubleshooting

**Clients hard-disconnect with code `1006` instead of `4200`.**
The drain isn't completing — usually because the orchestrator is sending `SIGKILL` before grace expires. Bump `terminationGracePeriodSeconds` / `TimeoutStopSec` above `shutdown_grace_period_secs`.

**Clients are disconnected with code `4100` / `pusher_slow_client_disconnects_total` is climbing.**
Those clients fell more than `channel_capacity` messages behind on a channel, so the server closed them (SDKs reconnect with backoff) rather than silently drop messages. The Errors tab's `message_dropped` entries name the channel and how many messages were missed. Publish less often on that channel (batch or throttle updates), or raise `channel_capacity` if the bursts are short.

**Clients are disconnected with code `4009` and don't reconnect.**
Either `pusher:signin` failed (wrong secret in your user-auth endpoint, or `user_data` without a valid string `id`), or your backend called `terminateUserConnections` for that user.

**Subscribe fails with "Invalid channel name", or publish returns `400`.**
Channel names may only contain ASCII letters, digits and `_ - = @ , . ;` (as on hosted Pusher), and event names can't start with `pusher:` or `pusher_internal:`.

**Every client shows the same IP in the Connections tab (usually `127.0.0.1` or a Docker address).**
The server only trusts `X-Forwarded-For` / `X-Real-IP` from addresses in `trusted_proxies`. Add your reverse proxy's address (or its Docker network) there, and make sure the proxy sets those headers. Until then `max_connections_per_ip` treats all clients as one IP.

**`auth_failure` spikes in Errors tab.**
Client SDK is signing with the wrong app secret, or your auth backend is. The Errors tab shows the offending socket id; cross-reference with the **Connections** tab to see which client.

**Debug Console says "WebSocket closed (code=4004)".**
You hit `apps[].max_connections`. Raise it in the app's `apps.d/` file and reload, or drop existing connections. Code `4100` on connect means `max_connections_per_ip` or `max_total_connections` instead.

**Clients get close code `4001` or `4003` and stop reconnecting.**
`4001`: no app has the key the client uses (check `key` in the client and in `apps.d/`). `4003`: the app has `enabled: false`.

**`apps=0` in the startup log.**
Config didn't parse, or `apps.d/` is empty. Run `rust-socket check` to see the exact error. Common causes: `${ENV_VAR}` referenced but not exported; JSON typo in one `apps.d/*.json`; `CONFIG_PATH` pointing at a missing file; `apps.d/` next to the wrong config file.

**Admin endpoint returns `401` even though I set `X-Admin-Key`.**
Two cases. (1) You're using the global `admin.key` — check it matches `config.json` exactly. (2) You're using a per-app `viewer_key` — these only authorize `/dashboard/api/apps/{their own id}/*`, never `/overview`, `/config`, `/apps` (collection), or another app's namespace. That's by design.

**Old client code calls `POST/PATCH/DELETE /dashboard/api/apps` and gets `405`.**
The runtime mutation API has been removed. Apps are now declared in `apps.d/*.json` and changes are applied with `SIGHUP` or `auto_reload` (added/updated/removed are diffed and logged). `/dashboard/api/sign` and `/dashboard/api/publish` exist only with `admin.debug_console: true`; scripts should use the signed Pusher REST endpoints (`POST /apps/{id}/events`) instead.

**Changed a port / global rate-limit in `config.json` and `SIGHUP` didn't pick it up.**
By design. Only `apps.d/` (and inline `apps[]`) hot-reload. Global settings need a full restart. The reloader logs a `WARN` line when it detects a drifted global field — grep for `SIGHUP reload: global settings changed`.

**Publish to a valid channel returns `401 Unauthorized`.**
The app has a non-empty `channel_allow` and the channel name doesn't match any pattern. Either add the pattern or relax the allowlist. Check `/dashboard/api/apps/{id}` — the `channel_allow` value is in the redacted config card.

**Subscribe returns `"App channel cap reached"`.**
The app's `max_channels` is set and there are already that many distinct live channels. Either raise the cap or wait for an existing channel to go idle (vacated channels free a slot).

**`/health` returns 200 but no clients can connect.**
Check `apps[].enabled`, then check that the reverse proxy passes the `Upgrade` header through, then check `max_total_connections`.

**Dashboard shows "Disconnected" pill.**
The SSE stream lost its connection — usually a reverse-proxy `proxy_read_timeout` lower than 1 minute. Set it to 3 600 s.

## Roadmap

Things the project does **not** do today and may add later (in no particular order):

- **Scoped tokens per app** — replace `apps[].secret` with multiple `tokens[]`, each with its own scopes (`publish` / `subscribe` / `presence`), channel-pattern allowlist, expiry, and last-used timestamp. Today's `channel_allow` is a per-app allowlist; tokens would let one CI publisher and one browser subscriber on the same app each have a credential that can't impersonate the other.
- **Per-app egress / bandwidth quotas** — today there's per-app inbound rate (`rate_limit`), connection cap (`max_connections`), channel cap (`max_channels`), and per-source-IP cap (`max_connections_per_ip`); missing is per-app outbound bytes/s.
- **Presence checkpoint** to disk — restart-safe "who's online".
- **Native TLS** (`tls.enabled` is reserved; today TLS terminates at the reverse proxy)
- **Persistent message storage / replay** with `last-event-id` resume on reconnect
- **Kubernetes Operator + `PusherApp` CRD** — `kubectl apply -f myapp.yaml` materializes into the data plane's ConfigMap
- **Helm chart** for the data plane.
- **Built-in authentication backend** (today your backend decides who may join a channel or sign in, and signs it with the app secret)
- **User watchlists** (Pusher's online-status events for a user's watchlist) and **`subscription_count` events**: the two parts of the Pusher protocol not implemented yet.
- **SBOM + `cargo-audit` + `cargo-deny` in CI**, and **signed releases** (cosign / sigstore on binary + container).

PRs welcome for any of the above.

## Contributing

```bash
cargo fmt
cargo clippy --all-targets -- -D warnings
cargo test --release
```

CI runs all three on every push and PR. Open a PR against `main`.

## License

Dual-licensed under [Apache-2.0](LICENSE-APACHE) OR [MIT](LICENSE-MIT) — pick whichever suits your project.

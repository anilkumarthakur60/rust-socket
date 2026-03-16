# pusher-server

**A production-ready WebSocket server that speaks the Pusher protocol — written in Rust.**

Drop-in alternative to Laravel Reverb, Soketi, or Pusher Cloud. One single binary, embedded admin dashboard, in-process telemetry, ~25 MB Docker image.

**Multi-tenant by design.** Each application lives in its own `apps.d/*.json` file with its own credentials, limits, webhooks, and an optional per-app `viewer_key` that lets the owning team see only their app's dashboard. There is **no runtime mutation API** — apps are added, changed, or removed only by editing files (GitOps), never via the dashboard or any HTTP call.

[![CI](https://github.com/anilkumarthakur60/rust-socket/actions/workflows/ci.yml/badge.svg)](https://github.com/anilkumarthakur60/rust-socket/actions/workflows/ci.yml)
[![License: Apache-2.0 OR MIT](https://img.shields.io/badge/license-Apache--2.0%20OR%20MIT-blue.svg)](#license)

📘 **Full docs:** `npm --prefix docs run docs:dev` (VitePress site at `http://localhost:5173`).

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
- [Multi-node clustering](#multi-node-clustering)
- [Webhooks](#webhooks)
- [Graceful shutdown](#graceful-shutdown)
- [Architecture](#architecture)
- [Sizing guidance](#sizing-guidance)
- [Deploying on a Linux server](#deploying-on-a-linux-server)
- [Production deployment](#production-deployment)
- [Testing](#testing)
- [Troubleshooting](#troubleshooting)
- [Roadmap](#roadmap)
- [License](#license)

---

## What is this

`pusher-server` is a real-time messaging server. Clients connect over WebSocket, subscribe to channels, and receive broadcasts published from your backend over an HTTP REST API. The wire protocol is **Pusher** — meaning every existing Pusher-compatible client SDK (`pusher-js`, Laravel Echo, `pusher` for Node/Python/Ruby/Go/PHP, the iOS / Android SDKs, …) speaks to it without modification.

It exists because the popular self-hosted options (Soketi on Node.js, Reverb on PHP) work — but each WebSocket consumes 30–80 KB of memory plus a runtime, and neither ships with operational tooling out of the box. This server is one Rust binary doing the same job at ~10 KB per idle connection, with a built-in dashboard that means you don't need Grafana to see what's happening.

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
- Presence channels with member tracking, member-added / member-removed events, and a configurable cap.
- Client events (`client-*`) relayed across subscribers, gated by per-app `enable_client_messages`.
- Heartbeat: `pusher:ping` / `pusher:pong` with idle disconnect after `activity_timeout_secs`.
- Server-Sent Events (`/sse/{key}/{channel}`) as a one-way alternative to WebSocket for restrictive client networks.

**REST API — Pusher-compatible**

- Single publish at `POST /apps/{id}/events`.
- Batch publish at `POST /apps/{id}/batch_events`.
- Channel introspection at `GET /apps/{id}/channels` and `GET /apps/{id}/channels/{name}`.
- Channel auth endpoint at `POST /apps/{id}/auth` for the typical `pusher-js` flow where the browser asks your server to sign a private/presence subscribe.
- All requests are HMAC-SHA256 signed exactly the way Pusher's official server SDKs sign them.

**Admin dashboard** at `/dashboard`

- Single-page app embedded in the binary (Alpine.js + Chart.js). No separate frontend to deploy.
- **Overview** — live connections / channels / publish rate / delivery rate sparklines, error and rate-limit counters, webhook stats, capacity-event counters, top channels, process card with CPU / RSS / FD gauges.
- **Throughput** — per-app stacked area chart at 1-minute, 1-hour, or 24-hour resolutions.
- **Events** — live tail of the last 1 000 published events, filterable by app / channel.
- **Errors** — classified log of the last 500 errors (auth failures, rate limits, payload-too-large, app-cap, etc.) with a kind histogram.
- **Connections** — paginated list of every live socket with IP, age, app, subscribed channel count.
- **Apps** — fleet view of every configured application with live counts. Click an app to land on `/dashboard/apps/{id}`, a per-app page that scopes every panel (events, errors, channels, throughput, connections) to that one tenant. Read-only — apps are managed via `apps.d/`, not the dashboard.
- **Per-app viewer keys** — each app may declare a `viewer_key` in its config. Holders of that key can view *only* their app's dashboard (`/dashboard/apps/{id}/*`), never the fleet, other apps, or global config. Lets the team owning an app see their tenant without granting platform-admin access.

**In-process telemetry**

- Ring buffers retain the last 1 000 events / 500 errors with per-record metadata (timestamp, source, app, channel, kind).
- Rolling throughput windows: 1-second buckets for 60 s, 1-minute buckets for 60 m, 1-hour buckets for 24 h. ~250 KB of memory for 100 apps.
- Per-socket registry: `id`, app, IP, age, subscription count for every live connection.
- Process snapshot: CPU percent, RSS, file-descriptor count, refreshed once per second.
- Capacity events: counters for `connections_shed` and `webhook_queue_overflows` so you know when limits are biting.

**Prometheus** at `/metrics`

- All of the above plus cumulative counters: messages published, messages dropped, auth failures, rate-limit drops, webhook successes / failures.
- Per-app gauges for active connections and channels.

**Operational features**

- **Declarative apps (`apps.d/`)** — one JSON file per application. The directory is the source of truth; no HTTP endpoint can create, update, or delete an app.
- **`SIGHUP` hot reload** — re-reads `config.json` + `apps.d/` and applies the diff. Added apps come live; removed apps disappear from the registry (new traffic rejected, existing sockets keep running); changed apps update in place. Global settings (port, rate-limit default, redis, total cap) still need a restart; the reloader logs a warning if any of those drifted.
- **`pusher-server check`** — pre-deploy validator. Loads the same config the server would load, expands `${VAR}` references, runs duplicate-id / duplicate-key / empty-secret checks, prints the redacted effective config, exits non-zero on any error. Wire into CI so a broken config can't reach prod.
- **Per-app rate limits, channel caps, allowlists** — every app file can override the global rate-limit, cap distinct channels, and pin which channel names this app is allowed to publish or subscribe to (glob patterns). One noisy tenant can't starve quieter ones, and a stolen app secret can't be used to subscribe outside its agreed channel namespace.
- **Graceful shutdown** — `SIGTERM` triggers a coordinated drain. Clients receive `error(4200)` "please reconnect" so SDKs roll over to a healthy node automatically.
- **Load shedding** — process-wide `max_total_connections` cap with structured rejection logs and `503 Retry-After`.
- **Per-connection rate limiting** — token bucket on inbound frames, configurable per second.
- **Bounded message queues** — slow consumers are shed without backing up the broadcaster.
- **Webhook fan-out** — bounded queue + exponential-backoff retry (3 attempts) + overflow counter for HTTP webhook delivery on connect / disconnect / channel events.
- **Redis pub/sub adapter** for horizontal scaling. Any node can serve any client; broadcasts on Node A reach connections on Node N.
- **Single binary** — `cargo build --release` produces one ~12 MB executable. Distroless runtime image at ~25 MB total, runs as UID 65532, no shell, no package manager.
- **CI** — fmt, `clippy -D warnings`, an end-to-end integration test (real WebSocket round-trip with signed REST publish), and Linux + macOS release builds on every push.
- **k6 load test** ships in the repo (`scripts/loadtest.js`) — N concurrent subscribers + signed REST publishers + p99 latency assertion.

## How it compares

| | **pusher-server** | Soketi (Node) | Reverb (PHP) | Pusher Cloud |
|---|:---:|:---:|:---:|:---:|
| Open source | ✅ | ✅ | ✅ | ❌ |
| Self-hosted | ✅ | ✅ | ✅ | ❌ |
| Single binary, no runtime | ✅ | ❌ Node | ❌ PHP-FPM | n/a |
| Memory per idle conn (approx) | **~10 KB** | ~30 KB | ~80 KB | n/a |
| Embedded admin dashboard | ✅ | ❌ | ❌ | ✅ |
| In-browser Debug Console | ✅ | ❌ | ❌ | ✅ |
| Live event tail | ✅ | ❌ | ❌ | ✅ |
| Prometheus `/metrics` | ✅ | partial | partial | n/a |
| Webhook retry + DLQ counter | ✅ | ❌ | ❌ | ✅ |
| Graceful drain on `SIGTERM` | ✅ | ❌ | partial | n/a |
| Redis pub/sub multi-node | ✅ | ✅ | ✅ | n/a |
| Declarative apps (GitOps, no runtime mutation) | ✅ | ❌ | ❌ | ❌ |
| Per-app dashboard URL + viewer key | ✅ | ❌ | ❌ | partial |
| Distroless container | ~25 MB | ~150 MB | ~250 MB | n/a |

## Security model

Three personas, three trust levels — declarative, all the way down.

| Persona | Manages via | Can see |
|---|---|---|
| **Platform operator** (you) | GitOps: `config.json` + `apps.d/*.json`, env vars, secret backends | Every app, global config (redacted), every metric |
| **App owner** (team using one app) | Files a PR — never the dashboard | Only their own app's dashboard (`/dashboard/apps/{id}`) via the per-app `viewer_key` |
| **End client** (browser / server SDK) | The Pusher protocol | Only channels they're HMAC-authorized for |

What this means in practice:

- **No runtime mutation.** There is no `POST/PATCH/DELETE` on apps, no `/sign`, no `/publish` admin shortcut. Apps come from files; changes need a deploy. This is intentional — a leaked admin key can read, but cannot reshape the system.
- **Two key tiers.** `admin.key` (full read) and per-app `viewer_key` (single-tenant read). Both compared in constant time. The middleware refuses a `viewer_key` on any path that isn't `/dashboard/api/apps/{its own id}/*`.
- **Secrets stay out of disk.** Every secret-bearing field accepts `${VAR}` indirection: `admin.key`, `apps[].secret`, `apps[].viewer_key`, `webhooks[].secret`. The validator resolves these and the dashboard never returns the raw value — `GET /dashboard/api/config` and `GET /dashboard/api/apps/{id}` return a redacted view with `"***"` in their place.
- **Pre-deploy validation.** `pusher-server check` exits non-zero on any error (duplicate id, duplicate key, empty secret, missing env var). Wire it into CI; a broken config never starts a real server.
- **Audit trail = git history.** Every app change is one commit. There is no "drift" between what's running and what's checked in, because the only way to change what's running is to change what's checked in.

What this does **not** cover (yet): scoped tokens per consumer (one CI key vs one browser key with different patterns), automatic config reload on file change (today: process restart), mTLS between nodes, structured audit log to an external sink. See [Roadmap](#roadmap).

## Quick start

Get from clone to live dashboard in under a minute:

```bash
git clone https://github.com/anilkumarthakur60/rust-socket.git
cd rust-socket
ADMIN_KEY="$(openssl rand -hex 24)" cargo run --release
```

Open `http://localhost:6001/dashboard`, paste the `ADMIN_KEY` you generated, and you're operating. Then click **Debug Console**, connect, subscribe to a channel, and publish a test event.

The bundled `config.json` ships with one demo app (`app-1` / `app-key-1` / `app-secret-1`) so you can connect a client immediately.

## Installation

### Option A — From source

Requires [Rust 1.80+](https://rustup.rs/).

```bash
git clone https://github.com/anilkumarthakur60/rust-socket.git
cd rust-socket
cargo build --release
./target/release/pusher-server
```

The release build links with LTO, single codegen unit, and `panic=abort`, so the first build takes ~30 s. Subsequent builds are incremental.

### Option B — Docker

```bash
docker build -t pusher-server:0.5.0 .
docker run --rm -p 6001:6001 \
  -e APP_ID=my-app \
  -e APP_KEY=my-app-key \
  -e APP_SECRET=my-app-secret \
  -e ADMIN_KEY="$(openssl rand -hex 24)" \
  pusher-server:0.5.0
```

The Dockerfile is a 3-stage build (chef → planner → builder → distroless runtime) with dependency caching. Final image is `gcr.io/distroless/cc-debian12:nonroot` — no shell, no package manager, runs as UID 65532.

For real deployments, mount a config file:

```bash
docker run --rm -p 6001:6001 \
  -v "$(pwd)/config.json:/app/config.json:ro" \
  -e CONFIG_PATH=/app/config.json \
  -e ADMIN_KEY="$(openssl rand -hex 24)" \
  pusher-server:0.5.0
```

### Option C — Docker Compose (with Redis)

```yaml
services:
  pusher-server:
    build: .
    ports: ["6001:6001"]
    environment:
      RUST_LOG: info
      ADMIN_KEY: ${ADMIN_KEY}
    volumes:
      - ./config.json:/app/config.json:ro
    depends_on:
      redis: { condition: service_healthy }
    restart: unless-stopped

  redis:
    image: redis:7-alpine
    command: redis-server --save "" --appendonly no
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5
    restart: unless-stopped
```

```bash
ADMIN_KEY="$(openssl rand -hex 24)" docker compose up -d
```

## Configuration

The server reads two layers:

1. **`config.json`** — global settings only (host, port, redis, rate limits, admin key, etc.). Path comes from `CONFIG_PATH` or defaults to `./config.json`. Alternative: set the whole thing as inline JSON in `PUSHER_CONFIG`.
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

  "redis": {
    "enabled": false,
    "url": "redis://localhost:6379",
    "channel": "pusher:broadcast"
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
| `apps[].max_connections` | `10000` | Per-app cap. New upgrades past this return 4004 |
| `apps[].enable_client_messages` | `true` | Allow `client-*` events to be relayed between subscribers |
| `apps[].enabled` | `true` | Soft kill switch — toggle off to refuse new traffic |
| `apps[].viewer_key` | `null` | Optional read-only dashboard key, scoped to `/dashboard/apps/{id}`. Supports `${ENV_VAR}`. |
| `apps[].rate_limit` | inherits global | Per-app override of inbound msg/s budget |
| `apps[].max_channels` | `0` (unlimited) | Per-app cap on distinct live channels |
| `apps[].channel_allow` | `[]` (any) | Glob allowlist of channel names this app may publish/subscribe |
| `apps[].max_presence_members` | inherits global | Per-app presence-channel member cap |
| `apps[].webhooks` | `[]` | HTTP endpoints to POST app events to. `webhooks[].secret` overrides `app.secret` for HMAC signing this hook (lets you rotate a receiver's signing key without rotating the whole app). Supports `${ENV_VAR}`. |
| `admin.enabled` | `true` | Mount `/dashboard` and `/dashboard/api/*` |
| `admin.key` | — | Required for every admin endpoint, compared in constant time |
| `redis.enabled` | `false` | Multi-node fan-out via Redis pub/sub |
| `rate_limit.max_messages_per_second` | `200` | Per-connection inbound token-bucket rate |
| `channel_capacity` | `256` | `tokio::broadcast` slots per channel — raise for very chatty channels |
| `client_message_buffer` | `64` | Per-socket outbound mpsc queue depth — raise to absorb bursts, lower to fail fast |
| `activity_timeout_secs` | `120` | Idle disconnect after this many seconds without a frame |
| `max_event_payload_kb` | `100` | Reject inbound frames larger than this |
| `max_presence_members` | `100` | Per-channel cap on presence members |
| `max_total_connections` | `0` (off) | Process-wide cap. **Set in production.** |
| `shutdown_grace_period_secs` | `30` | How long the drain waits before forcing exit |

## Per-application configuration

Each application lives in its own JSON file under `apps.d/` (next to `config.json`, or wherever `apps_dir` points). One file per app means one PR per change, CODEOWNERS-routable reviews, and isolated parse-error blast radius.

```
/etc/pusher-server/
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
sudo systemctl reload pusher-server   # or: kill -HUP $(pidof pusher-server)
```

The reloader re-reads `config.json` + `apps.d/` and applies a diff:

```
INFO SIGHUP reload applied added=["new-app"] removed=["old-app"] updated=["github-app"]
```

- **Added** apps come live on the next connection / publish.
- **Removed** apps disappear from the registry — new traffic gets `AppNotFound`, and every live socket for that tenant receives a Pusher 4200 reconnect frame and closes cleanly. Other apps' sockets are untouched (per-app drain channel; see `tests/protocol.rs::per_app_drain_on_removal_sends_4200`).
- **Updated** apps take effect on the next operation — a `max_connections` raise lets the next upgrade through, an `enable_client_messages: false` denies the next `client-*` frame.
- Global settings (`port`, `rate_limit` defaults, `max_total_connections`, `shutdown_grace_period_secs`, redis settings) **do not** hot-reload; the reloader logs a loud `WARN` when those drift on disk so you know a restart is required.

### Per-app dashboard

- `https://dashboard.example.com/dashboard/apps/github-app` — single page for one application. Header counts, redacted config card, throughput, top channels, connections, events tail, errors, webhooks, health.
- Accepts either the global `admin.key` or that app's `viewer_key`. The middleware rejects a `viewer_key` on any path that isn't `/dashboard/api/apps/{its own id}/*`, so giving an app's team their `viewer_key` does not leak any other tenant's data.
- All endpoints under `/dashboard/api/apps/{id}/*` are listed in the [Admin API reference](#admin-api-reference).

### Constraints and validation

The loader enforces these at startup (and inside `pusher-server check`):

- `id`, `key`, `secret` must be non-empty.
- `id` must be unique across all files (and any inline `apps[]`).
- `key` must be unique across all apps — duplicate keys would silently route the wrong tenant.
- `${VAR}` references must resolve to a set env var; missing env is a hard error.
- Files in `apps.d/` must be valid JSON. A parse error in one file fails the whole load (loud failure beats partial silence).

When the same `id` appears both inline in `config.json` and in `apps.d/`, the file wins. Apps inside `apps.d/` cannot duplicate each other.

## CLI subcommands

```bash
pusher-server [serve]    # default — run the WebSocket server
pusher-server check      # load + validate config and apps.d/, print redacted effective config, exit
pusher-server version    # print version
pusher-server help       # this help
```

`check` is the one to wire into CI. It runs the same loader the server uses, expands env, runs every validation, prints the effective redacted config to stdout, and exits non-zero on any error. A bad config never reaches a running process.

```bash
$ ADMIN_KEY=$(openssl rand -hex 24) CONFIG_PATH=/etc/pusher-server/config.json \
    pusher-server check
{ "host": "0.0.0.0", "admin": { "key": "***" }, "apps": [ ... "secret": "***" ... ] }
ok — 3 app(s) loaded, admin key set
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

For private/presence channels, the standard Pusher flow is:

1. `pusher-js` calls your app's auth endpoint (e.g. `POST /broadcasting/auth` in Laravel).
2. Your endpoint authorizes the user, then asks `pusher-server` to sign:
   ```
   POST /apps/{id}/auth
   { "socket_id": "...", "channel_name": "private-x" }
   → { "auth": "key:hexsig" }
   ```
3. The signed token goes back to the browser, which sends `pusher:subscribe`.

The Debug Console short-circuits this for development by signing server-side directly via `/dashboard/api/sign` (admin-authenticated).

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

For long-term retention and multi-node aggregation, point Prometheus at `/metrics` and query via Grafana.

::: warning
The admin API is gated by `admin.key` (global) and optional per-app `viewer_key`s (single-tenant). Both are constant-time compared. If your network perimeter is untrusted, run the dashboard behind your own SSO gateway or set `admin.enabled: false` and use Prometheus exclusively. Even so, the API is read-only — there is no mutation endpoint a stolen key could use to reshape the system.
:::

## REST API reference

All client-facing REST endpoints require Pusher-style HMAC auth. Use any official server SDK.

| Method | Path | Purpose |
|---|---|---|
| `GET`  | `/app/{key}` | WebSocket upgrade |
| `GET`  | `/sse/{key}/{channel}` | Server-Sent Events alternative |
| `POST` | `/apps/{id}/events` | Publish a single event |
| `POST` | `/apps/{id}/batch_events` | Publish a batch of events (up to `max_event_channels_at_once`) |
| `GET`  | `/apps/{id}/channels` | List active channels |
| `GET`  | `/apps/{id}/channels/{name}` | Channel introspection (subscriber count, presence members) |
| `POST` | `/apps/{id}/auth` | HMAC-sign a channel auth token (used by `pusher-js`) |

Public, unauthenticated endpoints:

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/health`  | `{"status":"ok"}` for liveness probes |
| `GET` | `/stats`   | Per-app connection / channel counts (JSON) |
| `GET` | `/metrics` | Prometheus text format |

## Admin API reference

Every dashboard view is a thin wrapper around a JSON endpoint. **All endpoints are `GET` and read-only — there is no runtime mutation API.** Authentication via `X-Admin-Key: <key>` (or `?key=...` for SSE, since `EventSource` can't set headers).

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
| `pusher_messages_published_total`     | counter | REST publishes accepted |
| `pusher_messages_delivered_total`     | counter | Frames sent to subscribers (fan-out) |
| `pusher_messages_dropped_total`       | counter | Slow consumers shed |
| `pusher_auth_failures_total`          | counter | HMAC mismatches on private/presence subscribe |
| `pusher_rate_limit_drops_total`       | counter | Per-connection rate limiter rejections |
| `pusher_connections_shed_total`       | counter | Upgrades refused at capacity |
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

- alert: PusherUnexpectedlyEmpty
  expr: pusher_connections_active == 0
  for: 15m
```

## Multi-node clustering

Run more than one node by enabling the Redis pub/sub adapter:

```json
{
  "redis": {
    "enabled": true,
    "url":     "redis://redis-internal:6379",
    "channel": "pusher:broadcast"
  }
}
```

Without Redis, a publish to Node A only reaches sockets connected to Node A — broadcasts to sockets on Node B silently never arrive. **Multi-node deployments must enable Redis.**

The adapter only uses pub/sub — nothing is persisted, so any Redis with pub/sub support is enough (`cache.t3.micro` on AWS is plenty). Sticky sessions are *not* required: a client can disconnect from Node A, reconnect to Node C, and miss nothing.

## Webhooks

Per-app webhooks fire on app events:

| Event | When |
|---|---|
| `channel_occupied`  | First subscriber joins a channel |
| `channel_vacated`   | Last subscriber leaves |
| `member_added`      | Presence channel: a member joins |
| `member_removed`    | Presence channel: a member leaves |
| `client_event`      | A `client-*` event is published |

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
- Bounded queue per node. If your receiver is slow and the queue fills, jobs are dropped and `pusher_webhook_queue_overflows_total` increments.
- 3 retries with exponential backoff on non-2xx responses.

## Graceful shutdown

On `SIGTERM` (sent by Kubernetes, Docker, systemd):

1. Every connected WebSocket receives a `pusher:error(4200)` "please reconnect" frame so SDKs roll over to a healthy node.
2. The HTTP listener stops accepting new connections; new upgrade attempts return `503 Retry-After: 1`.
3. Each connection's writer drains its outbound queue and emits a clean WebSocket close.
4. After `shutdown_grace_period_secs` (default 30) the process exits even if some sockets haven't closed.

For Kubernetes, set `terminationGracePeriodSeconds` *higher* than `shutdown_grace_period_secs` so the kubelet waits for the drain instead of `SIGKILL`-ing mid-flight:

```yaml
spec:
  terminationGracePeriodSeconds: 45  # > shutdown_grace_period_secs
```

For systemd, `TimeoutStopSec=` should also exceed it.

## Architecture

```
src/
  main.rs                   — entry point
  server.rs                 — Tokio runtime, signal-driven graceful shutdown
  lib.rs                    — public surface for integration tests
  config.rs                 — JSON / env config + ${ENV_VAR} expansion
  crypto.rs                 — HMAC-SHA256 sign / verify (constant-time)
  error.rs                  — typed errors → HTTP responses
  metrics.rs                — Prometheus counters / gauges / histograms
  rate_limiter.rs           — per-connection token bucket
  app/                      — multi-app registry (DashMap, 1024 shards)
  channel/                  — pub/sub, presence state, broadcast fan-out
  connection/               — actor + writer bridge + per-socket tracker
  protocol/                 — Pusher wire types (inbound / outbound / shared)
  pubsub/                   — Redis adapter + webhook delivery worker
  observability/            — recorder ring buffers, throughput sampler,
                              process snapshot (CPU/RSS/FDs), socket registry
  router/
    ws.rs                   — WebSocket upgrade
    sse.rs                  — Server-Sent Events alternative
    events.rs               — REST broadcast (single + batch)
    channels.rs             — channel listing + introspection
    auth.rs                 — private/presence channel auth
    admin.rs                — /dashboard + /dashboard/api/*
    observability.rs        — /metrics + /stats + /health
    state.rs                — shared AppState
tests/
  protocol.rs               — end-to-end Pusher round-trip integration test
scripts/
  loadtest.js               — k6 WebSocket subscribers + signed REST publishers
docs/                       — VitePress documentation site (npm run docs:dev)
Dockerfile                  — 3-stage multi-stage, distroless runtime
.github/workflows/ci.yml    — fmt + clippy + test + Linux/macOS build matrix
```

**Hot loops:**

- Broadcast fan-out uses `tokio::broadcast::Sender::send` with `Arc<str>` payloads — receivers clone an `Arc`, not a `String`.
- Per-connection mpsc queues keep slow consumers from blocking the broadcaster.
- App and channel registries are `DashMap` with 1 024 shards — minimum lock contention at high concurrency.
- The runtime uses the **mimalloc** allocator (faster small allocations and lower fragmentation than glibc malloc on many WebSocket workloads).

## Sizing guidance

| Concurrent connections | Suggested instance |
|---|---|
| 1 k     | 1 vCPU / 512 MB / 4 k file descriptors |
| 10 k    | 2 vCPU / 1 GB / 32 k file descriptors |
| 100 k   | 4 vCPU / 4 GB / 200 k file descriptors |
| 1 M     | 8 vCPU / 16 GB / 1.1 M file descriptors (raise `LimitNOFILE`) |

Numbers assume idle-leaning traffic with low publish rate. Adjust upward for high publish-per-channel workloads. Bench with `scripts/loadtest.js` against your actual workload — published headline numbers belong in *your* README.

## Deploying on a Linux server

Step-by-step guide for Ubuntu / Debian VPS. Covers binary install, systemd service, and Nginx reverse proxy with TLS.

### 1. Build the binary (on your local machine)

```bash
# Install Rust if you haven't
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source ~/.cargo/env

cd /path/to/pusher-server
cargo build --release
# Binary is at: target/release/pusher-server
```

If your server runs Linux x86-64 and your local machine is macOS, cross-compile:

```bash
rustup target add x86_64-unknown-linux-musl
brew install filosottile/musl-cross/musl-cross   # macOS cross-linker
CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=x86_64-linux-musl-gcc \
  cargo build --release --target x86_64-unknown-linux-musl
# Binary: target/x86_64-unknown-linux-musl/release/pusher-server
```

### 2. Upload the binary and config to the server

```bash
# Copy binary
scp target/release/pusher-server user@your-server:/tmp/pusher-server

# On the server: install it
ssh user@your-server
sudo mv /tmp/pusher-server /usr/local/bin/pusher-server
sudo chmod +x /usr/local/bin/pusher-server
```

### 3. Create a dedicated system user

```bash
sudo useradd --system --no-create-home --shell /usr/sbin/nologin pusher
```

### 4. Create the config directory and config file

```bash
sudo mkdir -p /etc/pusher-server
sudo nano /etc/pusher-server/config.json
```

Paste your global config (replace values with your own):

```json
{
  "host": "127.0.0.1",
  "port": 6001,
  "admin": {
    "enabled": true,
    "key": "${ADMIN_KEY}"
  },
  "redis": { "enabled": false },
  "rate_limit": {
    "enabled": true,
    "max_messages_per_second": 200
  },
  "tls": { "enabled": false },
  "max_total_connections": 10000,
  "shutdown_grace_period_secs": 30
}
```

Then create one file per application under `apps.d/`:

```bash
sudo mkdir -p /etc/pusher-server/apps.d
sudo nano /etc/pusher-server/apps.d/e-learning.json
```

```json
{
  "id": "e-learning",
  "key": "e-learning-key",
  "secret": "${E_LEARNING_SECRET}",
  "name": "E-Learning",
  "max_connections": 10000,
  "enable_client_messages": true,
  "enabled": true,
  "viewer_key": "${E_LEARNING_VIEWER_KEY}",
  "webhooks": []
}
```

Validate before running:

```bash
ADMIN_KEY=... E_LEARNING_SECRET=... E_LEARNING_VIEWER_KEY=... \
  CONFIG_PATH=/etc/pusher-server/config.json \
  /usr/local/bin/pusher-server check
```

> **Note:** Bind to `127.0.0.1` (not `0.0.0.0`) so only Nginx can reach port 6001 — never expose it directly to the internet.

Set permissions:

```bash
sudo chown -R pusher:pusher /etc/pusher-server
sudo chmod 750 /etc/pusher-server
sudo chmod 640 /etc/pusher-server/config.json
```

### 5. Create the systemd service

```bash
sudo nano /etc/systemd/system/pusher-server.service
```

```ini
[Unit]
Description=Pusher-compatible WebSocket server
After=network.target
Wants=network.target

[Service]
Type=simple
User=pusher
Group=pusher
ExecStart=/usr/local/bin/pusher-server
Restart=always
RestartSec=5

# Config
Environment=CONFIG_PATH=/etc/pusher-server/config.json
Environment=RUST_LOG=info

# Secrets — set your own values here (never commit these)
Environment=ADMIN_KEY=change-me-use-openssl-rand-hex-32

# File descriptor limit for many concurrent WebSocket connections
LimitNOFILE=65536

# Hardening
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/var/log

StandardOutput=journal
StandardError=journal
SyslogIdentifier=pusher-server

[Install]
WantedBy=multi-user.target
```

Enable and start:

```bash
sudo systemctl daemon-reload
sudo systemctl enable pusher-server
sudo systemctl start pusher-server

# Check it's running
sudo systemctl status pusher-server
sudo journalctl -u pusher-server -f   # live logs
```

### 6. OS tuning (required for > 1 000 connections)

```bash
# Increase open file limit system-wide
echo "pusher  soft  nofile  65536" | sudo tee -a /etc/security/limits.conf
echo "pusher  hard  nofile  65536" | sudo tee -a /etc/security/limits.conf

# TCP tuning
sudo sysctl -w net.core.somaxconn=8192
sudo sysctl -w net.ipv4.tcp_max_syn_backlog=8192
sudo sysctl -w net.ipv4.ip_local_port_range="1024 65535"

# Persist across reboots
echo "net.core.somaxconn=8192" | sudo tee -a /etc/sysctl.conf
echo "net.ipv4.tcp_max_syn_backlog=8192" | sudo tee -a /etc/sysctl.conf
```

### 7. Nginx reverse proxy

Install Nginx if not already installed:

```bash
sudo apt update && sudo apt install -y nginx
```

Create the site config:

```bash
sudo nano /etc/nginx/sites-available/pusher-server
```

```nginx
map $http_upgrade $connection_upgrade {
    default upgrade;
    ''      close;
}

server {
    listen 80;
    server_name ws.your-domain.com;

    # Redirect HTTP → HTTPS (uncomment after adding TLS below)
    # return 301 https://$host$request_uri;

    location / {
        proxy_pass         http://127.0.0.1:6001;
        proxy_http_version 1.1;

        # WebSocket upgrade headers
        proxy_set_header Upgrade    $http_upgrade;
        proxy_set_header Connection $connection_upgrade;

        proxy_set_header Host              $host;
        proxy_set_header X-Real-IP         $remote_addr;
        proxy_set_header X-Forwarded-For   $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto $scheme;

        # Keep WebSocket connections alive (3 600 s = 1 hour)
        proxy_read_timeout  3600s;
        proxy_send_timeout  3600s;
        proxy_connect_timeout 10s;
    }
}
```

Enable and reload:

```bash
sudo ln -s /etc/nginx/sites-available/pusher-server /etc/nginx/sites-enabled/
sudo nginx -t      # test config
sudo systemctl reload nginx
```

### 8. TLS with Let's Encrypt (HTTPS / WSS)

```bash
sudo apt install -y certbot python3-certbot-nginx
sudo certbot --nginx -d ws.your-domain.com
```

Certbot will auto-edit your Nginx config to add TLS. After that, update your Nginx config to have a long `proxy_read_timeout` under the `listen 443 ssl` block — Certbot doesn't add it automatically.

Then update your app credentials to use `wss://`:

- **Laravel `.env`**: `PUSHER_SCHEME=https`, `PUSHER_PORT=443`, `PUSHER_HOST=ws.your-domain.com`
- **Quasar `.env`**: `VITE_PUSHER_SCHEME=https`, `VITE_PUSHER_PORT=443`, `VITE_PUSHER_HOST=ws.your-domain.com`
- **`echo.ts`**: `forceTLS` will automatically be `true` when scheme is `https`

### 9. Manage the service

```bash
# Start / stop / restart
sudo systemctl start   pusher-server
sudo systemctl stop    pusher-server
sudo systemctl restart pusher-server

# View live logs
sudo journalctl -u pusher-server -f

# View last 100 lines
sudo journalctl -u pusher-server -n 100

# Check health
curl http://127.0.0.1:6001/health
# → {"status":"ok"}

# Admin dashboard (via SSH tunnel if port not exposed)
ssh -L 6001:127.0.0.1:6001 user@your-server
# Then open http://localhost:6001/dashboard in your browser
```

### 10. Updating the binary

```bash
# Build new binary locally
cargo build --release

# Upload
scp target/release/pusher-server user@your-server:/tmp/pusher-server

# On server: swap binary with zero-downtime restart
ssh user@your-server
sudo systemctl stop pusher-server
sudo mv /tmp/pusher-server /usr/local/bin/pusher-server
sudo chmod +x /usr/local/bin/pusher-server
sudo systemctl start pusher-server
sudo systemctl status pusher-server
```

Clients receive a `pusher:error(4200)` reconnect signal during the stop, so SDKs reconnect automatically within seconds.

---

## Production deployment

A short, opinionated checklist:

1. **Configuration audit** — confirm what the server actually loaded. Watch the startup log for `apps=N`, `worker_threads`, `redis_enabled`, `global_cap`, `grace_secs`. If `apps=0`, your config didn't parse.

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

5. **Multi-node** — turn on Redis if running more than one instance.

6. **Load test** — run `scripts/loadtest.js` against your environment. The script asserts `frame_latency_ms p(99) < 250 ms` and exits non-zero if breached.

7. **Graceful shutdown verification** — `kill -TERM <pid>`. Logs should show `Shutdown signalled… drain window elapsed… server stopped`. Clients should see Pusher `error(4200)` followed by a clean close, not raw 1006.

8. **Integration test in CI/CD** — `cargo test --release` boots the router on an ephemeral port, opens a real WebSocket, signs a REST call, asserts the broadcast round-trips. Wire it into your deploy pipeline.

9. **SDK compatibility check** — manually verify `pusher-js`, Laravel Echo, your server-side SDK before going live.

10. **Audit-log retention** — the in-process recorder is capped (last 500 errors / 1 000 events). For compliance retention, tail `RUST_LOG=info` JSON to your log aggregator (Loki, Datadog, CloudWatch).

## Testing

### Unit + integration

```bash
cargo test --release
```

Includes `tests/protocol.rs` — boots the router on an ephemeral port, opens a real WebSocket via `tokio-tungstenite`, exchanges a real signed REST broadcast, asserts the frame round-trips intact. Total runtime ~270 ms. Wire this into your deploy pipeline.

### Lint and format

```bash
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

Both run in CI on every push. Clippy is treated as errors, not warnings.

### Load test (k6)

```bash
# Baseline
APP_ID=my-app APP_KEY=my-app-key APP_SECRET=my-app-secret \
  k6 run --duration 60s scripts/loadtest.js

# Heavier
APP_ID=my-app APP_KEY=my-app-key APP_SECRET=my-app-secret \
  k6 run -e SUBS=10000 -e PUB_RATE=20 --duration 120s scripts/loadtest.js
```

Watch the dashboard's **Connections** tab climb to your `SUBS` count and **Throughput** tab show the publish rate.

## Troubleshooting

**Clients hard-disconnect with code `1006` instead of `4200`.**
The drain isn't completing — usually because the orchestrator is sending `SIGKILL` before grace expires. Bump `terminationGracePeriodSeconds` / `TimeoutStopSec` above `shutdown_grace_period_secs`.

**`pusher_messages_dropped_total` is climbing.**
A consumer's outbound mpsc filled. Either the client is genuinely too slow (check the **Connections** tab for one stuck socket) or `client_message_buffer` is too low for your burstiness.

**`auth_failure` spikes in Errors tab.**
Client SDK is signing with the wrong app secret, or your auth backend is. The Errors tab shows the offending socket id; cross-reference with the **Connections** tab to see which client.

**Broadcast on Node A doesn't reach a subscriber on Node B.**
You don't have Redis enabled. Multi-node requires `redis.enabled: true`.

**Debug Console says "WebSocket closed (code=4004)".**
You hit `apps[].max_connections`. Either raise it in Settings or drop existing connections.

**`apps=0` in the startup log.**
Config didn't parse, or `apps.d/` is empty. Run `pusher-server check` to see the exact error. Common causes: `${ENV_VAR}` referenced but not exported; JSON typo in one `apps.d/*.json`; `CONFIG_PATH` pointing at a missing file; `apps.d/` next to the wrong config file.

**Admin endpoint returns `401` even though I set `X-Admin-Key`.**
Two cases. (1) You're using the global `admin.key` — check it matches `config.json` exactly. (2) You're using a per-app `viewer_key` — these only authorize `/dashboard/api/apps/{their own id}/*`, never `/overview`, `/config`, `/apps` (collection), or another app's namespace. That's by design.

**Old client code calls `POST/PATCH/DELETE /dashboard/api/apps` and gets `405`.**
The runtime mutation API has been removed. Apps are now declared in `apps.d/*.json` and changes are applied with `SIGHUP` (added/updated/removed are diffed and logged). Migrate any scripts that called `/sign` or `/publish` to the public Pusher REST endpoints (`POST /apps/{id}/auth`, `POST /apps/{id}/events`).

**Changed a port / global rate-limit / Redis URL in `config.json` and `SIGHUP` didn't pick it up.**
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
- **`inotify` watch on `apps.d/`** — pick up file changes without an explicit `SIGHUP`. Today: `kill -HUP <pid>` (or `systemctl reload`).
- **NATS adapter** alongside Redis — subject-filtered fan-out so each node only receives messages for channels it has subscribers on; no SPOF.
- **Per-app egress / bandwidth quotas** — today there's per-app inbound rate (`rate_limit`), connection cap (`max_connections`), and channel cap (`max_channels`); missing is per-app outbound bytes/s and presence-member cap.
- **Presence checkpoint** to NATS KV / Redis — restart-safe "who's online".
- **Audit log to structured JSON** — every connect / subscribe / publish / disconnect / admin-read with `app_id`, `socket_id`, IP — for ingestion into Loki / Datadog / CloudWatch.
- **Native TLS** (`tls.enabled` is reserved; today TLS terminates at the reverse proxy)
- **Persistent message storage / replay** with `last-event-id` resume on reconnect
- **Kubernetes Operator + `PusherApp` CRD** — `kubectl apply -f myapp.yaml` materializes into the data plane's ConfigMap
- **Built-in authentication backend** (currently bring-your-own via the `/apps/{id}/auth` endpoint)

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

# Introduction

**pusher-server** is a high-performance, production-ready WebSocket server that speaks the [Pusher protocol](https://pusher.com/docs/channels/library_auth_reference/pusher-websockets-protocol). It is a drop-in self-hosted replacement for:

- [Laravel Reverb](https://reverb.laravel.com/)
- [Soketi](https://soketi.app/)
- [Pusher Channels](https://pusher.com/channels) (hosted)

It is written entirely in Rust on Tokio + Axum and ships as a single 4.9 MB stripped binary. The architecture is designed to handle **1 million concurrent WebSocket connections on a single node** — the design assumptions (1024-shard DashMap routing, atomic counters, lock-free channel registration, mimalloc) all support that target. Production users with that scale should still load-test on their own hardware before counting on it.

## What sets it apart

| | pusher-server | Soketi (Node.js) | Laravel Reverb (PHP) |
|---|:---:|:---:|:---:|
| Language                       | Rust    | Node.js | PHP    |
| Memory per idle connection     | ~10 KB  | ~25 KB  | ~50 KB |
| Stripped binary size           | 4.9 MB  | n/a     | n/a    |
| Built-in admin dashboard       | ✅      | partial | ❌     |
| In-browser Debug Console       | ✅      | ❌      | ❌     |
| Pulse-style event tail         | ✅      | ❌      | ❌     |
| Pulse-style error classifier   | ✅      | ❌      | ❌     |
| Hot-reload of tenants          | ✅      | partial | ❌     |
| Prometheus metrics             | ✅      | ✅      | partial |
| Structured JSON logs           | ✅      | partial | ❌     |
| Redis horizontal-scale adapter | ✅      | ✅      | ✅     |
| Zero-copy `Arc<str>` broadcast | ✅      | ❌      | ❌     |
| WebSocket-aware graceful shutdown | ✅   | ❌      | ❌     |

## Core concepts

### Apps (multi-tenancy)

A single server instance hosts **multiple apps**. Each app has its own `id`, `key`, and `secret`. Client SDKs connect using the `key`; REST API calls authenticate using the `id` and `secret`. Apps can be added, edited, or removed at runtime via the dashboard API — no restart required.

### Channels

There are four channel types:

| Prefix                | Type              | Auth required |
|-----------------------|-------------------|:---:|
| *(none)*              | Public            | No  |
| `private-`            | Private           | Yes |
| `private-encrypted-`  | Private encrypted | Yes |
| `presence-`           | Presence          | Yes |

### WebSocket connections

Every WebSocket connection is an isolated **`ConnectionActor`**. It owns its subscriptions, heartbeat, rate limiter, and write buffer. Connections are completely independent — no global lock is held on the broadcast hot path; routing through the channel manager goes through one of 1024 DashMap shards, and per-connection backpressure is a bounded `tokio::mpsc`.

### Broadcast pipeline

```
REST API call
      │
      ▼
 ChannelManager.publish()           Arc<str> — one allocation, refcounted
      │
      ▼
 broadcast::Sender<ChannelMessage>  Tokio broadcast ring buffer per channel
      │
      ├── bridge task (socket A) ──► personal mpsc ─► writer ─► WS frame
      ├── bridge task (socket B) ──► personal mpsc ─► writer ─► WS frame
      └── bridge task (socket C) ──► personal mpsc ─► writer ─► WS frame
```

One bridge task per `(connection, channel)` pair. Bridges use `try_send` so a slow client never stalls fan-out — its messages are dropped and counted in `pusher_messages_dropped_total`.

### Operational telemetry

The server keeps Pulse-style ring buffers in-process: the last 1 000 events, the last 500 errors classified by kind (`auth_failure`, `rate_limit`, `payload_too_large`, `webhook_failed`, …), per-channel activity counters, a per-socket connection registry, and rolling 60×1s / 60×1m / 24×1h throughput buckets sampled by a 1 Hz background task. The admin dashboard surfaces all of it.

## Architecture overview

```
src/
├── lib.rs                Library entry (used by both bin and tests/)
├── main.rs               Runtime bootstrap (mimalloc, Tokio, signals)
├── server.rs             Router + state assembly, sampler spawn
├── config.rs             Config loading (file / env / inline JSON, ${VAR} indirection)
├── crypto.rs             HMAC-SHA256 signing, constant-time verification
├── error.rs              Typed AppError → HTTP responses
├── metrics.rs            Prometheus counters and gauges
├── rate_limiter.rs       Per-connection GCRA rate limiter (governor)
│
├── protocol/
│   ├── inbound.rs        ClientEvent, SubscribeData
│   ├── outbound.rs       ServerEvent constructors + to_arc_str()
│   └── types.rs          ChannelMessage, ChannelType, PresenceMember
│
├── app/
│   └── registry.rs       AppRegistry — dual-indexed DashMap, hot-reload
│
├── channel/
│   └── manager.rs        ChannelManager — 1024-shard, top_channels()
│
├── connection/
│   ├── actor.rs          ConnectionActor — per-connection state machine,
│   │                     graceful shutdown, error recording
│   ├── bridge.rs         spawn_bridge() — broadcast → mpsc fan-out
│   └── tracker.rs        ConnectionTracker — atomic counts + global cap
│
├── observability/        Pulse-style operational telemetry
│   ├── recorder.rs       Recent-events / recent-errors ring buffers
│   ├── connections.rs    Per-socket metadata registry
│   ├── process.rs        sysinfo wrapper for CPU/RSS/FD
│   └── throughput.rs     Three-tier rolling throughput history
│
├── pubsub/
│   ├── redis.rs          RedisAdapter — pub + listener with backoff
│   └── webhook.rs        WebhookWorker — concurrent delivery, recorder hooks
│
└── router/
    ├── state.rs          AppState — shared across all handlers
    ├── ws.rs             GET /app/{key} — WebSocket upgrade
    ├── events.rs         POST /apps/{id}/events, /batch_events
    ├── channels.rs       GET /apps/{id}/channels[/{name}[/users]]
    ├── auth.rs           POST /apps/{id}/auth
    ├── sse.rs            GET /sse/{key}/{channel} — SSE fallback
    ├── observability.rs  GET /health, /metrics, /stats
    ├── admin.rs          /dashboard/* — admin API (key-gated)
    └── dashboard.html    Embedded dashboard (Alpine + Chart.js)
```

## What "production-ready" means here

The 0.5.0 release went through:

- `cargo clippy --all-targets -- -D warnings` clean
- An integration test (`tests/protocol.rs`) that boots the router, opens a real WebSocket, signs a real REST request, and asserts the broadcast round-trips
- A live smoke test of every dashboard API endpoint
- A multi-stage Dockerfile producing a 25 MB distroless image
- A k6 load-test script (`scripts/loadtest.js`) you can run against your own hardware
- A GitHub Actions CI workflow that runs all of the above on every PR

What's *not* covered: long-haul soak testing, audit-grade security review, and SDK compatibility against every published `pusher-js` version (the integration test covers the wire protocol; specific SDK quirks are spot-checked manually). See [the production checklist](/guide/operations) before going live.

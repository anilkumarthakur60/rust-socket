# Introduction

**pusher-server** is a high-performance, production-ready WebSocket server that speaks the [Pusher protocol](https://pusher.com/docs/channels/library_auth_reference/pusher-websockets-protocol). It is a drop-in self-hosted replacement for:

- [Laravel Reverb](https://reverb.laravel.com/)
- [Soketi](https://soketi.app/)
- [Pusher Channels](https://pusher.com/channels) (hosted)

It is written entirely in Rust on Tokio + Axum and ships as a single ~5 MB stripped binary that runs as **one instance** — no Redis, no database. Measured with the bundled load tester, it uses about **6 KB per connection** on top of 13 MB (10 000 subscribed sockets ≈ 70 MB) and fans out ~100 000 messages/s with 0% loss on a laptop. Larger figures, such as 1M connections in ~6 GB, are extrapolations: load-test your own hardware ([load testing](/guide/operations#load-testing)) before counting on them.

## What sets it apart

| | pusher-server | Soketi (Node.js) | Laravel Reverb (PHP) |
|---|:---:|:---:|:---:|
| What you deploy                | one ~5 MB binary | a Node.js app | a PHP process in a Laravel app |
| Memory with 1 connection ¹     | 13 MB   | 114 MB  | 61 MB  |
| Memory with 10 000 subscribed connections ¹ | ~70 MB | 153 MB | — ² |
| Latency p50, 900 subscribers on 10 channels ¹ | 0.76 ms | 1.68 ms | 2.14 ms |
| Several nodes behind a load balancer | ❌ | ✅ | ✅ |
| User sign-in, watchlists, subscription counts | ✅ | sign-in only | ❌ |
| Webhooks                       | ✅      | ✅      | ❌     |
| Prometheus metrics             | ✅      | ✅      | ❌     |
| Built-in admin dashboard, Debug Console, event tail, error log | ✅ | ❌ | Laravel Pulse cards |
| Apps changed without a restart | ✅      | with a database app store | ❌ |
| Graceful shutdown on `SIGTERM` | ✅      | ✅      | ✅     |

¹ Measured on one laptop with the same load for each: see [Compared with Soketi and Reverb](/guide/comparison), which also covers CPU and the features in detail. ² Reverb's default event loop holds at most ~1 000 connections.

## Core concepts

### Apps (multi-tenancy)

A single server instance hosts **multiple apps**. Each app has its own `id`, `key`, and `secret`. Client SDKs connect using the `key`; REST API calls authenticate using the `id` and `secret`. Apps are defined in files (`config.json`, or one file per app in `apps.d/`): add, edit or remove one and reload with `SIGHUP` (or let `auto_reload` pick up `apps.d/` changes), no restart required. No API, the dashboard's included, can change them.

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
 ChannelManager.publish()           serialized once into a refcounted frame
      │
      ▼
 broadcast::Sender<ChannelMessage>  Tokio broadcast ring buffer per channel
      │                             (channel_capacity slots)
      ├──► writer task (socket A) ─► WS frame
      ├──► writer task (socket B) ─► WS frame
      └──► writer task (socket C) ─► WS frame
```

Each connection has one writer task that reads all of its channel subscriptions directly and writes frames without copying the payload, batching whatever is ready into one flush. Publishing never waits for slow clients. A client that falls more than `channel_capacity` messages behind on a channel is disconnected with code 4100 (SDKs reconnect with backoff); the messages it missed are counted in `pusher_messages_dropped_total`.

### Operational telemetry

The server keeps Pulse-style ring buffers in-process: the last 1 000 events, the last 500 errors classified by kind (`auth_failure`, `rate_limit`, `payload_too_large`, `webhook_failed`, …), per-channel activity counters, a per-socket connection registry, and rolling 60×1s / 60×1m / 24×1h throughput buckets sampled by a 1 Hz background task. The admin dashboard surfaces all of it.

## Architecture overview

```
src/
├── lib.rs                Library entry (used by both bin and tests/)
├── main.rs               Runtime bootstrap (mimalloc, Tokio, signals)
├── server.rs             Router + state assembly, sampler spawn
├── serve.rs              HTTP/1.1 accept loop (30 s header deadline)
├── config.rs             Config loading (file / env / inline JSON, ${VAR} indirection)
├── crypto.rs             HMAC-SHA256 signing, constant-time verification
├── client_ip.rs          Real client IP behind a trusted reverse proxy
├── error.rs              Typed AppError → HTTP responses
├── metrics.rs            Prometheus counters and gauges
├── rate_limiter.rs       Per-connection GCRA rate limiter (governor)
│
├── protocol/
│   ├── inbound.rs        ClientEvent, SubscribeData
│   ├── outbound.rs       ServerEvent constructors + to_frame()
│   └── types.rs          Frame, ChannelMessage, ChannelType, naming rules
│
├── app/
│   └── registry.rs       AppRegistry — dual-indexed DashMap, hot-reload
│
├── channel/
│   └── manager.rs        ChannelManager — 1024-shard map, presence, cache channels
│
├── connection/
│   ├── actor.rs          ConnectionActor — per-connection state machine,
│   │                     graceful shutdown, error recording
│   ├── writer.rs         Per-socket writer: broadcasts + own frames + close codes
│   └── tracker.rs        ConnectionTracker — app / per-IP / global caps
│
├── observability/        Pulse-style operational telemetry
│   ├── recorder.rs       Recent-events / recent-errors ring buffers
│   ├── connections.rs    Per-socket metadata registry
│   ├── process.rs        sysinfo wrapper for CPU/RSS/FD
│   └── throughput.rs     Three-tier rolling throughput history
│
├── pubsub/
│   └── webhook.rs        WebhookWorker — concurrent delivery, recorder hooks
│
└── router/
    ├── state.rs          AppState — shared across all handlers
    ├── ws.rs             GET /app/{key} — WebSocket upgrade
    ├── events.rs         POST /apps/{id}/events, /batch_events
    ├── channels.rs       GET /apps/{id}/channels[/{name}[/users]]
    ├── auth.rs           POST /apps/{id}/auth
    ├── users.rs          POST /apps/{id}/users/{user_id}/terminate_connections
    ├── signature.rs      Pusher REST signature verification
    ├── sse.rs            GET /sse/{key}/{channel} — SSE fallback
    ├── observability.rs  GET /health, /metrics, /stats
    ├── admin.rs          /dashboard/* — admin API (key-gated)
    ├── debug_console.rs  Opt-in Debug Console sign / publish
    └── dashboard.html    Embedded dashboard (Alpine + Chart.js)
```

## What "production-ready" means here

The 0.5.0 release went through:

- `cargo clippy --all-targets -- -D warnings` clean
- An integration test (`tests/protocol.rs`) that boots the router, opens a real WebSocket, signs a real REST request, and asserts the broadcast round-trips
- A live smoke test of every dashboard API endpoint
- A multi-stage Dockerfile producing a 25 MB distroless image
- A load tester (`examples/bench.rs`, plus the older k6 script `scripts/loadtest.js`) you can run against your own hardware
- A GitHub Actions CI workflow that runs all of the above on every PR

What's *not* covered: long-haul soak testing, audit-grade security review, and SDK compatibility against every published `pusher-js` version (the integration test covers the wire protocol; specific SDK quirks are spot-checked manually). See [the production checklist](/guide/operations) before going live.

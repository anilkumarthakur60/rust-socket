# Introduction

**pusher-server** is a high-performance, production-ready WebSocket server that speaks the [Pusher protocol](https://pusher.com/docs/channels/library_auth_reference/pusher-websockets-protocol). It is a drop-in self-hosted replacement for:

- [Laravel Reverb](https://reverb.laravel.com/)
- [Soketi](https://soketi.app/)
- [Pusher Channels](https://pusher.com/channels) (hosted)

It is written entirely in Rust and designed to comfortably handle **1 million concurrent WebSocket connections** on a single node.

## Why another Pusher server?

| | pusher-server | Soketi (Node.js) | Laravel Reverb (PHP) |
|---|:---:|:---:|:---:|
| Language | Rust | Node.js | PHP |
| Memory per connection | ~2 KB | ~20 KB | ~50 KB |
| 1M connections (single node) | ✅ | ❌ | ❌ |
| Redis clustering | ✅ | ✅ | ✅ |
| Prometheus metrics | ✅ | ✅ | partial |
| Structured JSON logs | ✅ | partial | ❌ |
| Zero-copy broadcast | ✅ | ❌ | ❌ |

## Core concepts

### Apps

A single server instance can host **multiple apps**. Each app has its own `id`, `key`, and `secret`. Client SDKs connect using the `key`; REST API calls authenticate using the `id` and `secret`.

### Channels

There are four channel types:

| Prefix | Type | Auth required |
|---|---|:---:|
| *(none)* | Public | No |
| `private-` | Private | Yes |
| `private-encrypted-` | Private Encrypted | Yes |
| `presence-` | Presence | Yes |

### WebSocket connections

Every WebSocket connection is an isolated **ConnectionActor**. It manages its own subscriptions, heartbeat, rate limit, and write buffer. Connections are completely independent — no global lock is held during message dispatch.

### Broadcast pipeline

```
REST API call
      │
      ▼
 ChannelManager.publish()          (Arc<str> — zero-copy)
      │
      ▼
 broadcast::Sender<ChannelMessage>  (tokio broadcast ring buffer)
      │
      ├── bridge task (socket A)
      ├── bridge task (socket B)
      └── bridge task (socket C)
           │
           ▼
      personal mpsc queue
           │
           ▼
      writer task → WebSocket frame
```

Each connection has one bridge task per subscribed channel. Bridge tasks use `try_send` so a slow client never stalls the broadcast pipeline.

## Architecture overview

```
src/
├── main.rs               Runtime bootstrap (mimalloc, Tokio, graceful shutdown)
├── server.rs             Router + state assembly
├── config.rs             Config loading (file / env / inline JSON)
├── crypto.rs             HMAC-SHA256 signing and constant-time verification
├── error.rs              Typed AppError → HTTP responses
├── metrics.rs            Prometheus counters and gauges
├── rate_limiter.rs       GCRA per-connection rate limiter (governor)
│
├── protocol/
│   ├── inbound.rs        ClientEvent, SubscribeData
│   ├── outbound.rs       ServerEvent constructors + to_arc_str()
│   └── types.rs          ChannelMessage, ChannelType, PresenceMember
│
├── app/
│   └── registry.rs       AppRegistry — dual-indexed DashMap (by id + key)
│
├── channel/
│   └── manager.rs        ChannelManager — 1 024-shard DashMap, subscribe/publish/unsubscribe
│
├── connection/
│   ├── actor.rs          ConnectionActor — per-connection state machine
│   ├── bridge.rs         spawn_bridge() — broadcast→mpsc fan-out task
│   └── tracker.rs        ConnectionTracker — atomic per-app connection counts
│
├── pubsub/
│   ├── redis.rs          RedisAdapter — publish + subscriber loop with backoff
│   └── webhook.rs        WebhookWorker — concurrent delivery with semaphore
│
└── router/
    ├── state.rs          AppState (shared across all handlers)
    ├── ws.rs             GET /app/{key} — WebSocket upgrade
    ├── events.rs         POST /apps/{id}/events, batch_events
    ├── channels.rs       GET /apps/{id}/channels[/{name}[/users]]
    ├── auth.rs           POST /apps/{id}/auth
    ├── sse.rs            GET /sse/{key}/{channel} — SSE fallback
    └── observability.rs  GET /health, /metrics, /stats
```

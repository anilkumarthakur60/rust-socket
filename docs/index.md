---
layout: home

hero:
  name: pusher-server
  text: WebSocket at any scale
  tagline: A drop-in Pusher-protocol server in Rust. Built-in Pulse-style telemetry, browser-based Debug Console, hot-reload of tenants — designed for 1M concurrent connections on a single node.
  image:
    src: /icon.svg
    alt: pusher-server
  actions:
    - theme: brand
      text: Quick start
      link: /guide/quick-start
    - theme: alt
      text: Dashboard tour
      link: /guide/dashboard
    - theme: alt
      text: GitHub
      link: https://github.com/anilkumarthakur60/rust-socket

features:
  - icon: ⚡
    title: Built for scale
    details: Tokio multi-threaded runtime, mimalloc allocator, 1024-shard DashMap channel routing, per-connection bounded mpsc backpressure, and Arc-shared zero-copy broadcast payloads. 4.9 MB stripped binary.

  - icon: 🔌
    title: Drop-in Pusher protocol
    details: Wire-compatible with pusher-js, Laravel Echo, and every server-side Pusher SDK. Public, private, presence, and private-encrypted channels. HMAC-SHA256 auth with constant-time verification and replay-window protection.

  - icon: 📊
    title: Pulse-style telemetry built in
    details: Live event tail (last 1000), classified error log (auth failures, rate limits, payload too large, webhook overflow), top channels by activity, paginated active-connections list, rolling 1m/1h/24h throughput charts. No external observability stack required.

  - icon: 🔧
    title: Browser-based Debug Console
    details: Connect, subscribe, and publish without leaving the dashboard. Auth signing happens server-side so app secrets never reach the browser. The kind of console Pusher charges $99/month for, included.

  - icon: 🌐
    title: Horizontal scaling
    details: Redis pub/sub adapter for cross-node broadcast with exponential-backoff reconnect. Run as many nodes as you need behind a round-robin LB — no sticky sessions required.

  - icon: ♻️
    title: Hot-reload of tenants
    details: Add or remove apps via the dashboard API at runtime. Existing connections survive; new connections to a removed app are refused. No restart needed.

  - icon: 🛡️
    title: Production hardening
    details: WebSocket-aware graceful shutdown (Pusher 4200 frame on SIGTERM), global connection cap with 503 load shedding, env-var indirection for secrets, replay-protected REST signatures, per-connection GCRA rate limiting.

  - icon: 🪝
    title: Reliable webhooks
    details: channel_occupied, channel_vacated, member_added, member_removed, and client_event hooks with concurrent delivery, exponential-backoff retry, and observable queue overflow.

  - icon: 🐳
    title: Single-binary deploy
    details: 4.9 MB stripped Rust binary or a 25 MB distroless Docker image. systemd unit, Kubernetes manifest, and reverse-proxy configs ready to copy from the docs.
---

<div style="max-width: 960px; margin: 80px auto 0; padding: 0 24px;">

## Why pusher-server?

If you've outgrown Pusher's hosted pricing, found Soketi too memory-hungry, or want to monitor your real-time tier without bolting Prometheus + Grafana on top of a Node.js process, this is the alternative.

```bash
# Run it locally
cargo run --release

# Or with Docker
docker run -p 6001:6001 ghcr.io/anilkumarthakur60/pusher-server:0.5.0

# Open http://localhost:6001/dashboard
```

## What's actually different

| | pusher-server | Soketi (Node.js) | Reverb (PHP) | Pusher Cloud |
|---|:---:|:---:|:---:|:---:|
| Self-hosted              | ✅ | ✅ | ✅ | ❌ |
| Single binary deploy     | ✅ (4.9 MB)  | ❌ | ❌ | n/a |
| Built-in dashboard       | ✅ | partial | ❌ | ✅ |
| In-app Debug Console     | ✅ | ❌ | ❌ | ✅ ($) |
| Live event tail          | ✅ | ❌ | ❌ | ✅ ($) |
| Hot-reload of tenants    | ✅ | partial | ❌ | n/a |
| Prometheus metrics       | ✅ | ✅ | partial | ❌ |
| Memory per idle conn     | ~10 KB | ~25 KB | ~50 KB | n/a |
| Horizontal scaling       | ✅ Redis | ✅ Redis | ✅ Redis | ✅ |

</div>

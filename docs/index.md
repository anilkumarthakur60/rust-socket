---
layout: home

hero:
  name: pusher-server
  text: WebSocket at any scale
  tagline: A drop-in Pusher-protocol server in Rust for any app's realtime features. One binary on one VPS, ~6 KB per connection, built-in telemetry and dashboard, hot-reload of tenants.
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
    details: Tokio multi-threaded runtime, mimalloc allocator, 1024-shard DashMap channel routing, zero-copy fan-out with one writer task per socket, and slow clients disconnected (4100) instead of holding anyone up. ~100 000 deliveries/s with 0% loss in the bundled benchmark on a laptop.

  - icon: 🔌
    title: Drop-in Pusher protocol
    details: Wire-compatible with pusher-js, Laravel Echo, and every server-side Pusher SDK. Public, private, presence, and private-encrypted channels. HMAC-SHA256 auth with constant-time verification and replay-window protection.

  - icon: 📊
    title: Pulse-style telemetry built in
    details: Live event tail (last 1000), classified error log (auth failures, rate limits, payload too large, webhook overflow), top channels by activity, paginated active-connections list, rolling 1m/1h/24h throughput charts. No external observability stack required.

  - icon: 🔧
    title: Browser-based Debug Console
    details: Connect, subscribe, and publish without leaving the dashboard. Auth signing happens server-side so app secrets never reach the browser. Publishing and private-channel signing are opt-in (admin.debug_console).

  - icon: 🌐
    title: One binary, no dependencies
    details: Runs as a single instance on any VPS — no Redis, no database, no broker. All channel and presence state lives in memory; scale up the box when you need more.

  - icon: ♻️
    title: Hot-reload of tenants
    details: One JSON file per app in apps.d/. Add, change or remove a file and reload (SIGHUP or auto_reload); a removed app's sockets are closed and its new connections refused. No restart needed.

  - icon: 🧩
    title: The full Pusher feature set
    details: Public, private, presence, encrypted and cache channels; client events; user authentication with send-to-user and terminate-connections; webhooks. Works with pusher-js, Laravel Echo and the official server libraries.

  - icon: 🛡️
    title: Production hardening
    details: WebSocket-aware graceful shutdown (Pusher 4200 frame on SIGTERM), global connection cap with 503 load shedding, env-var indirection for secrets, replay-protected REST signatures, per-connection GCRA rate limiting.

  - icon: 🪝
    title: Reliable webhooks
    details: channel_occupied, channel_vacated, member_added, member_removed, client_event and cache_miss hooks with concurrent delivery, exponential-backoff retry, and observable queue overflow.

  - icon: 🐳
    title: Single-binary deploy
    details: ~5 MB stripped Rust binary or a 25 MB distroless Docker image. The deploy/ kit gives you Docker Compose + Caddy with automatic HTTPS, or systemd + nginx, plus a smoke test for the live server.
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
| Single binary deploy     | ✅ (~5 MB)  | ❌ | ❌ | n/a |
| Memory, 10 000 subscribed connections ¹ | ~70 MB | 153 MB | — ² | n/a |
| Latency p50, 900 subscribers on 10 channels ¹ | 0.76 ms | 1.68 ms | 2.14 ms | n/a |
| Built-in dashboard       | ✅ | ❌ | Laravel Pulse cards | ✅ |
| In-app Debug Console     | ✅ | ❌ | ❌ | ✅ |
| Live event tail          | ✅ | ❌ | ❌ | ✅ |
| Apps changed without a restart | ✅ | with a database app store | ❌ | ✅ |
| Prometheus metrics       | ✅ | ✅ | ❌ | ❌ |
| User sign-in, watchlists, subscription counts | ✅ | sign-in only | ❌ | ✅ |
| Several nodes behind a load balancer | ❌ | ✅ | ✅ | ✅ |

¹ Measured on one laptop with the same load for each: see [Compared with Soketi and Reverb](/guide/comparison). ² Reverb's default event loop holds at most ~1 000 connections.

</div>

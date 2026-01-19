---
layout: home

hero:
  name: pusher-server
  text: WebSocket at any scale
  tagline: A drop-in Pusher-protocol server built in Rust. Handles 1 million concurrent connections on a single node.
  actions:
    - theme: brand
      text: Get Started
      link: /guide/quick-start
    - theme: alt
      text: Configuration Reference
      link: /guide/configuration
    - theme: alt
      text: GitHub
      link: https://github.com/anilkumarthakur60/rust-socket

features:
  - icon: ⚡
    title: Built for Scale
    details: 1M+ concurrent WebSocket connections on a single node. DashMap with 1 024 shards, Arc<str> zero-copy broadcast, mimalloc allocator, and merged writer+heartbeat tasks.

  - icon: 🔌
    title: Pusher Protocol Compatible
    details: Works with every existing Pusher SDK — pusher-js, Laravel Echo, @pusher/push-notifications, and all server-side Pusher clients — with zero client-side changes.

  - icon: 🔐
    title: Secure by Default
    details: HMAC-SHA256 auth on all private and presence channels. auth_timestamp replay-attack prevention, body_md5 integrity checks, and constant-time signature comparison.

  - icon: 🌐
    title: Horizontal Scaling
    details: Redis pub/sub adapter ships out of the box. Every node receives every broadcast. Exponential backoff with jitter on reconnect.

  - icon: 📊
    title: Production Observability
    details: Prometheus metrics, structured JSON logging, X-Request-ID tracing, and a /health endpoint — all wired at startup.

  - icon: 🪝
    title: Webhooks
    details: channel_occupied, channel_vacated, member_added, member_removed, and client_event hooks with concurrent delivery and exponential-backoff retry.
---

# pusher-server

A production-ready Pusher-protocol WebSocket server written in Rust.
Drop-in alternative to Laravel Reverb / Soketi / Pusher Cloud — single binary, embedded admin dashboard, in-process telemetry, ~25 MB Docker image.

[![CI](https://github.com/anilkumarthakur60/rust-socket/actions/workflows/ci.yml/badge.svg)](https://github.com/anilkumarthakur60/rust-socket/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0%20OR%20MIT-blue.svg)](#license)

📘 **Full docs:** see the `docs/` directory or run `npm --prefix docs run docs:dev`.

---

## Why

| | Soketi (Node) | Reverb (PHP) | pusher-server |
|---|:---:|:---:|:---:|
| Pusher protocol | ✅ | ✅ | ✅ |
| Single binary, no runtime | ❌ | ❌ | ✅ |
| Memory per idle conn (approx) | ~30 KB | ~80 KB | ~10 KB |
| Embedded admin dashboard | ❌ | ❌ | ✅ |
| In-browser Debug Console | ❌ | ❌ | ✅ |
| Live event tail | ❌ | ❌ | ✅ |
| Prometheus `/metrics` | partial | partial | ✅ |
| Webhook retry + DLQ | ❌ | ❌ | ✅ |
| Graceful drain on `SIGTERM` | ❌ | partial | ✅ |
| Redis pub/sub for multi-node | ✅ | ✅ | ✅ |

## Features

- Full Pusher protocol — `pusher:subscribe`, `pusher:ping/pong`, `pusher:unsubscribe`, `client-*` events, presence channels with member tracking.
- Public / private / presence / encrypted channel types with HMAC-SHA256 auth.
- REST API compatible with the Pusher HTTP API (`/apps/{id}/events`, `/apps/{id}/channels`, batch publish, channel introspection).
- Multi-app from `config.json`, env vars, or inline JSON. Apps can be created / updated / deleted at runtime via the dashboard.
- **Embedded admin dashboard** at `/dashboard` — Overview, Throughput, live Event tail, classified Errors, paginated Connections, Apps management, Settings, and an in-browser Debug Console for testing channels without leaving the tab.
- **In-process telemetry** — ring buffers for the last 1 000 events / 500 errors, rolling 1 m / 1 h / 24 h throughput windows, per-socket registry, process card (CPU / RSS / FDs), capacity-event counters. Pulse-style operational console without standing up Grafana.
- **Prometheus `/metrics`** — same telemetry exposed as cumulative counters for retention and alerting.
- **Redis pub/sub adapter** for horizontal scaling. Any node can serve any client.
- **Webhook fan-out** with bounded queue, exponential-backoff retry (3 attempts), and overflow counter.
- **Graceful shutdown** — `SIGTERM` triggers a coordinated drain (clients receive Pusher `error(4200)` "please reconnect", new upgrades return 503 + `Retry-After`, in-flight writes finish, then exit).
- **Load shedding** — process-wide `max_total_connections` cap with structured rejection logging.
- **Single binary** — `cargo build --release` produces one ~12 MB executable. Distroless Docker image is ~25 MB total.
- **CI** — fmt, clippy `-D warnings`, integration test (boots the router, opens a real WebSocket, signs a REST publish, asserts the broadcast round-trips), and Linux + macOS release builds on every push.

## Quick start

```bash
git clone https://github.com/anilkumarthakur60/rust-socket.git
cd rust-socket
ADMIN_KEY="$(openssl rand -hex 24)" cargo run --release
```

Then visit `http://localhost:6001/dashboard`, enter the admin key, and you're operating.

### Or with Docker

```bash
docker build -t pusher-server:0.5.0 .
docker run --rm -p 6001:6001 \
  -e APP_ID=my-app -e APP_KEY=my-app-key -e APP_SECRET=my-app-secret \
  -e ADMIN_KEY="$(openssl rand -hex 24)" \
  pusher-server:0.5.0
```

The runtime image is `gcr.io/distroless/cc-debian12:nonroot` — no shell, no package manager, runs as UID 65532.

## Configuration

**`config.json`** (recommended):

```json
{
  "host": "0.0.0.0",
  "port": 6001,
  "apps": [
    {
      "id": "my-app",
      "key": "my-app-key",
      "secret": "my-app-secret",
      "name": "My Application",
      "max_connections": 10000,
      "enable_client_messages": true,
      "enabled": true,
      "webhooks": []
    }
  ],
  "admin": {
    "enabled": true,
    "key": "${ADMIN_KEY}"
  },
  "redis": {
    "enabled": false,
    "url": "redis://localhost:6379",
    "channel": "pusher:broadcast"
  },
  "max_total_connections": 950000,
  "shutdown_grace_period_secs": 30
}
```

The `${ENV_VAR}` syntax pulls values from the environment so secrets stay off disk. Full reference: `docs/guide/configuration.md`.

**Single-app via env vars**:

```bash
cp .env.example .env   # edit
cargo run --release
```

## Connect a client

```js
import Pusher from "pusher-js";

const pusher = new Pusher("my-app-key", {
  wsHost: "localhost",
  wsPort: 6001,
  forceTLS: false,
  disableStats: true,
  enabledTransports: ["ws"],
  cluster: "mt1",
});

const channel = pusher.subscribe("my-channel");
channel.bind("my-event", (data) => console.log(data));
```

## Publish from a server

The Pusher REST API requires HMAC-SHA256 over `path + sorted query string + body MD5`. Use any official Pusher server SDK (Node, PHP, Python, Ruby, Go, …) — it speaks our endpoints unmodified. For a one-off curl, this Python snippet is the most reliable:

```python
import hashlib, hmac, time, urllib.request, json

APP_ID, APP_KEY, APP_SECRET = "my-app", "my-app-key", "my-app-secret"
HOST = "http://localhost:6001"

body = json.dumps({
    "name":     "my-event",
    "data":     json.dumps({"message": "hello world"}),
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
sig = hmac.new(APP_SECRET.encode(),
               f"POST\n{path}\n{qs}".encode(),
               hashlib.sha256).hexdigest()

req = urllib.request.Request(f"{HOST}{path}?{qs}&auth_signature={sig}",
                             data=body.encode(), method="POST",
                             headers={"Content-Type": "application/json"})
print(urllib.request.urlopen(req).read().decode())   # → {}
```

If you don't want to sign anything, the dashboard's **Debug Console** has a one-click admin-authenticated publish.

## Health & observability

| Endpoint | Purpose |
|---|---|
| `GET /health`    | Liveness — `{ "status": "ok" }` |
| `GET /stats`     | Per-app connection counts (JSON) |
| `GET /metrics`   | Prometheus text format — connections, throughput, errors, webhook stats, capacity events |
| `GET /dashboard` | Admin UI |
| `GET /dashboard/api/stream` | Server-Sent Events feed driving the live UI |
| `POST /dashboard/api/sign` | HMAC-sign a channel auth token (admin) |
| `POST /dashboard/api/publish` | Direct broadcast bypassing REST signing (admin) |

Full metric reference: `docs/advanced/observability.md`. Recommended alert rules: `docs/guide/operations.md#monitoring`.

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
  connection/               — actor, writer bridge, per-socket tracker
  protocol/                 — Pusher wire types (inbound / outbound / shared)
  pubsub/                   — Redis adapter + webhook delivery worker
  observability/            — recorder ring buffers, throughput sampler,
                              process snapshot (CPU/RSS/FDs), socket registry
  router/                   — Axum routes:
                                ws.rs            WebSocket upgrade
                                events.rs        REST broadcast + introspection
                                channels.rs      channel listing
                                auth.rs          private/presence channel auth
                                admin.rs         /dashboard + /dashboard/api/*
                                observability.rs /metrics, /stats, /health
                                sse.rs           live SSE feed
                                state.rs         shared AppState
tests/
  protocol.rs               — end-to-end Pusher round-trip
scripts/
  loadtest.js               — k6 WebSocket subs + signed REST publishers
docs/                       — VitePress site (npm run docs:dev)
Dockerfile                  — 3-stage multi-stage, distroless runtime
.github/workflows/ci.yml    — fmt + clippy + test + Linux/macOS build matrix
```

## Sizing guidance

| Concurrent connections | Suggested instance |
|---|---|
| 1 k     | 1 vCPU / 512 MB / 4 k FDs |
| 10 k    | 2 vCPU / 1 GB / 32 k FDs |
| 100 k   | 4 vCPU / 4 GB / 200 k FDs |
| 1 M     | 8 vCPU / 16 GB / 1.1 M FDs (raise `LimitNOFILE`) |

Numbers assume idle-leaning traffic. Adjust upward for high publish rates. Bench with `scripts/loadtest.js` against your actual workload.

## Testing

```bash
cargo test --release        # integration + unit
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

Load test:

```bash
APP_ID=my-app APP_KEY=my-app-key APP_SECRET=my-app-secret \
  k6 run -e SUBS=10000 -e PUB_RATE=20 --duration 120s scripts/loadtest.js
```

The script asserts `frame_latency_ms p(99) < 250 ms` and exits non-zero if breached.

## Deployment

- **Docker / Compose** — see `docs/guide/deployment.md#docker`
- **systemd** — sample unit with `LimitNOFILE=1100000` and security hardening
- **Kubernetes** — Deployment + Service + readiness/liveness probes + `terminationGracePeriodSeconds` guidance
- **Nginx** — sample reverse-proxy config with WebSocket upgrade headers and long `proxy_read_timeout`

TLS terminates at the reverse proxy in the current release; native `tls.enabled` is reserved for a future version.

## Production checklist

A short, opinionated list lives in `docs/guide/operations.md`:

1. Configuration audit
2. OS tuning (`ulimit`, `somaxconn`, ephemeral port range)
3. TLS termination
4. Monitoring (dashboard for incident response, Prometheus for retention)
5. Multi-node prerequisites (Redis pub/sub)
6. Load testing with k6
7. Graceful shutdown verification
8. Integration test in your deploy pipeline
9. SDK compatibility check
10. Audit-log retention

## Contributing

PRs welcome. Run `cargo fmt && cargo clippy --all-targets -- -D warnings && cargo test --release` before opening one.

## License

Dual-licensed under Apache-2.0 OR MIT — pick whichever suits you.

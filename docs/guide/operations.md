# Production checklist

A short, opinionated list of what to verify before you point a real client at this server. Skim it, tick off the boxes that apply to your environment, ignore the rest.

## 1. Configuration audit

```bash
# Confirm what the server actually loaded — log every config field at startup.
RUST_LOG=info ./target/release/pusher-server 2>&1 | head -20
```

The first log line should show `host`, `port`, `apps`, `worker_threads`, `redis_enabled`, `global_cap`, `grace_secs`. If `apps=0`, the server is up but useless — your config didn't parse.

| Setting | Recommendation |
|---|---|
| `apps[].secret` | Generated with a CSPRNG (`openssl rand -hex 24`), never committed to source |
| `admin.key` | Set, even on a private network. Use `${ENV_VAR}` indirection so it's not on disk |
| `max_total_connections` | Set, **below** your `ulimit -n`. `0` (unlimited) is fine for dev, dangerous for prod |
| `shutdown_grace_period_secs` | At least as long as your slowest client's ping interval (default `30` s) |
| `rate_limit.max_messages_per_second` | Set per your client's typical throughput; default 200/s catches abuse |
| `webhook_queue_depth` | At least `peak_events_per_second × max_webhook_latency_secs` |

## 2. Operating-system tuning

```bash
# File descriptor ceiling — each WebSocket = 1 fd, plus a handful for the runtime.
ulimit -n 65536           # at minimum; raise for >50k connections

# TCP accept queue
sysctl -w net.core.somaxconn=8192
sysctl -w net.ipv4.tcp_max_syn_backlog=8192
sysctl -w net.ipv4.ip_local_port_range="1024 65535"
```

For systemd services, set `LimitNOFILE=1100000` in the unit file — see [Deployment](/guide/deployment#systemd).

For Kubernetes, set `terminationGracePeriodSeconds` *higher* than `shutdown_grace_period_secs` so the kubelet waits for the in-flight drain instead of `SIGKILL`-ing mid-flight.

## 3. TLS termination

The server has a `tls` config block but no native TLS implementation; production deployments terminate TLS at a reverse proxy (nginx, Caddy, AWS ALB, Cloudflare). Sample nginx config in [Deployment](/guide/deployment#nginx-reverse-proxy).

The reverse proxy must:

- Pass through the `Upgrade: websocket` and `Connection: Upgrade` headers
- Set a long `proxy_read_timeout` (recommended `3600 s`)
- Set `X-Real-IP` / `X-Forwarded-For` so client IPs in the Connections tab are accurate

## 4. Monitoring

Two layers, used together:

**In-process dashboard** (`/dashboard`) — for live operations. Per-node only, non-persistent. Use during incident response.

**Prometheus** (`/metrics`) — for retention, alerting, multi-node aggregation. Scrape every 15 s:

```yaml
scrape_configs:
  - job_name: pusher-server
    metrics_path: /metrics
    static_configs:
      - targets: ['pusher-1:6001', 'pusher-2:6001', 'pusher-3:6001']
```

The full metric reference and recommended alerting rules are in [Observability](/advanced/observability). At a minimum, alert on:

- `rate(pusher_connections_shed_total[5m]) > 0` — capacity ceiling reached
- `rate(pusher_webhook_queue_overflows_total[5m]) > 0` — webhook backpressure
- `rate(pusher_auth_failures_total[1m]) > 10` — likely misconfigured client or attack
- `pusher_connections_active` flat-lining at zero unexpectedly — the server is up but no one's connecting

## 5. Multi-node prerequisites

If you run more than one node, you **must** enable Redis pub/sub — without it, a broadcast on Node A never reaches a connection on Node B:

```json
{
  "redis": {
    "enabled":  true,
    "url":      "redis://redis-internal:6379",
    "channel":  "pusher:broadcast",
    "max_backoff_secs": 30
  }
}
```

The adapter only uses pub/sub — there's nothing persisted, so any Redis with pub/sub support will do (`cache.t3.micro` on AWS is plenty).

::: tip Sticky sessions
With Redis enabled, every node sees every broadcast — sticky sessions are not required. A client can disconnect from Node A and reconnect to Node C with no loss of correctness.
:::

## 6. Load testing

Run the included k6 script against your environment:

```bash
# Baseline: 1 000 subscribers + 5 publishes/s
APP_ID=my-app APP_KEY=my-app-key APP_SECRET=my-app-secret \
  k6 run --duration 60s scripts/loadtest.js

# Bigger: 10 000 subscribers + 20 publishes/s
APP_ID=my-app APP_KEY=my-app-key APP_SECRET=my-app-secret \
  k6 run -e SUBS=10000 -e PUB_RATE=20 --duration 120s scripts/loadtest.js
```

What to look for:

- `frame_latency_ms` `p(99) < 250` — broadcast fan-out delivery latency. The script asserts this as a threshold; k6 returns non-zero exit if it's exceeded.
- `http_req_failed` `< 1%` — REST publish error rate.
- The `Connections` tab in the dashboard climbing to your configured `SUBS` count, then plateauing.
- The `Throughput` tab showing the publish rate.
- `pusher_messages_dropped_total` should stay zero unless you intentionally chose `client_message_buffer` too low.

If you publish a load-tested headline number ("we ran 50 k subscribers on a 4-vCPU box at p99 < 100 ms") it goes in your README, not ours.

## 7. Graceful shutdown verification

```bash
# Start the server, connect a few clients, then kill it cleanly:
kill -TERM <pid>
```

In a working setup the logs show:

```
INFO Shutdown signalled, notifying connections (grace=30s)
INFO disconnect socket=... app=... (× one per active connection, fast)
INFO Drain window elapsed, exiting
INFO Server stopped
```

Each connected client should receive a Pusher `error(4200)` "please reconnect" frame in its console before the WebSocket close. Pusher SDKs handle this automatically — they reconnect to a healthy node.

If you see clients hard-disconnecting with code `1006` instead, the graceful shutdown isn't being reached — usually because the orchestrator (Kubernetes / Docker) is sending `SIGKILL` before the drain completes. Bump `terminationGracePeriodSeconds` / `TimeoutStopSec` accordingly.

## 8. Integration test as a safety net

The repo ships with `tests/protocol.rs` — a real Pusher protocol round-trip:

```bash
cargo test --release
```

It boots the router on an ephemeral port, opens a WebSocket via tokio-tungstenite, exchanges a real signed REST broadcast, and asserts the frame round-trips intact. Total runtime ~270 ms.

Wire it into your deploy pipeline. The included GitHub Actions workflow (`.github/workflows/ci.yml`) runs it on every push and PR.

## 9. SDK compatibility check

The integration test covers the wire protocol. SDK-specific quirks are not exhaustively tested — before going live with a non-trivial app, do a manual check against the SDKs you actually use:

- **`pusher-js`** (browser) — connect, subscribe public, subscribe private, presence, client events, reconnect after server restart
- **Laravel Echo / Reverb** — same matrix from PHP
- **Server-side libraries** (`pusher` for Node/Python/Ruby) — single REST publish + batch publish

The [Clients](/clients/javascript) section walks through each.

## 10. Backup the audit trail

If your compliance regime requires retained audit logs, the in-process recorder won't satisfy it (capped at last 500 errors / 1000 events). Either:

- Tail `RUST_LOG=info` JSON-formatted output to your log aggregator (Loki, Datadog, CloudWatch — all consume newline-delimited JSON natively); or
- Run Prometheus + Loki/Grafana for permanent retention.

## After launch

- Watch the dashboard's Errors tab during the first few hours of real traffic. New error categories show up quickly here that you wouldn't see in metrics aggregates.
- Check `pusher_messages_dropped_total` daily for the first week. Sustained drops mean a client's `client_message_buffer` is too small or it's genuinely too slow — diagnose with the Connections tab.
- Run the load test again after every meaningful infrastructure change (Redis upgrade, kernel upgrade, instance class change).

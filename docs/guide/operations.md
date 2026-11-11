# Production checklist

A short, opinionated list of what to verify before you point a real client at this server. Skim it, tick off the boxes that apply to your environment, ignore the rest.

## 1. Configuration audit

```bash
# Confirm what the server actually loaded — log every config field at startup.
RUST_LOG=info ./target/release/pusher-server 2>&1 | head -20
```

The first log line should show `host`, `port`, `apps`, `worker_threads`, `global_cap`, `grace_secs`. If `apps=0`, the server is up but useless — your config didn't parse.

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
- Set `X-Real-IP` / `X-Forwarded-For`, and list the proxy's address in `trusted_proxies`, so client IPs in the Connections tab and the per-IP cap are accurate

## 4. Monitoring

Two layers, used together:

**In-process dashboard** (`/dashboard`) — for live operations. In-memory only, reset on restart. Use during incident response.

**Prometheus** (`/metrics`) — for retention and alerting. Scrape every 15 s:

```yaml
scrape_configs:
  - job_name: pusher-server
    metrics_path: /metrics
    static_configs:
      - targets: ['localhost:6001']   # scrape from the VPS itself; /metrics is not public
```

The full metric reference and recommended alerting rules are in [Observability](/advanced/observability). At a minimum, alert on:

- `rate(pusher_connections_shed_total[5m]) > 0` — capacity ceiling reached
- `rate(pusher_webhook_queue_overflows_total[5m]) > 0` — webhook backpressure
- `rate(pusher_auth_failures_total[1m]) > 10` — likely misconfigured client or attack
- `pusher_connections_active` flat-lining at zero unexpectedly — the server is up but no one's connecting

## 5. Load testing {#load-testing}

The repo ships a Rust load tester, `examples/bench.rs`; it needs nothing but Cargo. It opens N WebSocket subscribers spread over a number of channels, publishes signed REST events at a fixed rate, and reports delivery rate, loss and end-to-end latency (publish → received):

```bash
ulimit -n 65536   # one file descriptor per socket, on both machines
cargo run --release --example bench -- \
  --url https://ws.example.com --app-id my-app --key my-app-key --secret "$MY_APP_SECRET" \
  --subs 5000 --channels 10 --rate 200 --duration 30 --admin-key "$ADMIN_KEY"
```

| Flag | Default | Meaning |
|---|---|---|
| `--subs` | `1000` | WebSocket subscribers |
| `--channels` | `10` | Public channels they are spread over |
| `--rate` | `100` | Events published per second (total) |
| `--duration` | `20` | Seconds of publishing |
| `--payload` | `100` | Approximate event size in bytes |
| `--connect-concurrency` | `200` | Sockets opened in parallel |
| `--admin-key` | — | Also print the server's RSS / CPU / FDs at the end |
| `--timeline` | off | Also print latency for each second of publishing, to tell a stall from a steady slowdown |

`bench --help` prints the same list.

Run it from a different machine than the server: on the same machine the client competes for CPU, and its latency numbers include its own work.

What to look for:

- `0.000% lost`. Any loss means clients were disconnected as too slow (`pusher_slow_client_disconnects_total`) or connections failed.
- End-to-end p99 latency at the rates you expect in production.
- Server RSS ÷ connections, to size `max_total_connections` for your RAM.

For reference, on one laptop (Apple M4, 10 cores, 16 GB, macOS; server and bench on the same machine, so pessimistic). Ranges are across three runs:

| Load | Delivered | Loss | Latency p50 | Latency p99 | Server RSS |
|---|---|---|---|---|---|
| 900 subs, 10 channels, 200 events/s | 18 000 msg/s | 0% | 0.73–0.86 ms | 2.4–2.5 ms ¹ | 21 MB |
| 900 subs, 1 channel, 100 events/s | 90 000 msg/s | 0% | 2.30–2.42 ms | 5.8–24 ms | 17–22 MB |
| 10 000 subs, 1 channel, 10 events/s | 100 000 msg/s | 0% | 19.3–21.2 ms | 46–140 ms | 56–73 MB |
| 10 000 subs, 1 channel, 20 events/s | 200 000 msg/s | 0% | 18.8–21.7 ms | 36–62 ms | 65–73 MB |

¹ A third run stalled for about 2 s (p99 1.97 s); five more runs didn't (p99 1.9–4.6 ms). On this laptop such stalls come and go whichever server runs, and `--timeline` shows them as one or two slow seconds. The same loads against Soketi and Reverb: [Compared with Soketi and Reverb](/guide/comparison).

A 10 000-subscriber channel means every event is 10 000 socket writes, so latency there is the time to reach the last subscriber. The server sets `TCP_NODELAY`, so each message leaves as its own packet instead of waiting for the previous one to be acknowledged; that is what keeps latency low. Past about 200 000 messages/s this laptop's loopback can't move that many packets: clients fall behind and are disconnected as too slow (at 30 events/s, 10% was lost). With `tcp_nodelay: false` in the config, the same laptop delivered 495 000 msg/s without loss, but at p50 ~115 ms and p99 1.2–1.5 s (and p99 1 s at 200 000 msg/s). Expect a higher limit on a Linux server with the bench on another machine, and measure your own setup.

The older k6 script (`scripts/loadtest.js`) still works if you prefer k6:

```bash
APP_ID=my-app APP_KEY=my-app-key APP_SECRET=my-app-secret \
  k6 run -e SUBS=10000 -e PUB_RATE=20 --duration 120s scripts/loadtest.js
```

## 6. Graceful shutdown verification

```bash
# Start the server, connect a few clients, then kill it cleanly:
kill -TERM <pid>
```

In a working setup the logs show:

```
INFO Shutdown signalled, notifying connections (grace=30s)
INFO disconnect socket=... app=... (× one per active connection, fast)
INFO All connections closed
INFO Server stopped
```

The whole sequence usually takes well under a second. If a connection doesn't close, the server stops waiting after `shutdown_grace_period_secs` and logs `Grace period over with N connection(s) still open`.

Each connected client should receive a Pusher `error(4200)` "please reconnect" frame in its console before the WebSocket close. Pusher SDKs handle this automatically — they reconnect once the server is back.

If you see clients hard-disconnecting with code `1006` instead, the graceful shutdown isn't being reached — usually because the orchestrator (Kubernetes / Docker) is sending `SIGKILL` before the drain completes. Bump `terminationGracePeriodSeconds` / `TimeoutStopSec` accordingly.

## 7. Integration test as a safety net

The repo ships with `tests/protocol.rs` — a real Pusher protocol round-trip:

```bash
cargo test --release
```

It boots the router on an ephemeral port, opens a WebSocket via tokio-tungstenite, exchanges a real signed REST broadcast, and asserts the frame round-trips intact. Total runtime ~270 ms.

Wire it into your deploy pipeline. The included GitHub Actions workflow (`.github/workflows/ci.yml`) runs it on every push and PR.

## 8. SDK compatibility check

The integration test covers the wire protocol. SDK-specific quirks are not exhaustively tested — before going live with a non-trivial app, do a manual check against the SDKs you actually use:

- **`pusher-js`** (browser) — connect, subscribe public, subscribe private, presence, client events, reconnect after server restart
- **Laravel Echo / Reverb** — same matrix from PHP
- **Server-side libraries** (`pusher` for Node/Python/Ruby) — single REST publish + batch publish

The [Clients](/clients/javascript) section walks through each.

## 9. Backup the audit trail

If your compliance regime requires retained audit logs, the in-process recorder won't satisfy it (capped at last 500 errors / 1000 events). Either:

- Tail `RUST_LOG=info` JSON-formatted output to your log aggregator (Loki, Datadog, CloudWatch — all consume newline-delimited JSON natively); or
- Run Prometheus + Loki/Grafana for permanent retention.

## After launch

- Watch the dashboard's Errors tab during the first few hours of real traffic. New error categories show up quickly here that you wouldn't see in metrics aggregates.
- Check `pusher_slow_client_disconnects_total` daily for the first week. A steady rate means some clients can't keep up with a channel's message rate: look at the `message_dropped` entries in the Errors tab (they name the channel), then publish less often, batch updates, or raise `channel_capacity`.
- Run the load test again after every meaningful infrastructure change (kernel upgrade, instance class change, reverse-proxy change).

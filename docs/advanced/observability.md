# Observability

## Prometheus metrics

The `/metrics` endpoint exposes Prometheus text-format metrics. Scrape it with your Prometheus instance or any compatible collector.

```bash
curl http://localhost:6001/metrics
```

### Gauges (current state)

| Metric | Labels | Description |
|---|---|---|
| `pusher_connections_active` | `app_id` | Currently open WebSocket connections |
| `pusher_channels_active` | `app_id` | Currently occupied channels (at least one subscriber) |

### Counters (monotonically increasing)

| Metric | Labels | Description |
|---|---|---|
| `pusher_connections_total` | `app_id` | All connections accepted since startup |
| `pusher_connections_rejected_total` | `app_id` | Connections rejected because `max_connections` was reached |
| `pusher_messages_published_total` | `app_id`, `channel_type` | Events published via REST API or client events |
| `pusher_messages_received_total` | `app_id` | Raw inbound WebSocket frames from clients |
| `pusher_messages_delivered_total` | `app_id` | Frames delivered to subscribers (broadcast fan-out count) |
| `pusher_messages_dropped_total` | `app_id` | Messages slow clients missed: a client that falls more than `channel_capacity` messages behind on a channel loses those and is disconnected (4100) |
| `pusher_slow_client_disconnects_total` | `app_id` | Connections closed with code 4100 because the client couldn't keep up (SSE streams that fell behind are ended and counted too) |
| `pusher_subscriptions_total` | `app_id`, `channel_type` | Total channel subscription events |
| `pusher_auth_failures_total` | `app_id` | Failed private/presence channel auth attempts |
| `pusher_rate_limit_hits_total` | `app_id` | Inbound messages rejected by the rate limiter |
| `pusher_webhook_deliveries_total` | `status` (`success`\|`failed`) | Webhook delivery attempts |
| `pusher_webhook_queue_overflows_total` | `app_id` | Webhook jobs dropped because the bounded queue was full. Sustained non-zero rate ⇒ raise `webhook_queue_depth` or scale your webhook receiver |
| `pusher_connections_shed_total` | `reason` | Connections refused for capacity reasons. `reason` values: `global_cap` (post-upgrade), `upgrade_refused` (pre-upgrade by `max_total_connections`), `per_ip_cap` (`max_connections_per_ip`), `shutting_down` (during drain). SSE streams count too |

`channel_type` label values: `public`, `private`, `presence`.

## In-process telemetry (Pulse-style)

In addition to Prometheus, the server keeps bounded in-memory ring buffers and rolling windows that power the dashboard's analytics tabs. These are **per-node** and **non-persistent** — they're a built-in operations console, not a metrics store. Use Prometheus for long-term retention and cross-node aggregation.

### What's tracked

| Telemetry | Cap / window | Endpoint |
|---|---|---|
| Recent events tail | last 1000 events | `GET /dashboard/api/recent-events` |
| Recent errors | last 500 errors, classified by `kind` | `GET /dashboard/api/recent-errors` |
| Top channels | snapshot, sorted by subscribers or message activity | `GET /dashboard/api/top-channels` |
| Active connections | every live socket: id / app / IP / age / sub count | `GET /dashboard/api/connections` |
| Throughput history | 60 × 1 s, 60 × 1 m, 24 × 1 h per-app message-rate buckets | `GET /dashboard/api/throughput` |
| Process resources | CPU %, RSS, FD count via `sysinfo` | `GET /dashboard/api/process` |

All endpoints require the admin key in the `X-Admin-Key` header (a key in the URL is not accepted).

### Error kinds

The Errors tab classifies failures into the following kinds. Each is recorded with a timestamp, app id, optional channel and socket id, and a human-readable detail string.

| Kind | When it fires |
|---|---|
| `auth_failure` | HMAC mismatch on private/presence channel subscribe, or a failed `pusher:signin` |
| `rate_limit` | A connection went over `rate_limit` or `max_client_events_per_second` (recorded at most once a second per connection) |
| `payload_too_large` | Inbound WS frame > `max_event_payload_kb` |
| `invalid_json` | Inbound WS frame couldn't be parsed |
| `app_limit_reached` | Per-app `max_connections` or `max_connections_per_ip` exceeded at upgrade time |
| `global_limit_reached` | Process-wide `max_total_connections` exceeded |
| `subscribe_failed` | Bad subscribe data, invalid or too-long name, channel not allowed, presence full, per-conn sub cap, or a client event on a channel the socket isn't subscribed to |
| `webhook_failed` | Webhook delivery failed all its attempts, or the receiver answered 4xx |
| `webhook_overflow` | The webhook queue (shared, or the destination's own) was full; the job was dropped |
| `message_dropped` | A slow client was disconnected (4100, or its SSE stream ended); the entry names the channel and how many messages it missed. More than 50 in the recent window marks the app `degraded` on the dashboard |

### Memory cost

- Events ring: ~250 KB, errors ring: ~75 KB, shared by all apps
- Per-app rings (each app's last 200 events and 200 errors): up to ~80 KB per app, less while the entries are still in the shared rings
- Throughput history: ~250 KB at 100 apps
- Connection registry: ~150 bytes/socket × open connections (= ~150 MB at 1 M connections)

The connection registry is the only one that scales with load; the rest are constant. Total telemetry overhead at idle is well under 1 MB.

### Prometheus scrape config

```yaml
scrape_configs:
  - job_name: pusher-server
    static_configs:
      - targets: ['localhost:6001']
    metrics_path: /metrics
    scrape_interval: 15s
```

### Grafana dashboard queries

```promql
# Active connections per app
pusher_connections_active

# Message delivery rate (last 1m)
rate(pusher_messages_delivered_total[1m])

# Slow clients disconnected per minute
rate(pusher_slow_client_disconnects_total[1m]) * 60

# Auth failure rate
rate(pusher_auth_failures_total[5m])

# Webhook success ratio
rate(pusher_webhook_deliveries_total{status="success"}[5m])
/ rate(pusher_webhook_deliveries_total[5m])

# Connection rejection rate
rate(pusher_connections_rejected_total[1m])

# Capacity shedding (alert if non-zero for sustained periods)
rate(pusher_connections_shed_total[1m])

# Webhook back-pressure
rate(pusher_webhook_queue_overflows_total[1m])
```

---

## Structured logging

### Log format

Set `log_format` in `config.json`:

```json
{
  "log_format": "json"
}
```

JSON output (one object per line, suitable for Loki, Datadog, CloudWatch):

```jsonl
{"timestamp":"2025-05-06T07:00:00Z","level":"INFO","target":"pusher_server","fields":{"message":"connect","socket_id":"123456.654321","app":"app-1"}}
{"timestamp":"2025-05-06T07:00:01Z","level":"INFO","target":"pusher_server::channel::manager","fields":{"message":"subscribed","socket_id":"123456.654321","channel":"app-1/my-channel"}}
```

Pretty output (default, for local development):

```
2025-05-06T07:00:00Z  INFO pusher_server: connect socket=123456.654321 app=app-1
```

### Log levels

Controlled by the `RUST_LOG` environment variable:

```bash
# Everything
RUST_LOG=trace

# Recommended for production
RUST_LOG=info

# Only errors
RUST_LOG=error

# Per-module granularity
RUST_LOG=info,pusher_server::connection::actor=debug
```

---

## Request tracing

Every HTTP request receives an `X-Request-ID` header:

- If the client sends `X-Request-ID`, it is echoed back in the response
- If absent, a random 32-character hex ID is generated

This enables distributed tracing through your stack without a full tracing backend.

### Nginx pass-through

```nginx
proxy_set_header X-Request-ID $http_x_request_id;
add_header       X-Request-ID $upstream_http_x_request_id;
```

---

## Health and stats endpoints

### GET /health

Simple liveness check. Returns `200` as long as the server is running.

```json
{ "status": "ok", "timestamp": "2025-05-06T07:00:00Z" }
```

Use this for load balancer health checks and Kubernetes probes.

### GET /stats

Per-app connection and channel counts. Reflects the local node only.

```json
{
  "timestamp": "2025-05-06T07:00:00Z",
  "total_connections": 1024,
  "apps": [
    {
      "app_id": "app-1",
      "channels": 42,
      "connections": 1024
    }
  ]
}
```

---

## Alerting recommendations

| Alert | Expression | Severity |
|---|---|---|
| Slow clients being disconnected | `rate(pusher_slow_client_disconnects_total[5m]) > 1` | Warning |
| Connections near limit | `pusher_connections_active / {max_connections} > 0.9` | Warning |
| Auth failures spike | `rate(pusher_auth_failures_total[5m]) > 10` | Warning |
| Webhook failures | `rate(pusher_webhook_deliveries_total{status="failed"}[5m]) > 1` | Warning |
| Server down | `up{job="pusher-server"} == 0` | Critical |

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
| `pusher_messages_dropped_total` | `app_id` | Frames dropped because a subscriber's buffer was full |
| `pusher_subscriptions_total` | `app_id`, `channel_type` | Total channel subscription events |
| `pusher_auth_failures_total` | `app_id` | Failed private/presence channel auth attempts |
| `pusher_rate_limit_hits_total` | `app_id` | Inbound messages rejected by the rate limiter |
| `pusher_webhook_deliveries_total` | `status` (`success`\|`failed`) | Webhook delivery attempts |
| `pusher_webhook_queue_overflows_total` | `app_id` | Webhook jobs dropped because the bounded queue was full. Sustained non-zero rate ⇒ raise `webhook_queue_depth` or scale your webhook receiver |
| `pusher_connections_shed_total` | `reason` | Connections refused for capacity reasons. `reason` values: `global_cap` (post-upgrade), `upgrade_refused` (pre-upgrade by `max_total_connections`), `shutting_down` (during drain) |

`channel_type` label values: `public`, `private`, `presence`.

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

# Drop rate (slow consumers)
rate(pusher_messages_dropped_total[1m])
/ rate(pusher_messages_delivered_total[1m])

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

```json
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
| High drop rate | `rate(pusher_messages_dropped_total[5m]) > 100` | Warning |
| Connections near limit | `pusher_connections_active / {max_connections} > 0.9` | Warning |
| Auth failures spike | `rate(pusher_auth_failures_total[5m]) > 10` | Warning |
| Webhook failures | `rate(pusher_webhook_deliveries_total{status="failed"}[5m]) > 1` | Warning |
| Server down | `up{job="pusher-server"} == 0` | Critical |

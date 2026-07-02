# Configuration

Configuration is loaded in this priority order:

1. `PUSHER_CONFIG` environment variable — full JSON string
2. `CONFIG_PATH` environment variable — path to a JSON file
3. `config.json` in the current working directory
4. Individual environment variables (`HOST`, `PORT`, `APP_ID`, …)

## Full reference

```json
{
  "host": "0.0.0.0",
  "port": 6001,
  "log_format": "pretty",

  "apps": [
    {
      "id": "app-1",
      "key": "app-key-1",
      "secret": "app-secret-1",
      "name": "My App",
      "max_connections": 10000,
      "enable_client_messages": true,
      "enabled": true,
      "webhooks": [
        {
          "url": "https://yourapp.com/pusher/webhook",
          "event_types": ["channel_occupied", "channel_vacated", "member_added", "member_removed"]
        }
      ]
    }
  ],

  "rate_limit": {
    "enabled": true,
    "max_messages_per_second": 200
  },

  "tls": {
    "enabled": false,
    "cert_path": "/etc/ssl/certs/server.crt",
    "key_path": "/etc/ssl/private/server.key"
  },

  "worker_threads": null,
  "channel_capacity": 128,
  "client_message_buffer": 32,
  "activity_timeout_secs": 120,
  "max_subscriptions_per_connection": 100,
  "max_channel_name_length": 200,
  "max_event_channels_at_once": 100,
  "max_event_name_length": 200,
  "max_event_payload_kb": 100,
  "max_presence_members": 100,
  "webhook_queue_depth": 10000,
  "webhook_concurrency": 16,

  "max_total_connections": 0,
  "shutdown_grace_period_secs": 30,

  "admin": {
    "enabled": true,
    "key": "${ADMIN_KEY}"
  }
}
```

## Field reference

### Server

| Field | Type | Default | Description |
|---|---|---|---|
| `host` | string | `"0.0.0.0"` | Bind address |
| `port` | number | `6001` | TCP port |
| `log_format` | `"pretty"` \| `"json"` | `"pretty"` | `"json"` emits newline-delimited JSON for log aggregators (Loki, Datadog, CloudWatch) |
| `worker_threads` | number \| null | `null` | Tokio worker threads. `null` = one per logical CPU. For 1M connections, pin to physical core count |

### Apps

Each entry in the `apps` array represents an isolated application.

| Field | Type | Default | Description |
|---|---|---|---|
| `id` | string | **required** | Used in REST API paths: `/apps/{id}/events` |
| `key` | string | **required** | Public app key; clients connect using this |
| `secret` | string | **required** | Private HMAC-SHA256 signing secret; never expose to clients |
| `name` | string | **required** | Human-readable label |
| `max_connections` | number | `10000` | Per-app connection cap. Excess connections receive `pusher:error(4004)` |
| `enable_client_messages` | bool | `true` | Allow `client-*` events from WebSocket clients |
| `enabled` | bool | `true` | Set to `false` to disable an app without removing it |
| `webhooks` | array | `[]` | See [Webhooks](/advanced/webhooks) |

### Rate limiting

| Field | Type | Default | Description |
|---|---|---|---|
| `rate_limit.enabled` | bool | `true` | Enable per-connection inbound rate limiting (GCRA algorithm) |
| `rate_limit.max_messages_per_second` | number | `200` | Max inbound WebSocket messages per second per connection |

### Memory and performance tuning

| Field | Type | Default | Description |
|---|---|---|---|
| `channel_capacity` | number | `128` | How many messages a client may fall behind on one channel. Past that it is disconnected with code 4100 (SDKs reconnect with backoff) instead of silently missing messages. Raise it for bursty channels or slow networks; slots hold references to shared payloads, so it costs little memory |
| `client_message_buffer` | number | `32` | Queue for the server's own replies to one connection (subscription results, errors, pongs, cached events). Channel messages don't go through it |
| `activity_timeout_secs` | number | `120` | Told to clients in `connection_established` as the silence after which they should ping. A connection that sends nothing for `2 × activity_timeout_secs` is closed. The server itself pings every 60 s |

### Protocol limits

| Field | Type | Default | Description |
|---|---|---|---|
| `max_subscriptions_per_connection` | number | `100` | Max channels one WebSocket connection can subscribe to |
| `max_channel_name_length` | number | `200` | Max bytes in a channel name |
| `max_event_channels_at_once` | number | `100` | Max channels in a single REST batch broadcast |
| `max_event_name_length` | number | `200` | Max bytes in an event name |
| `max_event_payload_kb` | number | `100` | Max event payload in kilobytes (applies to both REST and WebSocket frames) |
| `max_presence_members` | number | `100` | Max simultaneous members in a presence channel |

### Webhooks

| Field | Type | Default | Description |
|---|---|---|---|
| `webhook_queue_depth` | number | `10000` | Bounded webhook job queue. Overflow is dropped, logged at `warn`, and counted in `pusher_webhook_queue_overflows_total` |
| `webhook_concurrency` | number | `16` | Max concurrent in-flight HTTP webhook deliveries |

### Capacity & shutdown

| Field | Type | Default | Description |
|---|---|---|---|
| `max_total_connections` | number | `0` | Process-wide cap on concurrent WebSockets across all apps. `0` = unlimited. Excess connections are refused at upgrade time with `503` + `Retry-After: 5` so they never allocate per-connection state. Set this *below* the OS file-descriptor ceiling (`ulimit -n`) |
| `shutdown_grace_period_secs` | number | `30` | On `SIGTERM`/`SIGINT` the server signals every connection with Pusher `error(4200)`, stops accepting new ones, and waits up to this many seconds for in-flight messages to drain before exiting |

### Admin dashboard

| Field | Type | Default | Description |
|---|---|---|---|
| `admin.enabled` | bool | `true` | Mount the dashboard at `/dashboard` and the admin API at `/dashboard/api/*` |
| `admin.key` | string \| null | `null` | Key required on admin API requests, in the `X-Admin-Key` header (never accepted in the URL). Required when the dashboard is enabled. Compared in constant time. Supports `${ENV_VAR}` indirection so you can keep the secret out of `config.json` on disk |

## Environment variables

When no config file is present, the server reads individual environment variables for a quick single-app setup:

| Variable | Maps to |
|---|---|
| `HOST` | `host` |
| `PORT` | `port` |
| `APP_ID` | `apps[0].id` |
| `APP_KEY` | `apps[0].key` |
| `APP_SECRET` | `apps[0].secret` |
| `ADMIN_KEY` | `admin.key`; the dashboard is enabled only when this is set |
| `PUSHER_CONFIG` | Full JSON override (highest priority) |
| `CONFIG_PATH` | Path to a JSON config file |
| `RUST_LOG` | Log filter (e.g. `info`, `pusher_server=debug`) |

## Tuning for large connection counts

```json
{
  "worker_threads": 16,
  "max_total_connections": 500000,
  "max_subscriptions_per_connection": 50,
  "activity_timeout_secs": 120
}
```

**System-level requirements:**

```bash
# Increase open file descriptors
ulimit -n 1100000

# Increase kernel TCP buffer limits
sysctl -w net.core.somaxconn=65535
sysctl -w net.ipv4.tcp_max_syn_backlog=65535
sysctl -w net.ipv4.ip_local_port_range="1024 65535"
```

**Memory estimate:** about **15 KB per connection** in the server process, measured with `examples/bench.rs` (10,000 sockets, each subscribed to a channel: ~160 MB RSS). Extrapolated, 100,000 connections need ~1.5 GB and 1M ~15 GB, plus kernel socket buffers; the 1M figure is an extrapolation, not a tested result. Load-test your own hardware before relying on it: see [load testing](/guide/operations#load-testing).

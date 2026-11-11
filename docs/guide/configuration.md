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
| `max_connections` | number | `10000` | Per-app connection cap. Excess connections get `pusher:error` 4004 and close code 4004, so SDKs don't retry in a loop |
| `enable_client_messages` | bool | `true` | Allow `client-*` events from WebSocket clients |
| `max_client_events_per_second` | number | global value | Per-app override of `max_client_events_per_second` |
| `subscription_count` | bool | `false` | Send [`pusher_internal:subscription_count`](/api/websocket-protocol#pusher-internal-subscription-count) to a public or private channel's subscribers when their number changes (at most once a second per channel), and `subscription_count` webhooks, as Pusher does when the feature is on |
| `enabled` | bool | `true` | `false` turns the app off without removing it: new connections get 4003 (SDKs stop retrying), REST calls get `403`, and a reload that disables it closes the app's open connections |
| `webhooks` | array | `[]` | See [Webhooks](/advanced/webhooks) |

### Rate limiting

| Field | Type | Default | Description |
|---|---|---|---|
| `rate_limit.enabled` | bool | `true` | Enable per-connection inbound rate limiting (GCRA algorithm) |
| `rate_limit.max_messages_per_second` | number | `200` | Max inbound WebSocket messages per second per connection. Over it, a message is dropped and the client gets `pusher:error` 4200, at most once a second |
| `max_client_events_per_second` | number | `10` | Max `client-*` events per second per connection, as in Pusher. Extra events are dropped and the sender gets `pusher:error` 4301. Client events also count toward `rate_limit` |

### Memory and performance tuning

| Field | Type | Default | Description |
|---|---|---|---|
| `channel_capacity` | number | `128` | How many messages a client may fall behind on one channel. Past that it is disconnected with code 4100 (SDKs reconnect with backoff) instead of silently missing messages. Raise it for bursty channels or slow networks; slots hold references to shared payloads, so it costs little memory |
| `client_message_buffer` | number | `32` | Queue for the server's own replies to one connection (subscription results, errors, pongs, cached events). Channel messages don't go through it |
| `tcp_nodelay` | bool | `true` | Send each message as soon as it's written (TCP_NODELAY), for the lowest latency. `false` lets the kernel hold small writes until the previous one is acknowledged (Nagle's algorithm), so it sends fewer, larger packets: on the [laptop benchmark](/guide/operations#load-testing), 495 000 instead of ~200 000 messages/s without loss, but p99 latency around 1 s instead of ~40 ms |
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
| `webhook_queue_depth` | number | `10000` | Bounded webhook job queue. When it's full, new jobs are dropped, counted in `pusher_webhook_queue_overflows_total` and listed in the dashboard's Errors. Each destination URL also has its own queue of 1 024 jobs |
| `webhook_concurrency` | number | `16` | Max webhook deliveries in flight. One destination URL gets at most a quarter of them (at least 1), and a webhook waiting to retry holds none, so a slow or dead endpoint can't hold up other apps' webhooks |

### Capacity & shutdown

| Field | Type | Default | Description |
|---|---|---|---|
| `max_total_connections` | number | `0` | Process-wide cap on concurrent WebSockets across all apps. `0` = unlimited. Excess connections are refused at upgrade time with `503` + `Retry-After: 5` so they never allocate per-connection state. Set this *below* the OS file-descriptor ceiling (`ulimit -n`) |
| `shutdown_grace_period_secs` | number | `30` | On `SIGTERM`/`SIGINT` the server sends every connection Pusher `error(4200)`, refuses new ones (`503`), ends SSE streams, and exits as soon as every connection has closed, after this many seconds at most. `0` exits without waiting |

### Admin dashboard

| Field | Type | Default | Description |
|---|---|---|---|
| `admin.enabled` | bool | `true` | Mount the dashboard at `/dashboard` and the admin API at `/dashboard/api/*` |
| `admin.key` | string \| null | `null` | Key required on admin API requests, in the `X-Admin-Key` header (never accepted in the URL). Required when the dashboard is enabled. Compared in constant time. Supports `${ENV_VAR}` indirection so you can keep the secret out of `config.json` on disk |

## Validation

The config is checked at startup, and again on every reload. An invalid config stops the server from starting; an invalid reload is logged and ignored, so the running apps stay as they were.

| Field | Allowed |
|---|---|
| `channel_capacity`, `client_message_buffer` | 1 – 65 536 |
| `activity_timeout_secs` | 1 – 86 400 |
| `max_subscriptions_per_connection` | 1 – 100 000 |
| `max_channel_name_length`, `max_event_name_length` | 1 – 1 024 |
| `max_event_channels_at_once` | 1 – 10 000 |
| `max_event_payload_kb` | 1 – 10 240 |
| `webhook_queue_depth` | 1 – 1 000 000 |
| `webhook_concurrency` | 1 – 1 024 |
| `shutdown_grace_period_secs` | 0 – 3 600 |
| `worker_threads` (when set) | 1 – 1 024 |
| `max_client_events_per_second` (global and per app) | 1 – 10 000 |
| `rate_limit.max_messages_per_second` (global and per app) | at least 1 when `rate_limit.enabled` |
| App `id` and `key` | unique; letters, digits and `. _ ~ -`, at most 128 characters (they appear in URLs and signed strings) |
| `viewer_key`, `channel_allow` entries | not empty |
| Webhook `url` | an `http://` or `https://` URL |
| Webhook `event_types` | not empty; each one of `channel_occupied`, `channel_vacated`, `member_added`, `member_removed`, `client_event`, `cache_miss`, `subscription_count` |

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

**Memory estimate:** about **6 KB per connection** on top of ~13 MB for the process, measured with `examples/bench.rs` (10,000 sockets, each subscribed to a channel: ~70 MB peak RSS). Extrapolated, 100,000 connections need ~600 MB and 1M ~6 GB, plus kernel socket buffers; the 1M figure is an extrapolation, not a tested result. Load-test your own hardware before relying on it: see [load testing](/guide/operations#load-testing).

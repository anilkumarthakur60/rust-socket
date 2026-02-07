# Redis & Horizontal Scaling

By default, each pusher-server node only broadcasts to its own in-memory subscribers. To fan out events across multiple nodes, enable the Redis pub/sub adapter.

## How it works

```
Node A                Node B                Node C
  │                     │                     │
  │  REST POST /events   │                     │
  │◀──────────────────  │                     │
  │                     │                     │
  │──── PUBLISH ────────────────────────────▶ Redis
  │                     │◀── SUBSCRIBE msg ───┤
  │                     │                     │◀── SUBSCRIBE msg
  │                     │                     │
  │  local fans out     │  local fans out     │  local fans out
```

Every node subscribes to the same Redis channel. When any node receives a REST broadcast, it publishes a `RedisEnvelope` to Redis. Every node (including the publisher) receives it and fans it out to local subscribers.

## Configuration

```json
{
  "redis": {
    "enabled": true,
    "url": "redis://127.0.0.1:6379",
    "channel": "pusher:broadcast",
    "max_backoff_secs": 30
  }
}
```

| Field | Default | Description |
|---|---|---|
| `enabled` | `false` | Must be `true` to activate the adapter |
| `url` | `redis://127.0.0.1:6379` | Redis URL. Use `rediss://` for TLS |
| `channel` | `pusher:broadcast` | Redis pub/sub channel. Use separate channels for isolated clusters |
| `max_backoff_secs` | `30` | Maximum reconnect delay (jittered exponential backoff from 1 s) |

## Redis URL formats

```
# Plain
redis://127.0.0.1:6379

# With password
redis://:password@127.0.0.1:6379

# With database
redis://127.0.0.1:6379/1

# TLS (Redis 6+ with TLS enabled)
rediss://127.0.0.1:6380

# Sentinel (not yet supported — use a proxy like Envoy or HAProxy)
```

## Redis Cluster

Redis Cluster is not directly supported. Use a single Redis instance (with replicas for HA) or Redis Sentinel behind a proxy.

For very high event throughput, use Redis Cluster with a fixed hash slot — publish and subscribe to the same key `{pusher}:broadcast` (braces force the same slot).

## Envelope format

Each message published to Redis is a JSON object:

```json
{
  "app_id": "app-1",
  "channel": "my-channel",
  "payload": "{\"event\":\"my-event\",\"channel\":\"my-channel\",\"data\":\"{}\"}",
  "exclude_socket_id": "123456.654321"
}
```

`exclude_socket_id` is forwarded across nodes so that client events are not echoed back to the originating socket, even when it is on a different node.

## Reconnection behaviour

The subscriber loop uses exponential backoff with jitter:

```
attempt 1: 1 s
attempt 2: 2 s + jitter
attempt 3: 4 s + jitter
...
max: max_backoff_secs (default 30 s)
```

During a Redis outage, broadcast events fall back to local-only delivery automatically with a warning log.

## Deployment example (Docker Compose)

```yaml
version: '3.9'

services:
  pusher-1:
    build: .
    ports: ["6001:6001"]
    volumes:
      - ./config.json:/app/config.json:ro
    depends_on: [redis]

  pusher-2:
    build: .
    ports: ["6002:6001"]
    volumes:
      - ./config.json:/app/config.json:ro
    depends_on: [redis]

  redis:
    image: redis:7-alpine

  nginx:
    image: nginx:alpine
    ports: ["80:80"]
    volumes:
      - ./nginx.conf:/etc/nginx/nginx.conf:ro
    depends_on: [pusher-1, pusher-2]
```

```json
{
  "redis": {
    "enabled": true,
    "url": "redis://redis:6379"
  }
}
```

## Channel introspection in multi-node mode

`/apps/{id}/channels` and `/apps/{id}/channels/{name}/users` only reflect connections on the **local node**. For a global view, either:

- Route all introspection requests to a single designated node
- Use an external store (Redis Hash) to track global presence state (not yet built-in)

## Monitoring Redis health

Check Redis connectivity via `pusher_connections_active` — if the metric drops to 0 across all nodes but Redis is unreachable, the subscriber loop is retrying.

Logs to watch:

```
WARN redis listener error: ..., reconnecting in 4s
INFO Redis subscribed to 'pusher:broadcast'
WARN Redis publish error: ..., falling back to local
```

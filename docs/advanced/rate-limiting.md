# Rate Limiting

pusher-server includes per-connection inbound rate limiting to prevent a single misbehaving client from overwhelming the server.

## How it works

Rate limiting uses the **GCRA (Generic Cell Rate Algorithm)** provided by the [`governor`](https://docs.rs/governor) crate. GCRA is a leaky-bucket variant that:

- Allows short bursts up to the configured rate
- Rejects excess messages immediately (no queuing)
- Recovers smoothly after a burst — no "cliff" effect

Each WebSocket connection gets its own independent rate limiter. Limiting one connection does not affect others.

## Configuration

```json
{
  "rate_limit": {
    "enabled": true,
    "max_messages_per_second": 200
  }
}
```

| Field | Default | Description |
|---|---|---|
| `enabled` | `true` | Set `false` to disable globally |
| `max_messages_per_second` | `200` | Max inbound WebSocket frames per second per connection |

## Behaviour when limit is hit

When a connection exceeds the rate limit:

1. The message is dropped (not queued)
2. The client receives `pusher:error(4200, "Rate limit exceeded")`, at most once a second, so a flooding client doesn't get a flood of errors back
3. `pusher_rate_limit_hits_total{app_id}` is incremented for every dropped message

The connection stays open — rate limiting is not a ban.

## Per-app limits

An app's own `rate_limit` replaces the global one for that app's connections, so a chatty app gets its own budget, or none:

```json
{
  "id": "trusted-app",
  "rate_limit": { "enabled": false }
}
```

A changed per-app `rate_limit` applies to open connections after a reload. The global `rate_limit` needs a restart.

## Client events

`client-*` events have their own, lower limit, because each one fans out to every subscriber of the channel: 10 per second per connection by default, as in Pusher.

```json
{
  "max_client_events_per_second": 10,
  "apps": [{ "id": "game", "max_client_events_per_second": 30 }]
}
```

Over the limit, the event is dropped and the sender gets `pusher:error(4301, "Client event rejected due to rate limit")`, at most once a second. Each dropped event counts in `pusher_rate_limit_hits_total`. Client events also count toward the general `rate_limit`.

## Monitoring

```bash
# Rate limit hit rate
curl -s http://localhost:6001/metrics | grep rate_limit
# pusher_rate_limit_hits_total{app_id="app-1"} 42
```

```promql
# Hits per second (5m window)
rate(pusher_rate_limit_hits_total[5m])
```

A consistent non-zero rate suggests a client is misbehaving. Check whether a legitimate client needs a higher limit.

## Client-side best practices

The Pusher JS SDK does not enforce a client-side rate limit. If you control the client code:

```js
// Debounce rapid events (e.g. typing indicators)
import { debounce } from 'lodash'

const sendTyping = debounce(() => {
  channel.trigger('client-typing', { typing: true })
}, 200) // at most 5/s, under the 10/s client-event limit
```

## Message size limit

In addition to rate limiting, every inbound WebSocket frame is checked against `max_event_payload_kb` (default `100 KB`). Oversized frames are rejected with `pusher:error(4201, "Message too large")`.

This applies to all message types — `pusher:subscribe` data, `client-*` events, and `pusher:ping/pong`.

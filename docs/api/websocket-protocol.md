# WebSocket Protocol

pusher-server implements the [Pusher Channels WebSocket Protocol](https://pusher.com/docs/channels/library_auth_reference/pusher-websockets-protocol) (version 7).

## Connection

Connect to:

```
ws://host:6001/app/{app_key}
```

Or with TLS (via reverse proxy):

```
wss://your-domain.com/app/{app_key}
```

Optional query parameters:

| Parameter | Description |
|---|---|
| `protocol` | Protocol version. Always `7` |
| `client` | Client library name (informational) |
| `version` | Client library version (informational) |

---

## Connection lifecycle

```
Client                          Server
  │                               │
  │── TCP + WebSocket upgrade ──▶ │
  │                               │
  │◀── pusher:connection_established ──
  │    { socket_id, activity_timeout } │
  │                               │
  │── pusher:subscribe ──────────▶ │
  │◀── pusher_internal:subscription_succeeded ──
  │                               │
  │    ... messages flow ...      │
  │                               │
  │── pusher:ping ───────────────▶ │
  │◀── pusher:pong ───────────────  │
  │                               │
  │── pusher:unsubscribe ────────▶ │
  │                               │
  │── pusher:close / TCP close ──▶ │
```

---

## Server → Client events

As in the Pusher protocol, connection, subscription and presence events carry `data` as a **JSON-encoded string** (decode it with `JSON.parse`). Error events carry a plain object. The Pusher SDKs handle both automatically.

### pusher:connection_established

Sent immediately after the WebSocket handshake.

```json
{
  "event": "pusher:connection_established",
  "data": "{\"socket_id\":\"123456789.987654321\",\"activity_timeout\":120}"
}
```

| Field | Description |
|---|---|
| `socket_id` | Unique identifier for this connection. Use this for channel auth |
| `activity_timeout` | Seconds of silence before the server sends `pusher:ping` |

---

### pusher_internal:subscription_succeeded

Sent after a successful `pusher:subscribe`.

```json
{
  "event": "pusher_internal:subscription_succeeded",
  "channel": "my-channel",
  "data": "{}"
}
```

For presence channels, `data` encodes the initial member list (one entry per user, even if a user has several connections):

```json
{
  "event": "pusher_internal:subscription_succeeded",
  "channel": "presence-room",
  "data": "{\"presence\":{\"count\":2,\"ids\":[\"user-1\",\"user-2\"],\"hash\":{\"user-1\":{\"name\":\"Alice\"},\"user-2\":{\"name\":\"Bob\"}}}}"
}
```

---

### pusher_internal:member_added

Sent to all existing members of a presence channel when a new user joins (not for that user's additional tabs/connections).

```json
{
  "event": "pusher_internal:member_added",
  "channel": "presence-room",
  "data": "{\"user_id\":\"user-3\",\"user_info\":{\"name\":\"Carol\"}}"
}
```

---

### pusher_internal:member_removed

Sent when a user's last connection leaves a presence channel.

```json
{
  "event": "pusher_internal:member_removed",
  "channel": "presence-room",
  "data": "{\"user_id\":\"user-3\"}"
}
```

---

### pusher:ping

Sent by the server when the connection has been silent for `activity_timeout` seconds. The client must respond with `pusher:pong` within the same timeout window.

```json
{
  "event": "pusher:ping"
}
```

---

### pusher:pong

Response to a client `pusher:ping`.

```json
{
  "event": "pusher:pong",
  "data": "{}"
}
```

---

### pusher:error

Sent when the server rejects an operation or encounters a fatal error.

```json
{
  "event": "pusher:error",
  "data": {
    "code": 4004,
    "message": "Connection limit exceeded"
  }
}
```

| Code | Meaning |
|---|---|
| `4004` | Over a limit: the app's `max_connections`, `max_connections_per_ip`, or `max_subscriptions_per_connection` |
| `4009` | `pusher:signin` failed (bad signature or invalid `user_data`). The connection is then closed with code 4009 |
| `4100` | Server over its `max_total_connections` cap, retry later |
| `4200` | Invalid JSON, invalid subscribe data, rate limit exceeded, or server restarting (reconnect) |
| `4201` | Inbound message larger than `max_event_payload_kb` |
| `4301` | Client events are disabled for this app |

Frames more than 16 KB over `max_event_payload_kb` are refused by the WebSocket layer itself, which closes the connection.

### pusher:signin_success

Reply to a valid [`pusher:signin`](#pusher-signin). `data` (a JSON-encoded string) echoes the signed `user_data`:

```json
{
  "event": "pusher:signin_success",
  "data": "{\"user_data\":\"{\\\"id\\\":\\\"42\\\",\\\"name\\\":\\\"Ada\\\"}\"}"
}
```

pusher-js then subscribes to `#server-to-user-42` automatically.

### pusher:cache_miss

Sent right after `subscription_succeeded` on a [cache channel](/api/channels#cache-channels) that has no cached event. When there is one, that event is sent instead.

```json
{
  "event": "pusher:cache_miss",
  "channel": "cache-btc-usd"
}
```

### pusher:subscription_error

Sent when a channel subscription fails.

```json
{
  "event": "pusher:subscription_error",
  "channel": "private-my-channel",
  "data": {
    "type": "AuthError",
    "error": "Invalid auth signature",
    "status": 403
  }
}
```

---

## Client → Server events

### pusher:subscribe

```json
{
  "event": "pusher:subscribe",
  "data": {
    "channel": "my-channel",
    "auth": "app-key-1:signature",
    "channel_data": "{\"user_id\":\"user-1\",\"user_info\":{}}"
  }
}
```

| Field | Required for | Description |
|---|---|---|
| `channel` | All | Channel name to subscribe to |
| `auth` | Private, presence | `app_key:HMAC_signature` |
| `channel_data` | Presence | JSON string with `user_id` and optional `user_info` |

---

### pusher:unsubscribe

A top-level `"channel"` is accepted too.

```json
{
  "event": "pusher:unsubscribe",
  "data": {
    "channel": "my-channel"
  }
}
```

---

### pusher:ping

```json
{
  "event": "pusher:ping"
}
```

---

### pusher:signin

Signs the connection in as a user ([user authentication](/api/authentication#user-authentication)). pusher-js sends it after `pusher.signin()`, with `auth` and `user_data` produced by your backend's user-authentication endpoint.

```json
{
  "event": "pusher:signin",
  "data": {
    "auth": "app-key-1:HMAC_signature",
    "user_data": "{\"id\":\"42\",\"name\":\"Ada\"}"
  }
}
```

| Field | Description |
|---|---|
| `user_data` | JSON string; must contain `id` (letters, digits and `_-=@,.;`) |
| `auth` | `app_key:HMAC-SHA256(secret, "{socket_id}::user::{user_data}")` |

Success: [`pusher:signin_success`](#pusher-signin-success). Failure: `pusher:error` 4009, then the connection is closed with code 4009.

---

### client-{event}

Client events let one client send a message to all other subscribers of a private or presence channel, without going through the server-side REST API. The originating socket does **not** receive the event back.

```json
{
  "event": "client-typing",
  "channel": "private-conversation-42",
  "data": {
    "user": "Alice",
    "typing": true
  }
}
```

**Requirements:**
- `enable_client_messages: true` in the app config
- Channel must be `private-*` or `presence-*`, and the sending socket must be subscribed to it
- Event name must start with `client-`

---

## Heartbeat

The server sends `pusher:ping` every 60 seconds and closes a connection that has sent nothing for twice `activity_timeout_secs` (240 s by default). Any frame from the client counts as activity.

`connection_established` tells the client the `activity_timeout`; Pusher SDKs send their own `pusher:ping` after that long without traffic, and answer the server's ping with `pusher:pong`. Both are handled automatically by the SDKs.

---

## Close codes

When the server closes a connection on purpose it uses a Pusher close code. Pusher SDKs act on the range: 4000–4099 don't reconnect, 4100–4199 reconnect with backoff, 4200–4299 reconnect immediately.

| Code | When | SDK behaviour |
|---|---|---|
| `4009` | `pusher:signin` failed, or your backend [terminated the user's connections](/api/rest-api#post-apps-app-id-users-user-id-terminate-connections) | Stays disconnected |
| `4100` | The client fell more than `channel_capacity` messages behind on a channel (too slow to keep up). Instead of silently missing messages, it is disconnected | Reconnects with backoff; resync state after reconnecting |

On shutdown (`SIGTERM`) every connection first receives `pusher:error` 4200 ("Server is restarting, please reconnect"), then a normal close.

---

## Connection limits

| Limit | Source | Default |
|---|---|---|
| Max connections per app | `max_connections` in app config | `10 000` |
| Max connections per source IP | `max_connections_per_ip` | off |
| Max connections in total | `max_total_connections` | off |
| Max subscriptions per connection | `max_subscriptions_per_connection` | `100` |
| Max inbound message size | `max_event_payload_kb` | `100 KB` |
| Inbound rate limit | `rate_limit.max_messages_per_second` | `200 msg/s` |
| How far a client may fall behind on a channel before a 4100 close | `channel_capacity` | `128` messages |

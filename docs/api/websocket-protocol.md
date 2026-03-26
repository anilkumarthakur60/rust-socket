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
| `4004` | Connection limit reached for this app |
| `4200` | Invalid JSON or message too large |
| `4201` | Inbound message size exceeds `max_event_payload_kb` |
| `4301` | Client events disabled or payload too large |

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

The server monitors connection activity. If no frame is received for `activity_timeout_secs` (default 120 s), the server sends `pusher:ping`. If another `activity_timeout_secs` passes with no response, the connection is closed as stale.

**Client responsibility:** respond to `pusher:ping` with `pusher:pong`. Most Pusher SDKs handle this automatically.

---

## Connection limits

| Limit | Source | Default |
|---|---|---|
| Max connections per app | `max_connections` in app config | `10 000` |
| Max subscriptions per connection | `max_subscriptions_per_connection` | `100` |
| Max inbound message size | `max_event_payload_kb` | `100 KB` |
| Inbound rate limit | `rate_limit.max_messages_per_second` | `200 msg/s` |

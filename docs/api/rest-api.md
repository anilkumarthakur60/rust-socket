# REST API

All REST endpoints use Pusher's HTTP API signature scheme. Every request must include authentication query parameters signed with the app secret.

## Authentication

Every REST request must carry these query parameters:

| Parameter | Description |
|---|---|
| `auth_key` | The app `key` |
| `auth_timestamp` | Unix timestamp (seconds). Must be within ±600 s of server time |
| `auth_version` | Always `"1.0"` |
| `body_md5` | MD5 hex digest of the raw request body. Required whenever the body is non-empty |
| `auth_signature` | HMAC-SHA256 of `METHOD\nPATH\nQUERY_STRING` |

`auth_key` must equal the app's key and `auth_timestamp` is required. The signed query string contains **every** query parameter except `auth_signature` (including e.g. `filter_by_prefix` and `info`), keys lowercased, sorted alphabetically, joined as `key=value` with `&`. This matches the official Pusher server libraries.

The same rules apply to `POST /apps/{id}/auth`.

### Signing example (bash)

```bash
APP_ID="app-1"
APP_KEY="app-key-1"
APP_SECRET="app-secret-1"
METHOD="POST"
PATH="/apps/${APP_ID}/events"
BODY='{"name":"test","channel":"my-channel","data":"{}"}'

BODY_MD5=$(echo -n "$BODY" | md5sum | awk '{print $1}')
TS=$(date +%s)

# Sort params alphabetically, join with &
QS="auth_key=${APP_KEY}&auth_timestamp=${TS}&auth_version=1.0&body_md5=${BODY_MD5}"
TO_SIGN="${METHOD}\n${PATH}\n${QS}"
SIG=$(echo -en "$TO_SIGN" | openssl dgst -sha256 -hmac "$APP_SECRET" | awk '{print $2}')

curl -X POST "http://localhost:6001${PATH}?${QS}&auth_signature=${SIG}" \
  -H "Content-Type: application/json" \
  -d "$BODY"
```

---

## POST /apps/{app_id}/events

Broadcast a single event to one or more channels.

### Request body

```json
{
  "name": "my-event",
  "channel": "my-channel",
  "data": "{\"message\":\"hello\"}",
  "socket_id": "123456.654321",
  "info": "subscription_count,user_count"
}
```

| Field | Type | Required | Description |
|---|---|:---:|---|
| `name` | string | ✅ | Event name, at most `max_event_name_length` (200). Must not start with `pusher:` or `pusher_internal:` |
| `data` | string | ✅ | Event payload. Must be a JSON string, at most `max_event_payload_kb` (default 100 KB) |
| `channel` | string | one of | Target channel name (see [naming rules](/api/channels#channel-naming-rules)) |
| `channels` | string[] | one of | Target multiple channels (max `max_event_channels_at_once`) |
| `socket_id` | string | No | Exclude this socket from receiving the event |
| `info` | string | No | Comma-separated attributes to return per channel: `subscription_count`, `user_count` (presence channels only) |

### Response

`{}`, or with `info`:

```json
{
  "channels": {
    "presence-room-1": { "subscription_count": 3, "user_count": 2 },
    "news": { "subscription_count": 120 }
  }
}
```

### Send to a user

Publish to `#server-to-user-{user_id}` to reach every connection [signed in](/api/authentication#user-authentication) as that user, whatever channels they are subscribed to. This is what the Pusher server libraries' `sendToUser(userId, event, data)` does:

```json
{ "name": "notification", "channel": "#server-to-user-42", "data": "{\"text\":\"Your order shipped\"}" }
```

User channels are always allowed, even when the app has a `channel_allow` list. Other `#`-prefixed names are rejected.

### Cache channels

Publishing to a [cache channel](/api/channels#cache-channels) (`cache-`, `private-cache-`, …) also stores the event for 30 minutes, so later subscribers receive it on subscribe.

### Errors

| Status | Error | Cause |
|---|---|---|
| `400` | `Invalid event name` | Empty, too long, or a reserved `pusher:` / `pusher_internal:` name |
| `400` | `Invalid channel name` | Breaks the [naming rules](/api/channels#channel-naming-rules) or is longer than `max_channel_name_length` |
| `400` | `Too many channels` | `channels` array exceeds `max_event_channels_at_once` |
| `401` | `Unauthorized` | A channel is outside the app's `channel_allow` list |
| `413` | `Event data exceeds N KB` | `data` is larger than `max_event_payload_kb` |
| `403` | `Invalid signature` | HMAC mismatch or `body_md5` mismatch |
| `401` | `Unauthorized` | `auth_timestamp` outside ±600 s window |
| `403` | `App is disabled` | The app has `enabled: false` (checked after the signature, on every REST endpoint) |
| `404` | `App not found` | Unknown `app_id` |

---

## POST /apps/{app_id}/batch_events

Broadcast multiple events in a single HTTP call.

### Request body

```json
{
  "batch": [
    {
      "name": "event-one",
      "channel": "channel-a",
      "data": "{\"value\":1}"
    },
    {
      "name": "event-two",
      "channel": "channel-b",
      "data": "{\"value\":2}",
      "socket_id": "123456.654321"
    }
  ]
}
```

At most **10 events** per batch (`400` otherwise). Each event's `data` has the same `max_event_payload_kb` cap as `/events`, so a batch body can be up to ~10× larger than a single-event body.

Every event is validated before any is published: if one event is invalid, the whole batch is rejected and nothing is delivered. Otherwise events are broadcast in the order given.

### Response

`{}`, or, when any event has `info`, one attribute object per event in order (`{}` for events without `info`):

```json
{ "batch": [ { "user_count": 2 }, {} ] }
```

---

## GET /apps/{app_id}/channels

List all occupied channels for an app.

### Query parameters

In addition to the standard auth params:

| Parameter | Description |
|---|---|
| `filter_by_prefix` | Return only channels whose name starts with this prefix |
| `info` | Comma-separated: `subscription_count`, `user_count` (presence only) |

### Example

```bash
curl "http://localhost:6001/apps/app-1/channels?filter_by_prefix=presence-&info=user_count&${AUTH_PARAMS}"
```

### Response

```json
{
  "channels": {
    "presence-room-1": {
      "user_count": 3
    },
    "presence-room-2": {
      "user_count": 1
    }
  }
}
```

---

## GET /apps/{app_id}/channels/{channel_name}

Get info about a specific channel.

### Response

```json
{
  "occupied": true,
  "subscription_count": 5,
  "user_count": 5
}
```

`user_count` is only included for presence channels.

---

## GET /apps/{app_id}/channels/{channel_name}/users

List members of a presence channel.

::: warning Presence channels only
Returns `400` for public or private channels.
:::

### Response

```json
{
  "users": [
    { "id": "user-1" },
    { "id": "user-2" },
    { "id": "user-3" }
  ]
}
```

---

## POST /apps/{app_id}/auth

Sign a channel auth token for a private or presence channel.

This is a **server-to-server** call and must be signed like every other REST request (`auth_key`, `auth_timestamp`, `auth_version`, `body_md5`, `auth_signature`); unsigned requests get `403`. pusher-js never calls it: the browser calls **your** backend's auth endpoint, which checks the user and then signs. Most backends sign locally with their Pusher library and don't need this endpoint at all. See [Authentication](/api/authentication).

### Request body

```json
{
  "socket_id": "123456.654321",
  "channel_name": "private-my-channel",
  "channel_data": null
}
```

For presence channels, include `channel_data`:

```json
{
  "socket_id": "123456.654321",
  "channel_name": "presence-my-channel",
  "channel_data": "{\"user_id\":\"user-42\",\"user_info\":{\"name\":\"Alice\"}}"
}
```

### Response

```json
{
  "auth": "app-key-1:abc123def456..."
}
```

For presence channels:

```json
{
  "auth": "app-key-1:abc123...",
  "channel_data": "{\"user_id\":\"user-42\",\"user_info\":{\"name\":\"Alice\"}}"
}
```

---

## POST /apps/{app_id}/users/{user_id}/terminate_connections

Close every connection [signed in](/api/authentication#user-authentication) as `user_id`, for example on logout, password change or ban. Each socket is closed with code `4009`, which tells Pusher SDKs not to reconnect. Signed like any REST request; the body is `{}`.

This is the Pusher server libraries' `terminateUserConnections(userId)`.

### Response

```json
{}
```

Connections that never signed in are not affected; to cut those off, stop authorizing their private channels.

---

## GET /health

```json
{
  "status": "ok",
  "timestamp": "2025-05-06T07:00:00Z"
}
```

---

## GET /stats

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

## GET /metrics

Prometheus text format metrics. See [Observability](/advanced/observability) for the full metric list.

---

## GET /sse/{app_key}/{channel_name}

Server-Sent Events fallback for environments that cannot use WebSockets (e.g. HTTP/2 proxies that do not support WebSocket upgrades).

**Limitations:**
- Public channels only (no auth)
- Receive-only (cannot send `client-*` events)
- Each SSE connection counts as one subscriber
- Each SSE connection counts toward `max_total_connections`, the app's `max_connections`, and `max_connections_per_ip`. Over a cap → `503` with `Retry-After`
- The app's `channel_allow` list applies (`401` if the channel isn't allowed)
- No user sign-in, so `#server-to-user-` channels are refused (`401`); invalid channel names get `400`
- Unknown app key: `404`; disabled app: `403`
- On a [cache channel](/api/channels#cache-channels) the stream starts with the cached event, if there is one
- The stream ends on server shutdown, when a reload removes or disables the app, and when the client falls `channel_capacity` messages behind (counted in `pusher_slow_client_disconnects_total`, as for WebSockets). `EventSource` reconnects by itself; refetch state you can't afford to miss when it does

```js
const source = new EventSource('http://localhost:6001/sse/my-app-key/my-channel')
source.onmessage = (e) => console.log(JSON.parse(e.data))
```

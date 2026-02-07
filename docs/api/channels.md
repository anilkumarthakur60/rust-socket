# Channels

Channels are the fundamental grouping mechanism. Messages published to a channel are delivered to all current subscribers.

## Channel types

### Public channels

No auth required. Any client can subscribe.

```
my-channel
notifications
live-scores
```

Use public channels for data that anyone can see — live scores, public feeds, news tickers.

### Private channels

Prefix: `private-`

Require a server-signed auth token before the client can subscribe. Use them for per-user or per-resource data.

```
private-orders-42
private-user-{userId}
private-team-{teamId}
```

### Presence channels

Prefix: `presence-`

Like private channels but also maintain a member list. When a user joins or leaves, all current members receive `pusher_internal:member_added` / `member_removed` events. Perfect for "who's online" features.

```
presence-room-{roomId}
presence-document-{docId}
presence-game-{gameId}
```

Each member has a `user_id` (string) and optional `user_info` (arbitrary JSON). `user_id` must be unique within the channel.

**Limits:**
- Max members per channel: `max_presence_members` (default `100`)

### Private encrypted channels

Prefix: `private-encrypted-`

Auth required. Reserved for end-to-end encrypted payloads. pusher-server accepts subscriptions but does not currently perform encryption or decryption — that is handled client-side.

---

## Channel lifecycle

```
First subscriber joins  → channel created → channel_occupied webhook fires
...messages flow...
Last subscriber leaves  → channel destroyed → channel_vacated webhook fires
```

Between `channel_occupied` and `channel_vacated`, the channel exists in memory with an active broadcast ring buffer.

---

## Subscription flow

### 1. Client sends pusher:subscribe

```json
{
  "event": "pusher:subscribe",
  "data": {
    "channel": "my-channel"
  }
}
```

### 2. Server validates

For private/presence channels, the server verifies the HMAC signature in `auth`.

For presence channels, the server also:
- Parses `channel_data` to extract `user_id` and `user_info`
- Adds the member to the presence DashMap
- Broadcasts `pusher_internal:member_added` to all existing subscribers (excluding the new member)
- Checks that `max_presence_members` is not exceeded

### 3. Server responds

```json
{
  "event": "pusher_internal:subscription_succeeded",
  "channel": "presence-room-1",
  "data": {
    "presence": {
      "count": 3,
      "ids": ["user-1", "user-2", "user-42"],
      "hash": {
        "user-1": { "name": "Alice" },
        "user-2": { "name": "Bob" },
        "user-42": { "name": "Carol" }
      }
    }
  }
}
```

---

## Unsubscription

Clients can explicitly unsubscribe:

```json
{
  "event": "pusher:unsubscribe",
  "data": { "channel": "my-channel" }
}
```

Subscriptions are also cleaned up automatically on disconnect.

---

## Channel introspection (REST)

### List channels

```
GET /apps/{app_id}/channels?filter_by_prefix=presence-&info=user_count
```

```json
{
  "channels": {
    "presence-room-1": { "user_count": 3 },
    "presence-room-2": { "user_count": 1 }
  }
}
```

### Single channel

```
GET /apps/{app_id}/channels/presence-room-1
```

```json
{
  "occupied": true,
  "subscription_count": 3,
  "user_count": 3
}
```

### Presence members

```
GET /apps/{app_id}/channels/presence-room-1/users
```

```json
{
  "users": [
    { "id": "user-1" },
    { "id": "user-2" },
    { "id": "user-42" }
  ]
}
```

---

## Channel naming rules

| Rule | Limit |
|---|---|
| Max length | `max_channel_name_length` (default 200) |
| Allowed characters | Letters, numbers, `-`, `_`, `=`, `@`, `,`, `.`, `;` |
| Must match type prefix | `private-`, `presence-`, `private-encrypted-`, or no prefix |
| Cannot contain `\0` | Reserved as internal key separator |

---

## Presence channel member structure

```json
{
  "user_id": "user-42",
  "user_info": {
    "name": "Alice",
    "avatar": "https://example.com/alice.jpg",
    "role": "admin"
  }
}
```

`user_info` is arbitrary JSON. Keep it small — it is broadcast to every existing member when a user joins.

If two connections use the same `user_id` in the same presence channel, both appear in the member list under the same ID. This is expected behavior (e.g., same user logged in on two devices).

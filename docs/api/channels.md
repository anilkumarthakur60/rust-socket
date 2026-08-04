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

Each member has a `user_id` (a string, or a number such as Laravel's default integer ids) and optional `user_info` (arbitrary JSON).

A user who joins from several tabs or devices is one member: they appear once in the member list, `member_added` fires only for their first connection, and `member_removed` only when their last connection leaves.

**Limits:**
- Max members per channel: `max_presence_members` (default `100`)

### Private encrypted channels

Prefix: `private-encrypted-`

Auth required. Reserved for end-to-end encrypted payloads. pusher-server accepts subscriptions but does not currently perform encryption or decryption — that is handled client-side.

### Cache channels

Prefixes: `cache-`, `private-cache-`, `private-encrypted-cache-`, `presence-cache-`

Each cache channel remembers its **last event for 30 minutes**, even while nobody is subscribed. A new subscriber receives that event right after `pusher_internal:subscription_succeeded`, so it starts with the current state instead of waiting for the next update. Typical uses: current price, live score, document status, feature flags.

```
cache-btc-usd
private-cache-order-42
presence-cache-room-1
```

If there is no cached event (nothing published yet, or older than 30 minutes) the subscriber gets `pusher:cache_miss` instead, and a [`cache_miss` webhook](/advanced/webhooks) fires if configured, so your backend can publish the current state.

Auth works exactly like the non-cache variant (`private-cache-` needs a signature, `presence-cache-` also tracks members). Both REST publishes and client events are cached.

### User channels

Name: `#server-to-user-{user_id}`

One per signed-in user, used to send a message to **every connection of that user** (all tabs and devices). A connection can only subscribe to the user channel of the user it signed in as with [`pusher:signin`](/api/websocket-protocol#pusher-signin); pusher-js does this automatically after `pusher.signin()`. Your backend publishes to it with the normal events endpoint (the Pusher server libraries' `sendToUser`). See [user authentication](/api/authentication#user-authentication).

Any other name starting with `#` is reserved and rejected.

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
- Parses `channel_data` to extract `user_id` and `user_info`. Without a valid `user_id` (a non-empty string or a number) the subscribe fails with `pusher:subscription_error`
- Adds the member to the presence DashMap
- Broadcasts `pusher_internal:member_added` to all existing subscribers (excluding the new member)
- Checks that `max_presence_members` is not exceeded

### 3. Server responds

`data` is sent as a JSON-encoded string, as the Pusher protocol specifies (SDKs decode it for you). Decoded, a presence channel's looks like this:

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

For cache channels the cached event (or `pusher:cache_miss`) follows immediately.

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

Enforced on subscribe, REST publish and SSE (the same rules hosted Pusher applies):

| Rule | Limit |
|---|---|
| Max length | `max_channel_name_length` (default 200) |
| Allowed characters | ASCII letters, digits, `-`, `_`, `=`, `@`, `,`, `.`, `;` |
| `#` | Only as the `#server-to-user-` prefix of a [user channel](#user-channels) |
| Type | Set by the prefix: `private-`, `presence-`, `private-encrypted-`, the `cache-` variants, or none (public) |

A subscribe with an invalid name gets `pusher:subscription_error`; a REST publish gets `400`.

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

If two connections use the same `user_id` in the same presence channel (the same user on two devices), the user is listed once and counted once. The other members see `member_removed` only after both connections have left.

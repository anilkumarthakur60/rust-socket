# Debug Console

The Debug Console is a built-in WebSocket tester at `/dashboard` → **Develop** → **Debug Console**. It connects, subscribes, and publishes from your browser against the same server you're already running, with auth signing handled server-side. The kind of console Pusher charges for in their hosted dashboard, included with this server.

::: warning Opt-in
Publishing and private/presence subscribes need `"admin": { "debug_console": true }` in `config.json` (restart to apply). It is **off by default**: with it off, a leaked admin key can only read the dashboard and can't push events to your users. Only the global admin key can use these endpoints, never a per-app `viewer_key`. Public-channel subscribes work either way.
:::

## When to reach for it

- "I changed my channel name and now nothing arrives" — connect from the dashboard, subscribe to the same channel, publish a test event. If it round-trips here, the bug is in your client SDK setup, not the server.
- "Is my private channel auth working?" — the dashboard will sign the auth server-side and send the subscribe; if it fails you'll see `auth_failure` show up in the Errors tab in real time.
- "What does the wire protocol actually look like?" — every inbound and outbound frame is shown verbatim with arrows.

## Layout

```
┌─── Connection ──────────────────┐ ┌─── Subscribe ──────────┐
│ App: [pick app ▼]                │ │ Channel: [_________]   │
│                                  │ │ [Subscribe]            │
│ Status: ● connected              │ │                        │
│ socket: 612884726.823196119      │ │ Subscribed:            │
│                                  │ │  · chat-1            × │
│ [Connect] [Disconnect]           │ │  · presence-room     × │
└──────────────────────────────────┘ └────────────────────────┘

┌─── Publish (REST) ─────────────────────────────────────────┐
│ Channel:  [my-channel______________]                        │
│ Event:    [my-event________________]                        │
│ Data:     [{"hello": "world"}________________________]      │
│ [Publish] → delivered to 1                                  │
└─────────────────────────────────────────────────────────────┘

┌─── Frame log ────────────────────────[autoscroll ✓] [Clear]─┐
│ 14:23:12 i  connecting → ws://localhost:6001/app/my-key     │
│ 14:23:12 i  WebSocket open                                  │
│ 14:23:12 ←  {"event":"pusher:connection_established",...}   │
│ 14:23:14 →  {"event":"pusher:subscribe","data":{...}}       │
│ 14:23:14 ←  {"event":"pusher_internal:subscription_succ..."}│
│ 14:23:18 ←  {"event":"my-event","channel":"my-channel",...} │
└─────────────────────────────────────────────────────────────┘
```

## How auth works

Connecting to a public channel is unremarkable: the browser opens `ws://your-host:6001/app/{key}` directly. But subscribing to a `private-` or `presence-` channel needs an HMAC-SHA256 signature over `{socket_id}:{channel_name}` — and you do **not** want to embed the app secret in the dashboard's JavaScript bundle.

So the Debug Console asks the server to sign for it:

1. The dashboard POSTs `{ app_id, socket_id, channel, channel_data }` to `POST /dashboard/api/sign`.
2. That endpoint requires the admin key (which the dashboard already has), looks up the app's secret server-side, and computes the signature with `crypto::sign_channel_auth`.
3. The server returns `{ "auth": "appkey:hexsig" }`.
4. The dashboard sends a normal `pusher:subscribe` frame with that auth blob — exactly what a real client SDK would send after talking to its own auth backend.

For presence channels, the dashboard auto-generates a debug `user_id` and `user_info` — you'll see the entry appear in the channel's presence list. (You can see it on the **Channels** tab → expand the channel → user list.)

## How publishing works

Publishing through the standard Pusher REST API requires HMAC over the path + sorted query string + body MD5 — a small amount of ceremony. Since the Debug Console is already admin-authenticated, it uses a shortcut: `POST /dashboard/api/publish` with `{ app_id, channel, event, data }`. The handler trusts the admin key (compared in constant time) and publishes directly, skipping the Pusher signature dance. The same limits as REST `/events` apply (event name length, `max_event_payload_kb`, the app's `channel_allow`).

This means you can paste arbitrary JSON in the Data field and get an immediate broadcast — no signing, no curl.

The "delivered to N" count in the success message is the number of subscribers the broadcast went out to (i.e. `tokio::broadcast::Sender::send` return value).

## Frame log

Every WebSocket frame is logged with a direction marker and a timestamp:

| Symbol | Meaning |
|:---:|---|
| `→` | Sent by the dashboard (subscribe, unsubscribe, pong) |
| `←` | Received from the server (`connection_established`, `subscription_succeeded`, broadcasts, `ping`) |
| `i` | Informational (`connecting`, `WebSocket open`, `closed`) |
| `!` | Error (auth sign failure, connect rejection) |

The log is capped at 500 entries — a chatty channel can't grow it without bound. **Auto-scroll** sticks to the latest entry; uncheck it to read up the page without it scrolling away. **Clear** wipes the log without affecting the connection.

If the server sends `pusher:ping` (heartbeat), the dashboard automatically responds with `pusher:pong`. Both frames appear in the log.

## Tips

**Inspect a real client's traffic** — open the dashboard in one tab and your app in another. Subscribe to the same channel; every event the real client receives also lands in the Debug Console's log.

**Test rate limiting** — paste a long JSON payload, click Publish many times fast. The Errors tab will start filling with `rate_limit` entries; the Frame log will show the server-sent error frames.

**Test connection limits** — set `max_connections: 1` for an app, then connect twice from two browser tabs. The second one will see `WebSocket closed (code=4004)` with the Pusher "Connection limit exceeded" frame.

**Test private auth** — change the app's secret in `apps.d/` and reload, then subscribe to a private channel. The sign endpoint will succeed (the dashboard always signs with the *current* secret), but if your *real* client is still using the old secret, you'll see `auth_failure` events arrive in the Errors tab.

## What it doesn't do

The Debug Console is for **manual** ad-hoc testing during development. It is not:

- **A load test.** Use the bundled `examples/bench.rs` (or the k6 script) for that: see [load testing](/guide/operations#load-testing).
- **A persistent client.** It's a single browser tab; refresh the page and the connection drops.
- **An audit log.** Use the `recorder` ring buffers (Events / Errors tabs) for that — they capture every event regardless of which client sent it.

## Underlying endpoints

If you'd rather script the same flows, the underlying admin API:

| Endpoint | Purpose |
|---|---|
| `POST /dashboard/api/sign`    | HMAC-sign a channel auth token (returns `auth` string) |
| `POST /dashboard/api/publish` | Direct broadcast bypassing the Pusher REST signing dance |

Both exist only when `admin.debug_console` is `true` (otherwise `404`) and require the global `X-Admin-Key: <key>`.

```bash
# Sign
curl -X POST http://localhost:6001/dashboard/api/sign \
  -H "X-Admin-Key: $ADMIN_KEY" \
  -H "Content-Type: application/json" \
  -d '{"app_id":"my-app","socket_id":"123.456","channel":"private-x"}'
# → {"auth":"my-app-key:abc123..."}

# Publish
curl -X POST http://localhost:6001/dashboard/api/publish \
  -H "X-Admin-Key: $ADMIN_KEY" \
  -H "Content-Type: application/json" \
  -d '{"app_id":"my-app","channel":"my-channel","event":"my-event","data":{"hi":"there"}}'
# → {"delivered":1}
```

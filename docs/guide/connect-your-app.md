# Connect your app

Once pusher-server runs on your VPS (see [Deployment](/guide/deployment)), any application can use it for realtime features with the standard Pusher SDKs. This page lists the production settings in one place, assuming the server is at `ws.example.com` behind HTTPS.

## What each side needs

| Who | Needs | Never gets |
|---|---|---|
| Browser / mobile app | app **key**, host | app secret |
| Your backend | app **id**, **key**, **secret**, host | — |

Each application gets its own entry in `apps.d/` (its own id, key, and secret). Apps are fully isolated from each other: one app's clients can't see or publish to another app's channels.

## Frontend (pusher-js)

```js
import Pusher from 'pusher-js'

const pusher = new Pusher('my-app-key', {
  wsHost: 'ws.example.com',
  wssPort: 443,
  forceTLS: true,
  enabledTransports: ['ws', 'wss'],
  disableStats: true,
  cluster: 'mt1',                      // required by the SDK, ignored by the server
  authEndpoint: '/broadcasting/auth',  // on YOUR backend, not on pusher-server
})

pusher.subscribe('news').bind('headline', (data) => console.log(data))
```

Laravel Echo takes the same options (`broadcaster: 'pusher'`, `key`, `wsHost`, `wssPort`, `forceTLS`). See [Laravel / PHP](/clients/laravel).

Mobile SDKs (pusher-websocket-swift, pusher-websocket-java, pusher_channels_flutter) take the same host, port 443, and TLS settings.

## Backend (publishing)

Point any Pusher server library at the same host over HTTPS:

::: code-group

```bash [Laravel .env]
BROADCAST_CONNECTION=pusher
PUSHER_APP_ID=my-app
PUSHER_APP_KEY=my-app-key
PUSHER_APP_SECRET=...
PUSHER_HOST=ws.example.com
PUSHER_PORT=443
PUSHER_SCHEME=https
PUSHER_APP_CLUSTER=mt1
```

```js [Node.js]
import Pusher from 'pusher'

const pusher = new Pusher({
  appId: 'my-app',
  key: 'my-app-key',
  secret: process.env.PUSHER_SECRET,
  host: 'ws.example.com',
  port: '443',
  useTLS: true,
})

await pusher.trigger('news', 'headline', { title: 'Hello' })
```

```python [Python]
import pusher

client = pusher.Pusher(
    app_id='my-app', key='my-app-key', secret=os.environ['PUSHER_SECRET'],
    host='ws.example.com', port=443, ssl=True,
)
client.trigger('news', 'headline', {'title': 'Hello'})
```

:::

More languages: [Server-side publishing](/clients/server-side).

## Private and presence channels

Channels named `private-*` / `presence-*` need a signature from **your backend**, which decides whether the current user may join:

1. pusher-js connects and gets a `socket_id`.
2. It POSTs `socket_id` + `channel_name` to your `authEndpoint`.
3. Your backend checks the user is logged in and allowed on that channel, then signs with the app secret, using the Pusher library (no call to pusher-server needed).
4. pusher-js subscribes with that signature; pusher-server verifies it.

```js
// Express: POST /broadcasting/auth
app.post('/broadcasting/auth', requireLogin, (req, res) => {
  const { socket_id, channel_name } = req.body
  if (!userMayJoin(req.user, channel_name)) return res.sendStatus(403)

  if (channel_name.startsWith('presence-')) {
    return res.send(pusher.authorizeChannel(socket_id, channel_name, {
      user_id: String(req.user.id),
      user_info: { name: req.user.name },
    }))
  }
  res.send(pusher.authorizeChannel(socket_id, channel_name))
})
```

Laravel does all of this for you via `routes/channels.php`.

::: warning
Don't point `authEndpoint` at pusher-server's own `/apps/{id}/auth`. That endpoint only accepts signed server-to-server calls (it returns 403 to browsers), and calling it from your backend is unnecessary when your Pusher library can sign locally.
:::

## Client events

`client-*` events (typing indicators, cursors) go directly from one client to the others on a private/presence channel. They are off by default. Enable them per app with `"enable_client_messages": true`. A client can only send them on channels it has successfully subscribed to.

## Webhooks

To get notified when channels become occupied or vacated, members join or leave, or client events are sent, add `webhooks` to the app's file in `apps.d/`. See [Webhooks](/advanced/webhooks).

## Checklist

- [ ] One `apps.d/<app>.json` per application, each with its own secret
- [ ] Frontend uses the **key** only, with `forceTLS: true` and `wssPort: 443`
- [ ] Backend uses id/key/secret with `https` and port `443`
- [ ] Your backend authorizes private/presence channels
- [ ] Optional: `channel_allow` to restrict which channel names an app may use

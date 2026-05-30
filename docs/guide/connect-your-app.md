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

## Sending to a specific user

To notify one user wherever they are connected (every tab and device), sign connections in with [user authentication](/api/authentication#user-authentication):

1. Add a user-auth endpoint to your backend that returns `pusher.authenticateUser(socket_id, { id: String(user.id), ... })`.
2. In the frontend, set `userAuthentication: { endpoint: '/pusher/user-auth' }`, call `pusher.signin()`, and listen with `pusher.user.bind('event', cb)`.
3. From the backend, `pusher.sendToUser(userId, 'event', data)`.

On logout or ban, `pusher.terminateUserConnections(userId)` closes all of that user's connections; Pusher SDKs won't reconnect them.

## Current state on subscribe (cache channels)

For data where a new subscriber needs the latest value immediately (a price, a score, a status), use a `cache-` channel (or `private-cache-`, `presence-cache-`). The last event is kept for 30 minutes and delivered right after subscribing. If there isn't one, the client receives `pusher:cache_miss`, which you can bind to: `channel.bind('pusher:cache_miss', () => fetchInitialState())`. See [cache channels](/api/channels#cache-channels).

## Reconnects

Pusher SDKs reconnect automatically after network drops and server restarts. Two cases to handle in your app:

- **Missed messages.** Events published while a client was disconnected are not replayed. After a reconnect, refetch state that matters (pusher-js: `pusher.connection.bind('connected', ...)`), or use cache channels for "latest value" data.
- **Slow clients.** A client that falls more than `channel_capacity` messages behind on a channel (a very slow device or network) is disconnected with code 4100 rather than silently skipping messages. The SDK reconnects with backoff; treat it like any other reconnect.

## Client events

`client-*` events (typing indicators, cursors) go directly from one client to the others on a private/presence channel. They are allowed by default (`"enable_client_messages": true`); set it to `false` for apps that don't use them, as the example in `deploy/apps.d/` does. A client can only send them on channels it has successfully subscribed to.

## Webhooks

To get notified when channels become occupied or vacated, members join or leave, or client events are sent, add `webhooks` to the app's file in `apps.d/`. See [Webhooks](/advanced/webhooks).

## Checklist

- [ ] One `apps.d/<app>.json` per application, each with its own secret
- [ ] Frontend uses the **key** only, with `forceTLS: true` and `wssPort: 443`
- [ ] Backend uses id/key/secret with `https` and port `443`
- [ ] Your backend authorizes private/presence channels
- [ ] Channel names use only letters, digits and `_-=@,.;` ([naming rules](/api/channels#channel-naming-rules))
- [ ] Your app refetches important state after a reconnect
- [ ] Optional: user authentication, to send to users and terminate their connections
- [ ] Optional: `channel_allow` to restrict which channel names an app may use

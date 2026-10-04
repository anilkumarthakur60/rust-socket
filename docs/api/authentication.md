# Authentication

There are three authentication systems in pusher-server, all based on the app secret, which only your backend and pusher-server know:

1. **REST API auth** — HMAC-SHA256 signature on every HTTP request (your backend → pusher-server)
2. **Channel auth** — a signature that lets one connection subscribe to one private/presence channel (signed by your backend, checked by pusher-server)
3. **User authentication** — a signature that signs a connection in as a user, so your backend can send to that user and terminate their connections

---

## REST API authentication

Every call under `/apps/{app_id}/` must be signed: `events`, `batch_events`, `channels*`, `auth`, and `users/{user_id}/terminate_connections`.

### Signing algorithm

```
STRING_TO_SIGN = METHOD + "\n" + PATH + "\n" + SORTED_QUERY_STRING
SIGNATURE      = HMAC-SHA256(app_secret, STRING_TO_SIGN)
```

The sorted query string is built by:
1. Collecting **every** query parameter except `auth_signature`: `auth_key`, `auth_timestamp`, `auth_version`, `body_md5` (when there is a body), plus any others such as `filter_by_prefix` or `info`
2. Lower-casing the keys and sorting them **alphabetically**
3. Joining as `key=value&key=value` (values not URL-encoded)

This is what every official Pusher server library does, so you only need it when writing your own client.

### Security validations

The server enforces:

- **`auth_key` equals the app's key**
- **`auth_timestamp` present and within ±600 seconds** — prevents indefinite replay attacks
- **`body_md5` present for any non-empty body, and matching it** — prevents body substitution
- **Constant-time HMAC comparison** — prevents timing attacks

### Reference implementation (Node.js)

```js
import crypto from 'crypto'
import { createHash } from 'crypto'

function signRequest(appKey, appSecret, appId, method, path, body = '') {
  const timestamp = Math.floor(Date.now() / 1000).toString()
  const bodyMd5 = body
    ? createHash('md5').update(body).digest('hex')
    : undefined

  const params = {
    auth_key: appKey,
    auth_timestamp: timestamp,
    auth_version: '1.0',
    ...(bodyMd5 && { body_md5: bodyMd5 }),
  }

  const sortedQs = Object.keys(params)
    .sort()
    .map((k) => `${k}=${params[k]}`)
    .join('&')

  const toSign = `${method}\n${path}\n${sortedQs}`
  const signature = crypto
    .createHmac('sha256', appSecret)
    .update(toSign)
    .digest('hex')

  return `${sortedQs}&auth_signature=${signature}`
}

// Usage
const qs = signRequest('app-key-1', 'app-secret-1', 'app-1', 'POST',
  '/apps/app-1/events', body)
const url = `http://localhost:6001/apps/app-1/events?${qs}`
```

### Reference implementation (PHP)

```php
function signRequest(string $appKey, string $appSecret, string $method,
                     string $path, string $body = ''): string
{
    $timestamp = time();
    $params = [
        'auth_key'       => $appKey,
        'auth_timestamp' => $timestamp,
        'auth_version'   => '1.0',
    ];
    if ($body !== '') {
        $params['body_md5'] = md5($body);
    }
    ksort($params);
    $qs = http_build_query($params);
    $toSign = "{$method}\n{$path}\n{$qs}";
    $sig = hash_hmac('sha256', $toSign, $appSecret);
    return "{$qs}&auth_signature={$sig}";
}
```

---

## Channel authentication

Private (`private-*`) and presence (`presence-*`) channels require the connecting client to prove they have permission to subscribe. The flow is:

```
1. Client connects via WebSocket → receives socket_id
2. Client tries to subscribe to private-channel
3. Pusher SDK sends POST to your auth endpoint (e.g. /broadcasting/auth)
4. Your backend verifies the user is authorized, then signs a token — locally with its
   Pusher library, or with a signed call to pusher-server's POST /apps/{id}/auth
5. Your backend returns the token to the client
6. Client sends pusher:subscribe with the token
7. pusher-server verifies the token and completes the subscription
```

### Auth signature format

```
auth = app_key + ":" + HMAC-SHA256(app_secret, socket_id + ":" + channel_name)
```

For presence channels, `channel_data` is appended:

```
auth = app_key + ":" + HMAC-SHA256(app_secret, socket_id + ":" + channel_name + ":" + channel_data)
```

### Using the built-in auth endpoint

The recommended approach is to compute the signature in your backend — every Pusher server library (Laravel, `pusher-http-node`, `pusher-http-python`, …) does this locally with the app secret, and no extra network call is needed.

If you'd rather not, your backend can ask pusher-server to sign. This is a **server-to-server** call: it must be signed like any other REST request (`auth_key`, `auth_timestamp`, `auth_version`, `body_md5`, `auth_signature` — see [REST API](/api/rest-api)). Unsigned requests get `403`. Never point a browser's `authEndpoint` at it.

```
POST /apps/{app_id}/auth?auth_key=…&auth_timestamp=…&auth_version=1.0&body_md5=…&auth_signature=…
Content-Type: application/json

{
  "socket_id": "123456.654321",
  "channel_name": "private-orders-42"
}
```

Response:

```json
{
  "auth": "app-key-1:3f2d1a..."
}
```

### Laravel example

```php
// routes/channels.php
Broadcast::channel('orders.{orderId}', function ($user, $orderId) {
    return $user->can('view', Order::find($orderId));
});
```

```php
// config/broadcasting.php
'pusher' => [
    'driver'  => 'pusher',
    'key'     => env('PUSHER_APP_KEY'),
    'secret'  => env('PUSHER_APP_SECRET'),
    'app_id'  => env('PUSHER_APP_ID'),
    'options' => [
        'host'   => env('PUSHER_HOST', 'localhost'),
        'port'   => env('PUSHER_PORT', 6001),
        'scheme' => 'http',
        'useTLS' => false,
    ],
],
```

### Presence channel data

When signing a presence channel, include `channel_data` as a JSON string. It must have a `user_id` (a non-empty string or a number); the server refuses a presence subscribe without one, even when the signature is valid:

```json
{
  "socket_id": "123456.654321",
  "channel_name": "presence-room-1",
  "channel_data": "{\"user_id\":\"user-42\",\"user_info\":{\"name\":\"Alice\",\"avatar\":\"https://...\"}}"
}
```

Response:

```json
{
  "auth": "app-key-1:abc123...",
  "channel_data": "{\"user_id\":\"user-42\",\"user_info\":{\"name\":\"Alice\",\"avatar\":\"https://...\"}}"
}
```

The `channel_data` in the response is echoed back to be sent by the client with the subscription.

---

## User authentication

Channel auth answers "may this connection join this channel?". User authentication answers "**who** is this connection?". Once a connection is signed in, your backend can:

- **send to the user**: publish to `#server-to-user-{id}`; it reaches every connection of that user (all tabs and devices), whatever channels they're on
- **terminate the user's connections**: `POST /apps/{app_id}/users/{id}/terminate_connections` closes them all with code `4009` (no reconnect), e.g. on logout or ban
- **tell the user who is online**: a `watchlist` in `user_data` makes the server report when those users come online or go offline ([watchlists](#watchlists))

The signed-in user also shows up in the dashboard's connection list.

### Flow

```
1. Client connects → receives socket_id
2. Client calls pusher.signin(); pusher-js POSTs socket_id to your user-auth endpoint
3. Your backend checks the session and signs user_data (must include a string "id")
4. Client sends pusher:signin { auth, user_data }
5. pusher-server verifies → pusher:signin_success; pusher-js subscribes to #server-to-user-{id}
```

A bad signature, missing `id`, or an `id` with characters other than letters, digits and `_-=@,.;` gets `pusher:error` 4009 and the connection is closed with code 4009.

### Signature format

```
user_data = JSON string, e.g. {"id":"42","name":"Ada"}
auth      = app_key + ":" + HMAC-SHA256(app_secret, socket_id + "::user::" + user_data)
```

Your endpoint returns `{ "auth": ..., "user_data": ... }` with `user_data` exactly as signed.

### Backend (Node.js)

The Pusher server libraries do the signing (`authenticateUser` in pusher-http-node; equivalents exist in the other official libraries):

```js
import Pusher from 'pusher'

const pusher = new Pusher({
  appId: 'my-app', key: 'my-app-key', secret: process.env.PUSHER_SECRET,
  host: 'ws.example.com', port: '443', useTLS: true,
})

// User authentication endpoint (pusher-js `userAuthentication.endpoint`)
app.post('/pusher/user-auth', requireLogin, (req, res) => {
  res.send(pusher.authenticateUser(req.body.socket_id, {
    id: String(req.user.id),   // pusher-js requires a string id
    name: req.user.name,
  }))
})

// Anywhere in your backend:
await pusher.sendToUser('42', 'notification', { text: 'Your order shipped' })
await pusher.terminateUserConnections('42')
```

### Frontend (pusher-js)

```js
const pusher = new Pusher('my-app-key', {
  wsHost: 'ws.example.com', wssPort: 443, forceTLS: true,
  enabledTransports: ['ws', 'wss'], disableStats: true, cluster: 'mt1',
  userAuthentication: { endpoint: '/pusher/user-auth', transport: 'ajax' },
})

pusher.signin()
pusher.user.bind('notification', (data) => console.log(data.text))
```

### Watchlists

Add a `watchlist` of up to 100 user ids to `user_data` when signing a user in, and the connection is told when those users come online (their first connection signs in) or go offline (their last connection closes). Right after sign-in it gets one `online` event with the watched users who are already online.

```js
// Backend
pusher.authenticateUser(socketId, {
  id: String(user.id),
  watchlist: user.friendIds.map(String),
})

// Frontend
pusher.user.watchlist.bind('online', (event) => markOnline(event.user_ids))
pusher.user.watchlist.bind('offline', (event) => markOffline(event.user_ids))
```

A `watchlist` that isn't an array of valid user ids, or has more than 100, fails the sign-in like a bad signature (4009).

---

## Error codes

| HTTP | Meaning |
|---|---|
| `401` | auth_timestamp outside ±600 s window |
| `403` | Invalid HMAC signature, `auth_key` not the app's key, or missing `auth_timestamp` |
| `403` | body_md5 missing (non-empty body) or not matching the request body |
| `404` | App ID not found |

Over the WebSocket, a bad channel signature gets `pusher:subscription_error`, and a bad user signature gets `pusher:error` 4009 followed by a 4009 close.

# Authentication

There are two separate authentication systems in pusher-server:

1. **REST API auth** — HMAC-SHA256 signature on every HTTP request (server → server)
2. **Channel auth** — signature for subscribing to private/presence channels (client → your server → pusher-server)

---

## REST API authentication

Every call to `/apps/{app_id}/events`, `/apps/{app_id}/batch_events`, and `/apps/{app_id}/channels*` must be signed.

### Signing algorithm

```
STRING_TO_SIGN = METHOD + "\n" + PATH + "\n" + SORTED_QUERY_STRING
SIGNATURE      = HMAC-SHA256(app_secret, STRING_TO_SIGN)
```

The sorted query string is built by:
1. Collecting all auth params: `auth_key`, `auth_timestamp`, `auth_version`, `body_md5` (POST only)
2. Sorting them **alphabetically by key**
3. Joining as `key=value&key=value`

### Security validations

The server enforces:

- **`auth_timestamp` within ±600 seconds** — prevents indefinite replay attacks
- **`body_md5` matches actual request body** — prevents body substitution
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
4. Your backend verifies the user is authorized, then calls pusher-server /apps/{id}/auth
5. pusher-server returns a signed auth token
6. Your backend forwards the token to the client
7. Client sends pusher:subscribe with the token
8. pusher-server verifies the token and completes the subscription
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

When signing a presence channel, include `channel_data` as a JSON string:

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

## Error codes

| HTTP | Meaning |
|---|---|
| `401` | auth_timestamp outside ±600 s window |
| `403` | Invalid HMAC signature |
| `403` | body_md5 does not match request body |
| `404` | App ID not found |

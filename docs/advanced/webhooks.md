# Webhooks

Webhooks let pusher-server notify your backend when channel lifecycle events occur. They are delivered as signed HTTP POST requests.

## Configuration

```json
{
  "apps": [
    {
      "id": "app-1",
      "key": "app-key-1",
      "secret": "app-secret-1",
      "name": "My App",
      "webhooks": [
        {
          "url": "https://yourapp.com/pusher/webhooks",
          "event_types": [
            "channel_occupied",
            "channel_vacated",
            "member_added",
            "member_removed",
            "client_event"
          ]
        }
      ]
    }
  ]
}
```

Each app can have multiple webhook entries with different URLs and event type filters.

## Event types

| Event | Fires when |
|---|---|
| `channel_occupied` | A channel transitions from 0 → 1 subscriber (first join) |
| `channel_vacated` | A channel transitions from 1 → 0 subscribers (last leave) |
| `member_added` | A user joins a presence channel (their first connection; extra tabs don't fire it) |
| `member_removed` | A user leaves a presence channel (their last connection) |
| `client_event` | A `client-*` event is relayed from a WebSocket client (not for REST publishes) |
| `cache_miss` | A client subscribed to a [cache channel](/api/channels#cache-channels) that has no cached event; publish the current state in response |
| `subscription_count` | The number of connections subscribed to a public or private channel changed (apps with `subscription_count` on; at most once a second per channel). Carries `subscription_count` |

::: tip Only the transition fires
`channel_occupied` fires once when the first subscriber joins — not on every subscribe. Similarly, `channel_vacated` fires once when the last subscriber leaves. SSE subscribers count the same as WebSocket ones.
:::

## Payload format

```json
{
  "time_ms": 1715000000000,
  "events": [
    {
      "name": "channel_occupied",
      "channel": "my-channel"
    }
  ]
}
```

For `client_event`:

```json
{
  "time_ms": 1715000000000,
  "events": [
    {
      "name": "client_event",
      "channel": "private-room-42",
      "event": "client-typing",
      "data": "{\"user\":\"Alice\",\"typing\":true}",
      "socket_id": "123456.654321"
    }
  ]
}
```

On a presence channel, `client_event` also carries the sender's `user_id`. `member_added` and `member_removed` carry the `user_id` of the member:

```json
{
  "time_ms": 1715000000000,
  "events": [
    { "name": "member_added", "channel": "presence-room-1", "user_id": "42" }
  ]
}
```

`subscription_count` carries the new count:

```json
{
  "time_ms": 1715000000000,
  "events": [
    { "name": "subscription_count", "channel": "my-channel", "subscription_count": 3 }
  ]
}
```

## Request headers

| Header | Value |
|---|---|
| `Content-Type` | `application/json` |
| `X-Pusher-Key` | The app `key` |
| `X-Pusher-Signature` | HMAC-SHA256 of the request body |

## Verifying webhooks

Compute HMAC-SHA256 of the raw request body using the app `secret` and compare it (constant-time) to `X-Pusher-Signature`.

### PHP

```php
function verifyPusherWebhook(string $body, string $secret, string $signature): bool
{
    $expected = hash_hmac('sha256', $body, $secret);
    return hash_equals($expected, $signature);
}

// In your controller:
$body      = file_get_contents('php://input');
$secret    = config('broadcasting.connections.pusher.secret');
$signature = $_SERVER['HTTP_X_PUSHER_SIGNATURE'];

if (!verifyPusherWebhook($body, $secret, $signature)) {
    abort(403);
}

$payload = json_decode($body, true);
foreach ($payload['events'] as $event) {
    match ($event['name']) {
        'channel_occupied' => handleOccupied($event['channel']),
        'channel_vacated'  => handleVacated($event['channel']),
        default            => null,
    };
}
```

### Node.js / Express

```js
import crypto from 'crypto'
import express from 'express'

const router = express.Router()

router.post('/pusher/webhooks', express.raw({ type: 'application/json' }), (req, res) => {
  const signature = req.headers['x-pusher-signature']
  const expected  = crypto
    .createHmac('sha256', process.env.PUSHER_APP_SECRET)
    .update(req.body)
    .digest('hex')

  if (!crypto.timingSafeEqual(Buffer.from(expected), Buffer.from(signature))) {
    return res.status(403).send('Forbidden')
  }

  const { events } = JSON.parse(req.body)
  for (const event of events) {
    console.log('Webhook event:', event.name, event.channel)
  }

  res.sendStatus(200)
})
```

## Delivery behaviour

- Delivery is **asynchronous** — the REST call or WebSocket event that triggered the webhook returns before the webhook is sent
- Each webhook is tried up to **4 times** over about 20 seconds (after 1 s, 5 s and 15 s), so webhooks sent while your receiver restarts aren't lost. A 4xx answer other than 408 or 429 is final, since retrying can't fix it. A webhook waiting to retry doesn't hold a delivery slot
- `time_ms` is when the event happened, not when the webhook was sent, so you can order events that queueing or retries delivered late
- Up to `webhook_concurrency` (default 16) webhooks are delivered in parallel. Each destination URL has its own queue (1 024 jobs) and gets at most a quarter of the delivery slots (at least 1), so a slow or dead endpoint only delays its own webhooks, not other apps'
- When the shared queue (`webhook_queue_depth`, default 10 000) or a destination's queue is full, new jobs are **dropped**, counted in `pusher_webhook_queue_overflows_total{app_id}` and listed in the dashboard's Errors

## Metrics

```
pusher_webhook_deliveries_total{status="success"} 1234
pusher_webhook_deliveries_total{status="failed"}  2
pusher_webhook_queue_overflows_total{app_id="app-1"} 0
```

Monitor `failed` closely. A spike indicates your webhook endpoint is down or too slow. `failed` counts webhooks that failed all their attempts (or got a 4xx); overflows count webhooks that were never sent.

## Timeouts

Each delivery attempt has a 10 s HTTP timeout. If your endpoint is slow, increase it in the WebhookWorker (currently hardcoded to `10s`).

## Multiple webhook URLs

You can route different events to different endpoints:

```json
"webhooks": [
  {
    "url": "https://analytics.yourapp.com/events",
    "event_types": ["channel_occupied", "channel_vacated"]
  },
  {
    "url": "https://yourapp.com/presence",
    "event_types": ["member_added", "member_removed"]
  }
]
```

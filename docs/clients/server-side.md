# Server-Side Publishing

Use any Pusher-compatible server SDK to publish events from your backend. pusher-server is wire-compatible with the Pusher Channels HTTP API.

## Node.js

```bash
npm install pusher
```

```js
import Pusher from 'pusher'

const pusher = new Pusher({
  appId:   'app-1',
  key:     'app-key-1',
  secret:  'app-secret-1',
  host:    'localhost',
  port:    '6001',
  useTLS:  false,
})

// Single channel
await pusher.trigger('my-channel', 'my-event', {
  message: 'Hello from Node!',
})

// Multiple channels
await pusher.trigger(['channel-a', 'channel-b'], 'broadcast', {
  timestamp: Date.now(),
})

// Exclude sender (pass socket_id from the client)
await pusher.trigger('private-chat', 'new-message', data, {
  socket_id: req.body.socket_id,
})

// Batch
await pusher.triggerBatch([
  { channel: 'ch-1', name: 'event-a', data: { value: 1 } },
  { channel: 'ch-2', name: 'event-b', data: { value: 2 } },
])

// Ask for subscriber counts in the response
const res = await pusher.trigger('presence-room', 'ping', {}, { info: 'subscription_count,user_count' })
console.log(await res.json()) // { channels: { 'presence-room': { subscription_count: 3, user_count: 2 } } }

// Users signed in with pusher.signin() (see User authentication)
await pusher.sendToUser('42', 'notification', { text: 'Your order shipped' })
await pusher.terminateUserConnections('42')
```

Other official libraries expose the same operations under their own names; any library that can call the REST API works, since `sendToUser` is a publish to the `#server-to-user-{id}` channel. See [User authentication](/api/authentication#user-authentication).

## Python

```bash
pip install pusher
```

```python
import pusher

client = pusher.Pusher(
    app_id='app-1',
    key='app-key-1',
    secret='app-secret-1',
    host='localhost',
    port=6001,
    ssl=False,
)

client.trigger('my-channel', 'my-event', {'message': 'Hello from Python!'})

# Multiple channels
client.trigger(['channel-a', 'channel-b'], 'broadcast', {'ts': 1715000000})

# Get channel info
info = client.channel_info('my-channel', ['subscription_count'])
print(info['subscription_count'])

# List channels
channels = client.channels_info('my-')  # filter by prefix
```

## Ruby

```bash
gem install pusher
```

```ruby
require 'pusher'

Pusher.app_id = 'app-1'
Pusher.key    = 'app-key-1'
Pusher.secret = 'app-secret-1'
Pusher.host   = 'localhost'
Pusher.port   = 6001

# Trigger
Pusher.trigger('my-channel', 'my-event', { message: 'Hello from Ruby!' })

# Async
Pusher.trigger_async('my-channel', 'my-event', { message: 'async' }).callback { |r| puts r }
```

## Go

```bash
go get github.com/pusher/pusher-http-go/v5
```

```go
package main

import (
    "context"
    pusher "github.com/pusher/pusher-http-go/v5"
)

func main() {
    client := pusher.Client{
        AppID:  "app-1",
        Key:    "app-key-1",
        Secret: "app-secret-1",
        Host:   "localhost:6001",
        Secure: false,
    }

    client.Trigger("my-channel", "my-event", map[string]string{
        "message": "Hello from Go!",
    })

    // Multiple channels
    client.TriggerMulti([]string{"ch-a", "ch-b"}, "event", data)
}
```

## HTTP API (curl / any language)

All Pusher SDKs ultimately call the REST API. You can call it directly from any HTTP client.

### Signing helper (bash function)

```bash
pusher_sign() {
  local APP_ID="$1" APP_KEY="$2" APP_SECRET="$3"
  local METHOD="$4" PATH="$5" BODY="$6"

  local BODY_MD5=$(echo -n "$BODY" | md5sum | awk '{print $1}')
  local TS=$(date +%s)
  local QS="auth_key=${APP_KEY}&auth_timestamp=${TS}&auth_version=1.0&body_md5=${BODY_MD5}"
  local TO_SIGN="${METHOD}\n${PATH}\n${QS}"
  local SIG=$(echo -en "$TO_SIGN" | openssl dgst -sha256 -hmac "$APP_SECRET" | awk '{print $2}')

  echo "${QS}&auth_signature=${SIG}"
}

# Broadcast
BODY='{"name":"order-updated","channel":"private-orders-42","data":"{\"status\":\"shipped\"}"}'
QS=$(pusher_sign "app-1" "app-key-1" "app-secret-1" "POST" "/apps/app-1/events" "$BODY")

curl -s -X POST "http://localhost:6001/apps/app-1/events?${QS}" \
  -H "Content-Type: application/json" \
  -d "$BODY"
```

## Elixir / Phoenix

```elixir
# mix.exs
{:pusher, "~> 2.0"}
```

```elixir
# config/config.exs
config :pusher,
  app_id: "app-1",
  app_key: "app-key-1",
  app_secret: "app-secret-1",
  host: "http://localhost:6001"

# Usage
Pusher.trigger("my-channel", "my-event", %{message: "Hello from Elixir!"})
```

## Channel introspection

All server SDKs also support the introspection API:

```js
// Node.js
const response = await pusher.get({ path: '/channels', params: { info: 'subscription_count' } })
const { channels } = await response.json()

const ch = await pusher.get({ path: '/channels/presence-room-1' })
const { user_count } = await ch.json()

const users = await pusher.get({ path: '/channels/presence-room-1/users' })
const { users: members } = await users.json()
```

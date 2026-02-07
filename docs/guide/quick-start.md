# Quick Start

Get the server running locally in under 2 minutes.

## Prerequisites

- [Rust](https://rustup.rs/) 1.75 or later
- (Optional) Redis 6+ for multi-node clustering

## 1. Clone and build

```bash
git clone https://github.com/anilkumarthakur60/rust-socket.git
cd rust-socket

# Debug build (fast compile, slower runtime)
cargo run

# Release build (production — ~3× faster)
cargo build --release
./target/release/pusher-server
```

The server listens on `0.0.0.0:6001` by default and loads `config.json` from the current directory if it exists.

## 2. Configure an app

Create `config.json` in the project root:

```json
{
  "host": "0.0.0.0",
  "port": 6001,
  "apps": [
    {
      "id": "my-app",
      "key": "my-app-key",
      "secret": "my-app-secret",
      "name": "My Application",
      "max_connections": 10000,
      "enable_client_messages": true,
      "enabled": true,
      "webhooks": []
    }
  ]
}
```

Restart the server. You should see:

```
INFO pusher_server: Starting pusher-server host=0.0.0.0 port=6001 apps=1 worker_threads=8 redis_enabled=false
INFO pusher_server: Listening on 0.0.0.0:6001
```

## 3. Connect a client

Install the Pusher JS SDK:

```bash
npm install pusher-js
```

```js
import Pusher from 'pusher-js'

const pusher = new Pusher('my-app-key', {
  wsHost: 'localhost',
  wsPort: 6001,
  forceTLS: false,
  disableStats: true,
  enabledTransports: ['ws'],
  cluster: 'mt1',
})

const channel = pusher.subscribe('my-channel')

channel.bind('my-event', (data) => {
  console.log('Received:', data)
})

pusher.connection.bind('connected', () => {
  console.log('Connected! socket_id =', pusher.connection.socket_id)
})
```

## 4. Publish an event

```bash
APP_ID="my-app"
APP_KEY="my-app-key"
APP_SECRET="my-app-secret"
BODY='{"name":"my-event","channel":"my-channel","data":"{\"message\":\"hello world\"}"}'

BODY_MD5=$(echo -n "$BODY" | md5sum | awk '{print $1}')
TS=$(date +%s)
TO_SIGN="POST\n/apps/${APP_ID}/events\nauth_key=${APP_KEY}&auth_timestamp=${TS}&auth_version=1.0&body_md5=${BODY_MD5}"
SIG=$(echo -en "$TO_SIGN" | openssl dgst -sha256 -hmac "$APP_SECRET" | awk '{print $2}')

curl -s -X POST "http://localhost:6001/apps/${APP_ID}/events" \
  -H "Content-Type: application/json" \
  -d "$BODY" \
  "?auth_key=${APP_KEY}&auth_timestamp=${TS}&auth_version=1.0&body_md5=${BODY_MD5}&auth_signature=${SIG}"
```

The browser console should print `Received: {message: "hello world"}`.

## 5. Check server health

```bash
# Health check
curl http://localhost:6001/health
# → {"status":"ok","timestamp":"2025-05-06T07:00:00Z"}

# Connection stats
curl http://localhost:6001/stats
# → {"timestamp":"...","total_connections":1,"apps":[{"app_id":"my-app","channels":1,"connections":1}]}

# Prometheus metrics
curl http://localhost:6001/metrics
```

## Using environment variables instead

For a quick single-app setup without a config file:

```bash
HOST=0.0.0.0 \
PORT=6001 \
APP_ID=my-app \
APP_KEY=my-app-key \
APP_SECRET=my-app-secret \
RUST_LOG=info \
./target/release/pusher-server
```

## Next steps

- [Configuration reference](/guide/configuration) — all available options
- [Authentication](/api/authentication) — private and presence channels
- [Redis scaling](/advanced/redis-scaling) — multi-node clusters
- [Deployment](/guide/deployment) — Docker, systemd, cloud

# pusher-server

A high-performance Pusher-protocol-compatible WebSocket server written in Rust.
Drop-in replacement for Laravel Reverb / Soketi.

## Features

- Full Pusher protocol (pusher:subscribe, pusher:ping/pong, pusher:unsubscribe)
- Public, private, and presence channels
- Private-channel HMAC-SHA256 authentication
- REST API compatible with the Pusher HTTP API
- Multi-app support via `config.json` or env vars
- Built on Tokio + Axum + tokio-tungstenite

## Quick Start

```bash
# Install Rust (if needed)
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh

# Build and run (debug)
cd pusher-server
cargo run

# Release build
cargo build --release
./target/release/pusher-server
```

## Configuration

**Option 1 — `config.json`** (recommended for multi-app):

```json
{
  "host": "0.0.0.0",
  "port": 6001,
  "apps": [
    {
      "id": "app-1",
      "key": "app-key-1",
      "secret": "app-secret-1",
      "name": "My App",
      "max_connections": 1000,
      "enable_client_messages": true,
      "enabled": true,
      "webhooks": []
    }
  ]
}
```

**Option 2 — Environment variables** (single app):

```bash
cp .env.example .env
# edit .env
cargo run
```

**Option 3 — Inline JSON**:

```bash
PUSHER_CONFIG='{"host":"0.0.0.0","port":6001,"apps":[...]}' cargo run
```

## WebSocket Connection

Connect with the Pusher JS SDK:

```js
const pusher = new Pusher("app-key-1", {
  wsHost: "localhost",
  wsPort: 6001,
  forceTLS: false,
  disableStats: true,
  enabledTransports: ["ws"],
  cluster: "mt1",
});
```

## REST API

### Broadcast an event

```bash
# Build query string and sign it
APP_KEY="app-key-1"
APP_SECRET="app-secret-1"
APP_ID="app-1"
BODY='{"name":"my-event","channel":"test-channel","data":"{\"hello\":\"world\"}"}'
BODY_MD5=$(echo -n "$BODY" | md5sum | awk '{print $1}')
TIMESTAMP=$(date +%s)
STRING_TO_SIGN="POST\n/apps/$APP_ID/events\nauth_key=$APP_KEY&auth_timestamp=$TIMESTAMP&auth_version=1.0&body_md5=$BODY_MD5"
SIGNATURE=$(echo -en "$STRING_TO_SIGN" | openssl dgst -sha256 -hmac "$APP_SECRET" | awk '{print $2}')

curl -X POST "http://localhost:6001/apps/$APP_ID/events" \
  -H "Content-Type: application/json" \
  -d "$BODY" \
  "?auth_key=$APP_KEY&auth_timestamp=$TIMESTAMP&auth_version=1.0&body_md5=$BODY_MD5&auth_signature=$SIGNATURE"
```

### Get stats

```bash
curl http://localhost:6001/stats
```

### Get channels

```bash
curl "http://localhost:6001/apps/app-1/channels?..."
```

## Private Channel Auth Endpoint

`POST /apps/{app_id}/auth`

```json
{
  "socket_id": "12345678.87654321",
  "channel_name": "private-my-channel"
}
```

Response:
```json
{
  "auth": "app-key-1:abc123..."
}
```

## Presence Channel Auth Endpoint

```json
{
  "socket_id": "12345678.87654321",
  "channel_name": "presence-my-channel",
  "channel_data": "{\"user_id\":\"user-1\",\"user_info\":{\"name\":\"Alice\"}}"
}
```

## Architecture

```
main.rs          — Tokio runtime, Axum router, shared state
config.rs        — Config loading (file / env)
app_manager.rs   — Multi-app registry (DashMap)
channel_manager.rs — Pub/sub logic, presence state (DashMap)
connection.rs    — Per-connection WebSocket state machine
crypto.rs        — HMAC-SHA256 signing and verification
protocol.rs      — Pusher wire types (serde)
error.rs         — Typed errors → HTTP responses
handlers/
  websocket.rs   — WS upgrade handler
  api.rs         — REST broadcast + introspection endpoints
  auth.rs        — Private/presence channel auth
```

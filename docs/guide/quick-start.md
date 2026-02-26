# Quick start

Get from clone to live dashboard in under five minutes.

## Prerequisites

- [Rust](https://rustup.rs/) 1.80 or later, **or** Docker
- (Optional) Redis 7 for multi-node clustering

## Option A — Run from source

```bash
git clone https://github.com/anilkumarthakur60/rust-socket.git
cd rust-socket
cargo run --release          # ~30 s first build, then incremental
```

The server listens on `0.0.0.0:6001` and loads `config.json` from the working directory if it exists. With no config it falls back to env vars (see step 2).

::: tip First boot
The release build links with LTO, single codegen unit, and `panic=abort`, so the first build takes ~30 s on a modern laptop. Subsequent builds are incremental.
:::

## Option B — Run with Docker

```bash
docker build -t pusher-server:0.5.0 .
docker run --rm -p 6001:6001 \
  -e APP_ID=my-app \
  -e APP_KEY=my-app-key \
  -e APP_SECRET=my-app-secret \
  pusher-server:0.5.0
```

The Dockerfile is a 3-stage multi-stage build with dependency caching; the runtime image is `gcr.io/distroless/cc-debian12:nonroot` (~25 MB total, no shell, runs as UID 65532).

## 2. Configure an app

Create `config.json` at the project root for a richer setup:

```json
{
  "host": "0.0.0.0",
  "port": 6001,
  "apps": [
    {
      "id":      "my-app",
      "key":     "my-app-key",
      "secret":  "my-app-secret",
      "name":    "My Application",
      "max_connections":        10000,
      "enable_client_messages": true,
      "enabled":                true,
      "webhooks":               []
    }
  ],
  "admin": {
    "enabled": true,
    "key":     "${ADMIN_KEY}"
  }
}
```

The `${ADMIN_KEY}` indirection reads the value from an environment variable so you can keep secrets out of your committed config file:

```bash
ADMIN_KEY="$(openssl rand -hex 24)" cargo run --release
```

You should see:

```
INFO pusher_server: Starting pusher-server host=0.0.0.0 port=6001 apps=1
                   worker_threads=10 redis_enabled=false global_cap=0 grace_secs=30
INFO pusher_server: Listening on 0.0.0.0:6001
```

## 3. Open the dashboard

Visit `http://localhost:6001/dashboard` in your browser. Enter the `ADMIN_KEY` you just set; you'll land on the **Overview** tab with live process metrics (CPU, RSS, FDs), capacity event counters, and a Top Channels widget.

The full dashboard tour is in [Dashboard tour](/guide/dashboard).

## 4. Test with the in-browser Debug Console

Click **Debug Console** in the sidebar. From here you can:

1. Pick your app, click **Connect** — opens a real WebSocket from the browser to `/app/{key}`.
2. Type a channel name and click **Subscribe** (private/presence channels are auth-signed server-side).
3. Type an event name and JSON data, click **Publish** — sends a REST broadcast.
4. Watch every WebSocket frame stream past in the **Frame log** with send/receive arrows.

This replaces the typical "open Postman in one tab and Chrome DevTools in another" workflow. Full guide: [Debug Console](/guide/debug-console).

## 5. Connect a real client

```bash
npm install pusher-js
```

```js
import Pusher from 'pusher-js'

const pusher = new Pusher('my-app-key', {
  wsHost:   'localhost',
  wsPort:   6001,
  forceTLS: false,
  disableStats: true,
  enabledTransports: ['ws'],
  cluster:  'mt1',
})

const channel = pusher.subscribe('my-channel')
channel.bind('my-event', (data) => console.log('Received:', data))

pusher.connection.bind('connected', () => {
  console.log('Connected, socket_id =', pusher.connection.socket_id)
})
```

## 6. Publish from a server

The Pusher REST API uses an HMAC-SHA256 signature over the path + sorted query string. The path of least resistance is the [server-side SDKs](/clients/server-side); for a one-off curl, a short Python script is the most reliable option:

```python
import hashlib, hmac, time, urllib.request, json

APP_ID, APP_KEY, APP_SECRET = "my-app", "my-app-key", "my-app-secret"
HOST = "http://localhost:6001"

body = json.dumps({
    "name":     "my-event",
    "data":     json.dumps({"message": "hello world"}),  # data must be a string
    "channels": ["my-channel"],
})
body_md5 = hashlib.md5(body.encode()).hexdigest()
ts = str(int(time.time()))

params = sorted([
    ("auth_key",       APP_KEY),
    ("auth_timestamp", ts),
    ("auth_version",   "1.0"),
    ("body_md5",       body_md5),
])
qs = "&".join(f"{k}={v}" for k, v in params)
path = f"/apps/{APP_ID}/events"
to_sign = f"POST\n{path}\n{qs}"
sig = hmac.new(APP_SECRET.encode(), to_sign.encode(), hashlib.sha256).hexdigest()

url = f"{HOST}{path}?{qs}&auth_signature={sig}"
req = urllib.request.Request(url, data=body.encode(), method="POST",
                             headers={"Content-Type": "application/json"})
print(urllib.request.urlopen(req).read().decode())   # → {}
```

The browser console should print `Received: {message: "hello world"}`. Switch back to the dashboard's **Events** tab to see your publish in the live tail.

## 7. Verify health

```bash
curl http://localhost:6001/health           # liveness
curl http://localhost:6001/stats            # connection counts per app
curl http://localhost:6001/metrics          # Prometheus text format
```

For Prometheus + alerting, see [Observability](/advanced/observability).

## Run the integration test

The repo ships with an end-to-end Pusher protocol test. It boots the router on an ephemeral port, opens a real WebSocket, exchanges signed REST calls, and asserts the broadcast round-trips.

```bash
cargo test --release
```

Use this as a sanity check whenever you update the server or upgrade dependencies.

## Next steps

- [Dashboard tour](/guide/dashboard) — every analytics tab in detail
- [Configuration reference](/guide/configuration) — every option
- [Authentication](/api/authentication) — private and presence channels
- [Redis scaling](/advanced/redis-scaling) — multi-node clusters
- [Production checklist](/guide/operations) — what to verify before going live

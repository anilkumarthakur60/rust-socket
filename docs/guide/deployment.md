# Deployment

pusher-server runs as a **single instance**. All channel and presence state lives in memory, so there is no Redis or database to run. Scale by giving the machine more CPU and RAM.

## VPS (recommended)

The repo's [`deploy/`](https://github.com/anilkumarthakur60/rust-socket/tree/main/deploy) folder is a complete, ready-to-edit setup:

| File | Purpose |
|---|---|
| `docker-compose.yml` + `Caddyfile` | pusher-server behind Caddy with automatic Let's Encrypt HTTPS |
| `config.json` | Hardened config: connection caps, per-IP cap, `trusted_proxies`, JSON logs, `auto_reload` |
| `apps.d/my-app.json.example`, `.env.example` | One app + its secret |
| `pusher-server.service` + `nginx.conf` | The same without Docker (systemd + nginx + certbot) |

```bash
cd deploy
cp .env.example .env                                  # domain, ADMIN_KEY, app secrets
cp apps.d/my-app.json.example apps.d/my-app.json      # id / key / name
docker compose up -d --build
curl https://ws.example.com/health
```

Only ports 80 and 443 are exposed. Port 6001 stays on the internal network, and `/metrics` and `/stats` return 404 publicly. Full walkthrough: [`deploy/README.md`](https://github.com/anilkumarthakur60/rust-socket/blob/main/deploy/README.md). Then [connect your app](/guide/connect-your-app).

The server speaks HTTP/1.1 (with the WebSocket upgrade) and closes a connection that hasn't sent its request headers within 30 seconds, or that sits idle between requests for that long, so slow or silent clients can't pile up sockets. WebSockets and SSE streams aren't affected once open. Keep the proxy in front anyway: it terminates TLS.

::: tip Real client IPs
Behind a proxy, the server only trusts `X-Forwarded-For` / `X-Real-IP` from addresses listed in `trusted_proxies`. The default (`127.0.0.1`, `::1`) fits nginx or Caddy on the same host. In the compose setup, Caddy has the fixed address `172.30.0.2`, and `deploy/config.json` lists exactly that.
:::

## Docker

The repo ships with a production `Dockerfile` at the project root. It's a 3-stage multi-stage build:

1. **chef** — base layer with Rust + build tools
2. **planner** — compiles a stub `src/main.rs` against the real `Cargo.lock` so the dependency graph gets cached
3. **builder** — copies the real source and builds the release binary
4. **runtime** — `gcr.io/distroless/cc-debian12:nonroot` (no shell, no package manager, runs as UID 65532)

Final image size is ~25 MB. Build and run:

```bash
docker build -t pusher-server:0.5.0 .
docker run --rm -p 6001:6001 \
  -e APP_ID=my-app \
  -e APP_KEY=my-key \
  -e APP_SECRET=my-secret \
  pusher-server:0.5.0
```

For real deployments, mount a config file instead of using env vars:

```bash
docker run --rm -p 6001:6001 \
  -v "$(pwd)/config.json:/app/config.json:ro" \
  -e CONFIG_PATH=/app/config.json \
  -e ADMIN_KEY="$(openssl rand -hex 24)" \
  pusher-server:0.5.0
```

Push to a registry the way you push any image:

```bash
docker tag pusher-server:0.5.0 ghcr.io/<your-org>/pusher-server:0.5.0
docker push ghcr.io/<your-org>/pusher-server:0.5.0
```

### Docker Compose

```yaml
services:
  pusher-server:
    build: .
    ports:
      - "6001:6001"
    environment:
      RUST_LOG: info
      ADMIN_KEY: ${ADMIN_KEY}
    volumes:
      - ./config.json:/app/config.json:ro
      - ./apps.d:/app/apps.d:ro
    restart: unless-stopped
```

```bash
ADMIN_KEY="$(openssl rand -hex 24)" docker compose up -d
```

## systemd

```ini
# /etc/systemd/system/pusher-server.service
[Unit]
Description=pusher-server WebSocket server
After=network.target

[Service]
Type=simple
User=pusher
Group=pusher
WorkingDirectory=/opt/pusher-server
ExecStart=/opt/pusher-server/pusher-server
Restart=on-failure
RestartSec=5
LimitNOFILE=1100000

# Security hardening
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ReadWritePaths=/opt/pusher-server

[Install]
WantedBy=multi-user.target
```

```bash
# Install binary
sudo cp target/release/pusher-server /opt/pusher-server/
sudo cp config.json /opt/pusher-server/

# Create service user
sudo useradd -r -s /bin/false pusher

# Enable and start
sudo systemctl daemon-reload
sudo systemctl enable --now pusher-server
sudo journalctl -u pusher-server -f
```

## Nginx reverse proxy

```nginx
upstream pusher_backend {
    server 127.0.0.1:6001;
    keepalive 64;
}

server {
    listen 443 ssl http2;
    server_name ws.yourapp.com;

    ssl_certificate     /etc/ssl/certs/yourapp.crt;
    ssl_certificate_key /etc/ssl/private/yourapp.key;

    # WebSocket upgrade
    location /app/ {
        proxy_pass         http://pusher_backend;
        proxy_http_version 1.1;
        proxy_set_header   Upgrade $http_upgrade;
        proxy_set_header   Connection "Upgrade";
        proxy_set_header   Host $host;
        proxy_set_header   X-Real-IP $remote_addr;
        proxy_set_header   X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_read_timeout 3600s;
        proxy_send_timeout 3600s;
    }

    # REST API
    location /apps/ {
        proxy_pass       http://pusher_backend;
        proxy_set_header Host $host;
    }

    location /health {
        proxy_pass http://pusher_backend;
    }
}
```

nginx on the same host connects from `127.0.0.1`, which is in the default `trusted_proxies`, so the `X-Forwarded-For` / `X-Real-IP` headers above give the server each client's real IP.

## Kubernetes

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: pusher-server
spec:
  replicas: 1   # single instance — state is in memory
  selector:
    matchLabels:
      app: pusher-server
  template:
    metadata:
      labels:
        app: pusher-server
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/port: "6001"
        prometheus.io/path: "/metrics"
    spec:
      containers:
        - name: pusher-server
          image: your-registry/pusher-server:latest
          ports:
            - containerPort: 6001
          env:
            - name: PUSHER_CONFIG
              valueFrom:
                secretKeyRef:
                  name: pusher-config
                  key: config.json
          resources:
            requests:
              memory: "256Mi"
              cpu: "250m"
            limits:
              memory: "2Gi"
              cpu: "2000m"
          readinessProbe:
            httpGet:
              path: /health
              port: 6001
            initialDelaySeconds: 5
            periodSeconds: 10
          livenessProbe:
            httpGet:
              path: /health
              port: 6001
            initialDelaySeconds: 15
            periodSeconds: 30
---
apiVersion: v1
kind: Service
metadata:
  name: pusher-server
spec:
  selector:
    app: pusher-server
  ports:
    - port: 6001
      targetPort: 6001
  type: ClusterIP
```

```bash
# Create the config secret
kubectl create secret generic pusher-config \
  --from-file=config.json=./config.prod.json
```

::: warning Keep one replica
All channel and presence state lives in the process, so run exactly one replica. With more, a broadcast only reaches connections on the pod that received the REST call.
:::

## TLS

TLS is configured but currently terminates at the reverse proxy (Nginx/Traefik/AWS ALB). Native TLS via `tls.enabled` is reserved for future releases.

## Graceful shutdown

On `SIGTERM` (the signal Kubernetes, systemd, and Docker send to ask a process to stop) the server runs a coordinated drain:

1. Every connected WebSocket receives a Pusher `error(4200)` "please reconnect" frame, so clients reconnect once the server is back. Each connection's writer task drains its outbound queue and emits a clean WebSocket Close frame.
2. SSE streams, including the dashboard's, end.
3. New WebSocket upgrades and SSE requests that arrive during the drain get `503 Service Unavailable` with `Retry-After: 1`.
4. The process exits as soon as every connection has closed (usually well under a second), and after `shutdown_grace_period_secs` (default `30`) at most, even if some sockets haven't closed.

Tune the grace period to your environment. Behind nginx, 30 s is usually enough; behind a slow client tier (mobile, satellite) you may want 60–120 s.

For Kubernetes, set `terminationGracePeriodSeconds` *higher* than `shutdown_grace_period_secs` so the kubelet waits for the drain instead of `SIGKILL`-ing mid-flight:

```yaml
spec:
  terminationGracePeriodSeconds: 45   # > shutdown_grace_period_secs
  containers:
    - name: pusher-server
      lifecycle:
        preStop:
          exec:
            command: ["sleep", "5"]   # let LB stop sending new traffic first
```

For systemd, `TimeoutStopSec=` should also exceed `shutdown_grace_period_secs`.

## Load shedding

Set `max_total_connections` to a value comfortably below your `LimitNOFILE` ceiling (each WebSocket is one fd, plus a small overhead). Connections past the cap are refused at upgrade time with `503 Service Unavailable` + `Retry-After: 5` and counted in `pusher_connections_shed_total{reason="upgrade_refused"}`.

```json
{
  "max_total_connections": 950000
}
```

This protects against:
- Misconfigured clients in reconnect storms.
- A single tenant configuring `max_connections` higher than the host can sustain.
- File-descriptor exhaustion that would otherwise break unrelated subsystems (webhook HTTP client, log files).

## Health checks

| Endpoint | Method | Success response |
|---|---|---|
| `/health` | GET | `200 {"status":"ok","timestamp":"..."}` |
| `/metrics` | GET | `200` Prometheus text format |
| `/stats` | GET | `200` JSON connection counts |

Use `/health` for load-balancer and Kubernetes probes. Use `/metrics` for Prometheus scraping.

::: tip Use the integration test as a deploy smoke test
The repo ships with a real Pusher protocol round-trip in `tests/protocol.rs` (boots the router on an ephemeral port, opens a WebSocket, signs a REST call, asserts the broadcast). Wire it into your deploy pipeline:

```bash
cargo test --release
```

The included GitHub Actions workflow (`.github/workflows/ci.yml`) runs it on every push and PR.

For a **live** deployment, `scripts/deploy_smoke.py` (Python 3, no dependencies) checks HTTPS, a WebSocket round-trip, signed publishing, private-channel auth, that `/metrics` isn't public, and that the server sees real client IPs. See [`deploy/README.md`](https://github.com/anilkumarthakur60/rust-socket/blob/main/deploy/README.md).
:::

## Load testing

Run the bundled load tester from another machine against your deployment:

```bash
ulimit -n 65536
cargo run --release --example bench -- \
  --url https://ws.example.com --app-id my-app --key my-app-key --secret "$MY_APP_SECRET" \
  --subs 5000 --channels 10 --rate 200 --duration 30
```

It reports delivery rate, message loss and end-to-end latency. The k6 script `scripts/loadtest.js` is an alternative. See [load testing](/guide/operations#load-testing) for all flags, reference numbers and how to read the results.

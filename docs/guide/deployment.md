# Deployment

## Docker

### Dockerfile

```dockerfile
# ── Build stage ────────────────────────────────────────────────────────────────
FROM rust:1.80-slim AS builder
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release

# ── Runtime stage ──────────────────────────────────────────────────────────────
FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/pusher-server /usr/local/bin/pusher-server

EXPOSE 6001
ENTRYPOINT ["pusher-server"]
```

```bash
docker build -t pusher-server .
docker run -p 6001:6001 \
  -e APP_ID=my-app \
  -e APP_KEY=my-key \
  -e APP_SECRET=my-secret \
  pusher-server
```

### Docker Compose (with Redis)

```yaml
version: '3.9'

services:
  pusher-server:
    build: .
    ports:
      - "6001:6001"
    environment:
      RUST_LOG: info
    volumes:
      - ./config.json:/app/config.json:ro
    depends_on:
      redis:
        condition: service_healthy
    restart: unless-stopped

  redis:
    image: redis:7-alpine
    command: redis-server --save "" --appendonly no
    healthcheck:
      test: ["CMD", "redis-cli", "ping"]
      interval: 5s
      timeout: 3s
      retries: 5
    restart: unless-stopped
```

```json
{
  "host": "0.0.0.0",
  "port": 6001,
  "apps": [{ "id": "app-1", "key": "key-1", "secret": "secret-1", "name": "App" }],
  "redis": {
    "enabled": true,
    "url": "redis://redis:6379",
    "channel": "pusher:broadcast"
  }
}
```

```bash
docker compose up -d
```

## systemd

```ini
# /etc/systemd/system/pusher-server.service
[Unit]
Description=pusher-server WebSocket server
After=network.target redis.service
Wants=redis.service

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
    least_conn;
    server 127.0.0.1:6001;
    server 127.0.0.1:6002;   # second node (with Redis)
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

::: tip Sticky sessions
For single-node deployments (no Redis), ensure all WebSocket connections from the same app hit the same backend node. With Redis enabled, any node can handle any client.
:::

## Kubernetes

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: pusher-server
spec:
  replicas: 3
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

::: warning Redis required for Kubernetes
When running multiple replicas, enable Redis so broadcasts reach all pods. Without Redis, a broadcast only reaches connections on the pod that received the REST call.
:::

## TLS

TLS is configured but currently terminates at the reverse proxy (Nginx/Traefik/AWS ALB). Native TLS via `tls.enabled` is reserved for future releases.

## Graceful shutdown

On `SIGTERM` (the signal Kubernetes, systemd, and Docker send to ask a process to stop) the server runs a coordinated drain:

1. Every connected WebSocket receives a Pusher `error(4200)` "please reconnect" frame so clients can move to a healthy node.
2. The HTTP listener stops accepting new TCP connections. New WebSocket upgrades that arrive during the drain return `503 Service Unavailable` with `Retry-After: 1`.
3. Each connection's writer task drains its outbound queue and emits a clean WebSocket Close frame.
4. After `shutdown_grace_period_secs` (default `30`) the process exits even if some sockets haven't closed.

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
- File-descriptor exhaustion that would otherwise break unrelated subsystems (Redis, webhook HTTP client, log files).

## Health checks

| Endpoint | Method | Success response |
|---|---|---|
| `/health` | GET | `200 {"status":"ok","timestamp":"..."}` |
| `/metrics` | GET | `200` Prometheus text format |
| `/stats` | GET | `200` JSON connection counts |

Use `/health` for load balancer and Kubernetes probes. Use `/metrics` for Prometheus scraping.

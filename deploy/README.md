# Deploying to a VPS

Everything needed to run pusher-server as a **single instance** on one VPS,
with HTTPS, serving any number of applications.

```
                 ┌──────────────── VPS ────────────────┐
 browsers /      │  Caddy :443 (TLS, Let's Encrypt)     │
 mobile apps ───▶│     │  wss://ws.example.com/app/…    │
                 │     ▼                                │
 your backends ─▶│  pusher-server :6001 (not exposed)  │
  (REST, signed) │     config.json + apps.d/*.json      │
                 └──────────────────────────────────────┘
```

| File | Purpose |
|---|---|
| `docker-compose.yml` | pusher-server + Caddy (Option A) |
| `Caddyfile` | TLS + reverse proxy; hides `/metrics` and `/stats` |
| `config.json` | Hardened server config (no secrets; uses `${VAR}`) |
| `apps.d/my-app.json.example` | Template for one application |
| `.env.example` | Domain, admin key and app secrets |
| `pusher-server.service` | systemd unit (Option B) |
| `nginx.conf` | nginx site (Option B) |

## Before you start

- A VPS with a public IP (1 vCPU / 1 GB RAM handles thousands of sockets).
- A DNS `A` (and `AAAA`, if you use IPv6) record, e.g. `ws.example.com`, pointing at it.
- Ports **80** and **443** open in the firewall (`ufw allow 80,443/tcp`).
  Port 6001 does **not** need to be open.

## Option A — Docker Compose + Caddy (recommended)

```bash
git clone https://github.com/anilkumarthakur60/rust-socket.git
cd rust-socket/deploy

cp .env.example .env
# edit .env: PUSHER_DOMAIN, ADMIN_KEY=$(openssl rand -hex 24), MY_APP_SECRET=$(openssl rand -hex 32)

cp apps.d/my-app.json.example apps.d/my-app.json
# edit apps.d/my-app.json: id, key, name

GIT_SHA=$(git rev-parse --short HEAD) docker compose up -d --build
docker compose logs -f pusher-server
```

Check it:

```bash
curl https://ws.example.com/health        # {"status":"ok",...}
```

Then run the end-to-end smoke test (Python 3 standard library only, so it
runs anywhere). It connects a real WebSocket over `wss://`, publishes a signed
REST event and checks it arrives, verifies private-channel auth with your
secret, confirms `/metrics` / `/stats` aren't public and unsigned `/auth` is
rejected, and checks the server sees your real IP rather than Caddy's:

```bash
set -a; . ./.env; set +a
python3 ../scripts/deploy_smoke.py --url "https://$PUSHER_DOMAIN" \
  --app-id my-app --key my-app-key --secret "$MY_APP_SECRET" \
  --admin-key "$ADMIN_KEY" --proxy-ip 172.30.0.2
```

CI runs this same stack and script on every pull request (the `deploy` job).

Dashboard: `https://ws.example.com/dashboard` (paste `ADMIN_KEY`).

### Adding another application

1. Create `apps.d/<name>.json` with a unique `id` and `key`, and
   `"secret": "${<NAME>_SECRET}"`.
2. Add `<NAME>_SECRET=...` to `.env`.
3. `docker compose up -d` (it recreates the container so the new env var is
   loaded).

Editing an existing app file needs no restart: `auto_reload` is on, so the
server picks up changes to `apps.d/` within a second.

### Upgrading

```bash
git pull
GIT_SHA=$(git rev-parse --short HEAD) docker compose up -d --build
```

Connected clients get a Pusher `4200` "reconnect" frame and reconnect by
themselves once the new container is up (a few seconds).

## Option B — binary + systemd + nginx

```bash
# Build (on the VPS or in CI) and install
cargo build --release
sudo install -m 755 target/release/pusher-server /usr/local/bin/

# Service user and config
sudo useradd --system --no-create-home --shell /usr/sbin/nologin pusher
sudo mkdir -p /etc/pusher-server/apps.d
sudo cp deploy/config.json /etc/pusher-server/
sudo cp deploy/apps.d/my-app.json.example /etc/pusher-server/apps.d/my-app.json
```

In `/etc/pusher-server/config.json`, set `"host": "127.0.0.1"` and
`"trusted_proxies": ["127.0.0.1", "::1"]` (nginx runs on the same host).

```bash
# Secrets (root-only)
sudo tee /etc/pusher-server/env >/dev/null <<EOF
ADMIN_KEY=$(openssl rand -hex 24)
MY_APP_SECRET=$(openssl rand -hex 32)
EOF
sudo chmod 600 /etc/pusher-server/env

# Validate before starting
sudo bash -c 'set -a; . /etc/pusher-server/env; CONFIG_PATH=/etc/pusher-server/config.json pusher-server check'

sudo cp deploy/pusher-server.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now pusher-server

# nginx + certificate
sudo cp deploy/nginx.conf /etc/nginx/sites-available/pusher   # replace ws.example.com
sudo ln -s /etc/nginx/sites-available/pusher /etc/nginx/sites-enabled/
sudo certbot --nginx -d ws.example.com
sudo nginx -t && sudo systemctl reload nginx
```

Reload apps after editing `apps.d/`: `sudo systemctl reload pusher-server`.

Building on macOS for a Linux x86-64 VPS:

```bash
rustup target add x86_64-unknown-linux-musl
brew install filosottile/musl-cross/musl-cross
CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=x86_64-linux-musl-gcc \
  cargo build --release --target x86_64-unknown-linux-musl
scp target/x86_64-unknown-linux-musl/release/pusher-server user@vps:/tmp/
```

Updating: copy the new binary to `/usr/local/bin/pusher-server`, then
`sudo systemctl restart pusher-server`. Clients get a `4200` reconnect frame
and come back within seconds.

## OS tuning (above a few thousand connections)

The compose file and systemd unit already raise the per-process fd limit.
For large connection counts also raise the kernel's backlog limits:

```bash
sudo tee /etc/sysctl.d/90-pusher.conf >/dev/null <<EOF
net.core.somaxconn = 8192
net.ipv4.tcp_max_syn_backlog = 8192
fs.file-max = 2097152
EOF
sudo sysctl --system
```

## Tuning `config.json`

| Setting | Shipped value | Notes |
|---|---|---|
| `max_total_connections` | `50000` | Keep below the fd limit (1 048 576 here) and what RAM allows: ~15 KB per connection, so 50 000 ≈ 750 MB. |
| `max_connections_per_ip` | `100` | Stops one client from opening thousands of sockets. Raise it if many of your users share an IP (offices, mobile carrier NAT). `0` disables. |
| `trusted_proxies` | `["172.30.0.2"]` | Caddy's fixed address on the compose network. Must match the proxy, or every client appears to share one IP. |
| `admin.debug_console` | `false` | Turn on to publish / sign private subscribes from the dashboard. Leave off in production unless you need it. |
| `auto_reload` | `true` | Watch `apps.d/` for changes. |

## Load-test your VPS

From another machine (your laptop is fine), point the bundled load tester at the deployment to see what this VPS handles:

```bash
ulimit -n 65536
cargo run --release --example bench -- \
  --url "https://$PUSHER_DOMAIN" --app-id my-app --key my-app-key --secret "$MY_APP_SECRET" \
  --subs 2000 --channels 10 --rate 100 --duration 30 --admin-key "$ADMIN_KEY"
```

Raise `--subs` and `--rate` until loss rises above 0% or latency gets too high for you, then set `max_total_connections` comfortably below that point. Remember `max_connections_per_ip` (100 in the shipped config): the bench's sockets all come from one IP, so raise it temporarily for the test. See [load testing](../docs/guide/operations.md) for reading the results.

## Security notes

- `/metrics` and `/stats` are unauthenticated; the shipped Caddyfile and
  nginx config return 404 for them publicly. Scrape them from the VPS itself.
- App **secrets** must only live on your servers (backend + this VPS). Browsers
  and mobile apps only ever get the app **key**.
- Private/presence channel auth is signed by **your backend** (see
  [Connect your app](../docs/guide/connect-your-app.md)).

# Dashboard tour

The admin dashboard at `/dashboard` is a single-page app embedded in the binary. Its two libraries (Alpine.js and Chart.js) are compiled in too, so the dashboard loads nothing from third-party CDNs, works without internet access, and is served with a strict Content-Security-Policy. It's the operational console: live throughput, classified errors, active connections, top channels, an in-browser WebSocket tester, and read-only per-app views — all without standing up Prometheus + Grafana.

This page walks every tab and explains what each panel is for.

## Setup

In `config.json`:

```json
{
  "admin": {
    "enabled": true,
    "key":     "${ADMIN_KEY}"
  }
}
```

The `${ADMIN_KEY}` syntax reads the value from the named environment variable so you can keep the secret out of disk. Then:

```bash
ADMIN_KEY="$(openssl rand -hex 24)" cargo run --release
```

Visit `http://localhost:6001/dashboard`, enter the key. It's compared in constant time, then cached in `sessionStorage` so you don't re-enter it on every refresh.

::: warning Disable in zero-trust environments
The admin API is gated by a single shared key. If your network perimeter is untrusted, run the dashboard behind your own SSO gateway or set `admin.enabled: false` and use Prometheus exclusively.
:::

## Sidebar layout

| Section | Tab | Purpose |
|---|---|---|
| **Monitor**    | Overview        | Single-page health summary |
| **Apps**       | Applications    | Per-app drill-down |
| **Telemetry**  | Throughput      | Per-app messages-per-second chart, 1m/1h/24h windows |
|                | Events          | Live tail of recent broadcasts |
|                | Errors          | Classified error log |
|                | Connections     | Paginated active-connections list |
| **Develop**    | Debug Console   | In-browser WebSocket tester ([guide](/guide/debug-console)) |

The dashboard is read-only: apps are managed in `apps.d/` (edit a file, then reload with `SIGHUP` or `auto_reload`).

The top bar shows current time and a Live / Disconnected pill driven by the `/dashboard/api/stream` SSE.

## Overview

Four headline cards across the top — connections, channels, published, delivered — each with a 20-point sparkline.

Below that:

**Error & Rate Metrics** — auth failures, rate-limit hits, connections rejected (per-app cap), messages dropped (missed by slow clients before they were disconnected with 4100). Sustained non-zero rates here are usually misconfigured clients.

**Webhook Deliveries** — success / failed / success rate %. The progress bar shows long-term success ratio.

**Connections (60 s)** and **Messages/s (60 s)** charts — server-side rolling history (no longer a fresh-load empty chart).

**Process card** — version, uptime, PID, worker thread count, shutdown state, plus three live gauges for CPU%, RSS in MB, and open file-descriptor count (Linux/macOS).

**Capacity events** — `pusher_connections_shed_total` and `pusher_webhook_queue_overflows_total`. Either climbing means you're hitting a configured limit; check Errors for the kind breakdown.

**Top channels** — toggle between "by subscribers" and "by activity" (cumulative messages published). Useful for spotting hot channels you forgot you had.

## Throughput

Stacked area chart of per-app message rate. Window selector chooses resolution:

| Window | Resolution | Use case |
|---|---|---|
| **1 minute** | 1 second buckets, 60 points | Real-time spikes, deploy verification |
| **1 hour**   | 1 minute buckets, 60 points | Recent traffic shape |
| **24 hours** | 1 hour buckets, 24 points | Daily/weekly patterns |

Backed by a 1 Hz sampler that reads `pusher_messages_published_total` and computes per-tick deltas. The 1m tier rolls into the 1h tier every minute; the 1h tier rolls into the 24h tier every hour. Total memory ~250 KB at 100 apps.

The "Total in window" badge top-right is the sum across all visible apps.

## Events

Live tail of the last 1 000 published events. Each app also keeps its own last 200 events and 200 errors; its page, its health status and the app filter read those, so a busy app can't push a quiet app's history out.

| Column | What it means |
|---|---|
| **Time**    | hh:mm:ss when the event hit the server |
| **Source**  | `rest` (REST API) or `client` (relayed `client-*` event) |
| **App**     | App id |
| **Channel** | Target channel |
| **Event**   | Event name |
| **Bytes**   | Raw payload size — useful for spotting accidental megabytes |
| **Socket**  | Originating socket id (when applicable) |

**Pause** stops the auto-refresh so you can read fast traffic without it scrolling. **Filter by app** and **filter by channel** are debounced; both work with arbitrary substrings.

This is the killer feature for debugging "why didn't my client receive the event" — every published event shows up here regardless of whether anyone was subscribed.

## Errors

Classified log of the last 500 errors. Each row is timestamped and labelled with a `kind`:

| Kind                   | When it fires |
|------------------------|---|
| `auth_failure`         | HMAC mismatch on a private/presence subscribe |
| `rate_limit`           | A connection went over `rate_limit` or `max_client_events_per_second` (at most one entry per second per connection) |
| `payload_too_large`    | Inbound frame exceeded `max_event_payload_kb` |
| `invalid_json`         | Inbound frame couldn't be parsed |
| `app_limit_reached`    | Per-app `max_connections` or `max_connections_per_ip` exceeded at upgrade |
| `global_limit_reached` | Process-wide `max_total_connections` exceeded |
| `subscribe_failed`     | Bad subscribe data, name too long, presence full, or per-conn cap |
| `webhook_failed`       | Webhook delivery failed all its attempts, or the receiver answered 4xx |
| `webhook_overflow`     | A webhook queue (shared, or the destination's own) was full, job dropped |
| `message_dropped`      | A slow client fell more than `channel_capacity` messages behind and was disconnected (4100, or its SSE stream ended); names the channel and the count missed |

The breakdown row at the top shows kind counts across the retained window — sort of a mini-histogram. Filter dropdowns let you drill into one kind or one app at a time.

If your dashboard shows a sudden spike in `auth_failure`, your client SDK probably has the wrong app key or your auth backend is signing with the wrong secret. If `webhook_overflow` is non-zero, raise `webhook_queue_depth` or scale your webhook receiver.

## Connections

Paginated list of every live WebSocket. 50 rows per page, newest first.

| Column | What it means |
|---|---|
| **Socket ID**  | Pusher-format socket id (`123456789.987654321`) |
| **App**        | Which app this socket belongs to |
| **IP**         | Client's address; behind a reverse proxy, taken from `X-Forwarded-For` / `X-Real-IP` when the proxy is listed in `trusted_proxies` |
| **User**       | The user id the socket signed in as with `pusher:signin` (user authentication), or `—` |
| **Age**        | Time since the upgrade succeeded |
| **Subs**       | Current number of subscribed channels |
| **Connected at** | Wall-clock connect time |

Combined with the Events tab, this answers questions like "is socket X still connected?" and "how many channels has client Y subscribed to?". Filter by app to narrow to a single tenant.

::: tip Memory footprint
The connection registry holds a few hundred bytes per socket (id, app, IP, signed-in user, counters): around 25 MB per 100 000 connections, a small part of the ~15 KB each connection costs in total. It also backs `terminate_connections` for signed-in users, so it is always on.
:::

## Applications

Lists every app with its status (Enabled / Disabled) and live counts (connections, channels, capacity progress bar). Click a row to expand it: a link to the app's own page, and the channels with the most subscribers (up to 100, with the total count), type-tagged (public / private / presence).

## Per-app page

`/dashboard/apps/{id}` shows one app on its own: connections, channels, throughput, recent events and errors, and a health status. It accepts the admin key or the app's `viewer_key`, so a team can watch its own app without seeing the others. Opened from the app list, it reuses the admin key you signed in with.

## API equivalents

Every dashboard view is a thin wrapper over a JSON endpoint, so you can build your own UI or alerting from the same data:

| Tab | Endpoint |
|---|---|
| Overview metrics | `GET /dashboard/api/overview` |
| Live SSE stream  | `GET /dashboard/api/stream` |
| Process info     | `GET /dashboard/api/process` |
| Apps list        | `GET /dashboard/api/apps` (webhooks as URL, event types and whether a secret is set; never the secret) |
| Config (redacted) | `GET /dashboard/api/config` (the apps as currently loaded, secrets as `"***"`) |
| Channels list    | `GET /dashboard/api/apps/{id}/channels?limit=N` (most subscribers first; default 100, max 1 000; with `total`) |
| Top channels     | `GET /dashboard/api/top-channels?by=subs\|activity&limit=N` |
| Throughput       | `GET /dashboard/api/throughput?window=1m\|1h\|24h` |
| Recent events    | `GET /dashboard/api/recent-events?limit=N&app_id=&channel=` |
| Recent errors    | `GET /dashboard/api/recent-errors?limit=N&app_id=&kind=` |
| Connections      | `GET /dashboard/api/connections?limit=N&offset=N&app_id=` |
| One app          | `GET /dashboard/api/apps/{id}`, and `/connections`, `/channels`, `/events`, `/errors`, `/throughput`, `/health` under it |
| Sign auth        | `POST /dashboard/api/sign` (only with `admin.debug_console`) |
| Direct publish   | `POST /dashboard/api/publish` (only with `admin.debug_console`) |

All require the `X-Admin-Key: <key>` header; the per-app endpoints also accept that app's `viewer_key`. A key in the URL (`?key=`) is not accepted, since proxies and browsers log URLs; the dashboard reads the live `/stream` with `fetch()`, which can send the header.

## When to use the dashboard vs Prometheus

The dashboard is for *operating right now*: incident response, debugging a specific tenant, watching a deploy go through. It's in-memory and non-persistent.

For long-term retention, point Prometheus at `/metrics`. The same telemetry is exposed there as cumulative counters; Grafana queries on top of that handle "how does this compare to last week" — a question the in-process ring buffers can't answer.

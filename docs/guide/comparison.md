# Compared with Soketi and Reverb

pusher-server, [Soketi](https://soketi.app) and [Laravel Reverb](https://reverb.laravel.com) all speak the Pusher protocol, so the same client and server SDKs work with each of them. This page sets out what each one does, and how each one did under the same load on the same machine. Where another server does better, it says so.

## Features

Checked against the source of Soketi 1.6.1 and Reverb 1.12.0 (October 2026).

| | pusher-server | Soketi 1.6 | Reverb 1.12 | Pusher Channels |
|---|:---:|:---:|:---:|:---:|
| Self-hosted, open source | ✅ | ✅ | ✅ | ❌ hosted |
| What you deploy | one ~5 MB binary | a Node.js app | a PHP process inside a Laravel app | — |
| Several nodes behind a load balancer | ❌ one instance | ✅ Redis or NATS adapter | ✅ Redis pub/sub | ✅ |
| Public, private, encrypted and presence channels; client events | ✅ | ✅ | ✅ | ✅ |
| Cache channels | ✅ | ✅ | ✅ | ✅ |
| User sign-in and sending to a user | ✅ | ✅ | ❌ | ✅ |
| Terminating a user's connections | ✅ | ✅ | only users in presence channels | ✅ |
| Watchlist events | ✅ | ❌ | ❌ | ✅ |
| Subscription count events | ✅ (opt-in per app) | ❌ | ❌ | ✅ (opt-in) |
| Webhooks | ✅ 4 attempts over ~20 s | ✅ retried only with the Redis or SQS queue | ❌ | ✅ |
| Prometheus metrics | ✅ | ✅ | ❌ | — |
| Built-in dashboard | ✅ fleet and per-app pages, event tail, Debug Console | ❌ | connection and message cards for Laravel Pulse | ✅ |
| Apps changed without a restart | ✅ edit `apps.d/`, then SIGHUP or file watch | ✅ with a MySQL, PostgreSQL or DynamoDB app store | ❌ restart | ✅ |
| Graceful shutdown on `SIGTERM` | ✅ | ✅ | ✅ | — |

The one thing pusher-server deliberately doesn't do is spread one app over several servers: Soketi and Reverb can, through Redis (or NATS, for Soketi). pusher-server runs as one process; you scale it with a bigger machine.

## Measured

One Apple M4 laptop (4 performance and 6 efficiency cores, 16 GB, macOS 26), every server with its default settings and one app, and the load generator, [`examples/bench.rs`](https://github.com/anilkumarthakur60/rust-socket/blob/main/examples/bench.rs), on the same machine over loopback. Soketi 1.6.1 ran on Node.js 18.20.8; Reverb 1.12.0 on PHP 8.4 and Laravel 13, with ReactPHP's default event loop. Every run started a fresh server, and the order of the servers rotated between rounds.

Reverb ran only the 900-subscriber loads. Its default event loop uses `select()`, which handles at most 1 024 open files; more needs the `ev`, `event` or `uv` PHP extension, which wasn't installed.

### Memory

Peak RSS with idle subscribers spread over 10 channels:

| Connections | pusher-server | Soketi | Reverb |
|---|---:|---:|---:|
| 1 | **13 MB** | 114 MB | 61 MB |
| 900 | **21 MB** | 124 MB | 76 MB |
| 10 000 | **~70 MB** | 153 MB | — |

pusher-server starts small and adds about 6 KB per connection. Soketi starts at 114 MB but adds only about 4 KB per connection, so somewhere past 55 000 connections it would use less memory than pusher-server (extrapolated, not measured). Reverb adds about 17 KB per connection.

### Latency

Each load ran for 15 s with 100-byte events, three times per server. Latency is from the REST publish to the subscriber receiving the event, in milliseconds: the median of the three runs, with the range in brackets. Peak RSS was sampled every 0.5 s during the runs. No server lost a message in any run.

| Load | Server | p50 | p99 | Peak RSS |
|---|---|---:|---:|---:|
| 900 subscribers on 10 channels, 200 events/s (18 000 deliveries/s) | pusher-server | **0.76** (0.73–0.86) | **2.5** (2.4–1 967 ¹) | **21 MB** |
| | Soketi | 1.68 (1.68–1.92) | 4.8 (4.0–14.4) | 112–126 MB |
| | Reverb | 2.14 (2.14–2.17) | 5.3 (4.7–6.4) | 76 MB |
| 900 subscribers on 1 channel, 100 events/s (90 000 deliveries/s) | pusher-server | **2.33** (2.30–2.42) | **6.2** (5.8–24.3) | **17–22 MB** |
| | Soketi | 3.00 (2.96–3.48) | 6.4 (6.1–17.1) | 115–125 MB |
| | Reverb | 4.92 (4.92–5.81) | 7.5 (7.4–135) | 59–77 MB |
| 10 000 subscribers on 1 channel, 10 events/s (100 000 deliveries/s) | pusher-server | **19.3** (19.3–21.2) | 53 (46–140) | **56–73 MB** |
| | Soketi | 23.9 (22.9–28.5) | **48** (45–353 ²) | 164–183 MB |
| 10 000 subscribers on 1 channel, 20 events/s (200 000 deliveries/s) | pusher-server | **18.9** (18.8–21.7) | **41** (36–62) | **65–73 MB** |
| | Soketi | 24.1 (23.9–266 ²) | 55 (51–1 600 ²) | 173–184 MB |

¹ One run stalled for about 2 s. Five more runs of the same load didn't (p99 1.9–4.6 ms).
² Soketi's third run of each 10 000-subscriber load stalled for up to 2 s.

Runs like these happened with both pusher-server and Soketi, and a milder one with Reverb (p99 135 ms): on this laptop, delivery now and then stops for up to a couple of seconds whichever server is running, and the same load run again doesn't stop. The medians are the fairer comparison; the ranges show what a bad run looks like.

With 10 000 subscribers on one channel, every event is 10 000 socket writes, and latency is mostly the time to reach the last subscriber. Both servers had slower seconds in most of those runs (seen with `bench --timeline`); pusher-server's median latency was about 20% lower, and Soketi's p99 slightly lower at 100 000 deliveries/s.

### CPU

CPU cycles per delivered message, counted by `/usr/bin/time -l` over the whole run (connecting the subscribers included), two runs each:

| Load | pusher-server | Soketi | Reverb |
|---|---:|---:|---:|
| 900 subscribers on 10 channels, 200 events/s | **26 800–30 700** | 37 500–38 500 | 56 800–64 500 |
| 900 subscribers on 1 channel, 100 events/s | 19 600–21 300 | **18 500–19 600** | 23 000–26 200 |
| 10 000 subscribers on 1 channel, 10 events/s | 29 100–31 700 | 29 500–35 500 | — |

With one channel and many subscribers, pusher-server and Soketi cost about the same per message; Soketi 5–10% less at 900 subscribers. With more channels and fewer subscribers each, pusher-server costs about 25% less. Reverb costs more than either. pusher-server spreads the work over every core; Soketi and Reverb each run their event loop on one.

### What these numbers don't show

- One machine, with the load generator competing for it. Absolute numbers on a Linux server with the load generator elsewhere will be different, probably better for all three.
- Only fan-out: one REST publish delivered to many subscribers. Presence-heavy loads, client events and webhooks weren't measured.
- Each server with its defaults. Soketi and Reverb may do better tuned (for example Reverb with the `ev` extension).

To repeat a run, start a server on port 6001 with an app `app-1` / `app-key` / `app-secret`:

```bash
# pusher-server: config.json with
#   { "port": 6001, "apps": [{ "id": "app-1", "key": "app-key", "secret": "app-secret",
#                              "max_connections": 200000 }] }
./pusher-server

# Soketi (npm install -g @soketi/soketi)
SOKETI_PORT=6001 SOKETI_DEFAULT_APP_ID=app-1 SOKETI_DEFAULT_APP_KEY=app-key \
  SOKETI_DEFAULT_APP_SECRET=app-secret soketi start

# Reverb, in a Laravel app whose .env sets REVERB_APP_ID=app-1,
# REVERB_APP_KEY=app-key and REVERB_APP_SECRET=app-secret
php artisan reverb:start --port=6001
```

then run the same load against it:

```bash
ulimit -n 65536
cargo run --release --example bench -- --url http://127.0.0.1:6001 \
  --app-id app-1 --key app-key --secret app-secret \
  --subs 900 --channels 10 --rate 200 --duration 15
```

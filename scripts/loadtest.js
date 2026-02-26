// k6 load test for pusher-server.
//
// Two scenarios run side by side:
//
//   1. `subscribers` — opens N concurrent WebSocket connections, each
//      subscribing to a shared public channel and consuming broadcasts.
//   2. `publishers`  — every second, posts a Pusher-signed REST event so
//      every subscriber receives one frame per tick.
//
// Default load: 1 000 subscribers + 5 publishes/s (5 000 fan-outs/s). To
// rerun with the README's "10 k headline" config, set VUS=10000 SUBS=10000.
//
// Run:
//   APP_ID=test-app APP_KEY=test-key APP_SECRET=test-secret \
//     k6 run --duration 60s scripts/loadtest.js
//
// Live tuning:
//   k6 run -e SUBS=5000 -e PUB_RATE=20 scripts/loadtest.js
//
// Output:
//   k6 prints throughput, per-VU latency percentiles, and any frame errors.
//   Cross-check with `/dashboard` at the same time to see the live
//   subscriber count climb on the Connections tab.

import ws       from 'k6/ws';
import http     from 'k6/http';
import crypto   from 'k6/crypto';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const HOST     = __ENV.HOST       || '127.0.0.1:6001';
const APP_ID   = __ENV.APP_ID     || 'app-1';
const APP_KEY  = __ENV.APP_KEY    || 'app-key';
const APP_SECRET = __ENV.APP_SECRET || 'app-secret';
const SUBS     = parseInt(__ENV.SUBS     || '1000', 10);
const PUB_RATE = parseInt(__ENV.PUB_RATE || '5',    10);
const DURATION = __ENV.DURATION || '60s';
const CHANNEL  = __ENV.CHANNEL  || 'loadtest-channel';

const recvCounter = new Counter('frames_received');
const recvLatency = new Trend('frame_latency_ms');

export const options = {
  scenarios: {
    subscribers: {
      executor:    'per-vu-iterations',
      vus:         SUBS,
      iterations:  1,
      maxDuration: DURATION,
      exec:        'subscriber',
    },
    publishers: {
      executor: 'constant-arrival-rate',
      rate:     PUB_RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(2, Math.ceil(PUB_RATE / 10)),
      exec:     'publisher',
    },
  },
  thresholds: {
    // 99% of broadcast frames should reach a subscriber within 250 ms.
    frame_latency_ms: ['p(99)<250'],
    // No HTTP failures from the publisher.
    http_req_failed:  ['rate<0.01'],
  },
};

export function subscriber() {
  const url = `ws://${HOST}/app/${APP_KEY}`;
  const res = ws.connect(url, null, function (socket) {
    socket.on('message', (raw) => {
      const f = JSON.parse(raw);
      if (f.event === 'pusher:connection_established') {
        socket.send(JSON.stringify({
          event: 'pusher:subscribe',
          data:  { channel: CHANNEL },
        }));
      } else if (f.channel === CHANNEL && !f.event.startsWith('pusher')) {
        recvCounter.add(1);
        // Publisher embeds `t_ms` in the data string so we can measure
        // wall-clock delivery latency on the consumer side.
        try {
          const data = typeof f.data === 'string' ? JSON.parse(f.data) : f.data;
          if (data && data.t_ms) recvLatency.add(Date.now() - data.t_ms);
        } catch (_) {}
      }
    });

    // Hold the socket open for the rest of the scenario duration.
    socket.setTimeout(() => socket.close(), parseDurationMs(DURATION));
  });

  check(res, { 'ws status 101': (r) => r && r.status === 101 });
}

export function publisher() {
  const body = JSON.stringify({
    name:     'load-event',
    data:     JSON.stringify({ t_ms: Date.now() }),
    channels: [CHANNEL],
  });
  const bodyMd5 = hex(crypto.md5(body, 'binary'));
  const ts = Math.floor(Date.now() / 1000).toString();

  const params = [
    ['auth_key',       APP_KEY],
    ['auth_timestamp', ts],
    ['auth_version',   '1.0'],
    ['body_md5',       bodyMd5],
  ].sort((a, b) => a[0].localeCompare(b[0]));
  const qs = params.map(([k, v]) => `${k}=${v}`).join('&');
  const path = `/apps/${APP_ID}/events`;
  const toSign = `POST\n${path}\n${qs}`;
  const sig = hex(crypto.hmac('sha256', APP_SECRET, toSign, 'binary'));

  const url = `http://${HOST}${path}?${qs}&auth_signature=${sig}`;
  const r = http.post(url, body, { headers: { 'Content-Type': 'application/json' } });
  check(r, { 'pub 200': (r) => r.status === 200 });
}

// ── helpers ──────────────────────────────────────────────────────────────────

function hex(bytes) {
  let s = '';
  for (let i = 0; i < bytes.length; i++) s += bytes.charCodeAt(i).toString(16).padStart(2, '0');
  return s;
}

function parseDurationMs(s) {
  const m = /^(\d+)([smhd])$/.exec(s);
  if (!m) return 60_000;
  const n = parseInt(m[1], 10);
  return n * { s: 1_000, m: 60_000, h: 3_600_000, d: 86_400_000 }[m[2]];
}

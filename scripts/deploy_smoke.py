#!/usr/bin/env python3
"""End-to-end smoke test for a deployed pusher-server.

Standard library only, so it runs on any VPS or CI runner:

    python3 scripts/deploy_smoke.py --url https://ws.example.com \\
        --app-id my-app --key my-app-key --secret "$MY_APP_SECRET" \\
        [--admin-key "$ADMIN_KEY"] [--proxy-ip 172.30.0.2] [--insecure]

Checks, in order:
  1. GET /health is 200
  2. /metrics and /stats are not publicly reachable (404)
  3. GET /version
  4. WebSocket connects; connection_established carries string `data`
  5. Subscribe to a public channel; a signed REST publish arrives on it
  6. Subscribe to a private channel with a locally signed token
  7. Unsigned POST /apps/{id}/auth is rejected (403)
  8. With --admin-key: the dashboard sees this client's real IP, not the
     reverse proxy's (--proxy-ip), i.e. `trusted_proxies` is correct

Exits non-zero on the first failure.
"""

import argparse
import base64
import hashlib
import hmac
import json
import os
import socket
import ssl
import struct
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


def fail(msg):
    print(f"FAIL  {msg}")
    sys.exit(1)


def ok(msg):
    print(f"ok    {msg}")


# ── HTTP ──────────────────────────────────────────────────────────────────────


def http(method, url, body=None, headers=None, ctx=None):
    req = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, context=ctx, timeout=10) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


def signed_query(key, secret, method, path, body=b"", extra=None):
    params = {
        "auth_key": key,
        "auth_timestamp": str(int(time.time())),
        "auth_version": "1.0",
    }
    if body:
        params["body_md5"] = hashlib.md5(body).hexdigest()
    params.update(extra or {})
    qs = "&".join(f"{k}={params[k]}" for k in sorted(params))
    sig = hmac.new(secret.encode(), f"{method}\n{path}\n{qs}".encode(), hashlib.sha256)
    return f"{qs}&auth_signature={sig.hexdigest()}"


# ── Minimal WebSocket client (RFC 6455, text frames only) ─────────────────────


class WebSocket:
    def __init__(self, url, ctx):
        u = urllib.parse.urlparse(url)
        secure = u.scheme == "wss"
        port = u.port or (443 if secure else 80)
        sock = socket.create_connection((u.hostname, port), timeout=10)
        if secure:
            sock = ctx.wrap_socket(sock, server_hostname=u.hostname)
        self.sock = sock
        self.buf = b""
        key = base64.b64encode(os.urandom(16)).decode()
        path = u.path + (f"?{u.query}" if u.query else "")
        sock.sendall(
            (
                f"GET {path} HTTP/1.1\r\nHost: {u.netloc}\r\nUpgrade: websocket\r\n"
                f"Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\n"
                "Sec-WebSocket-Version: 13\r\n\r\n"
            ).encode()
        )
        while b"\r\n\r\n" not in self.buf:
            chunk = sock.recv(4096)
            if not chunk:
                raise ConnectionError("closed during handshake")
            self.buf += chunk
        head, self.buf = self.buf.split(b"\r\n\r\n", 1)
        status = head.split(b"\r\n", 1)[0]
        if b" 101 " not in status:
            raise ConnectionError(f"upgrade refused: {status.decode()}")

    def _read(self, n):
        while len(self.buf) < n:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("socket closed")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def send(self, obj):
        payload = json.dumps(obj).encode()
        header = bytes([0x81])
        n = len(payload)
        if n < 126:
            header += bytes([0x80 | n])
        elif n < 65536:
            header += bytes([0x80 | 126]) + struct.pack(">H", n)
        else:
            header += bytes([0x80 | 127]) + struct.pack(">Q", n)
        mask = os.urandom(4)
        masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
        self.sock.sendall(header + mask + masked)

    def recv(self):
        while True:
            b1, b2 = self._read(2)
            opcode, n = b1 & 0x0F, b2 & 0x7F
            if n == 126:
                n = struct.unpack(">H", self._read(2))[0]
            elif n == 127:
                n = struct.unpack(">Q", self._read(8))[0]
            data = self._read(n)
            if opcode == 0x1:
                return json.loads(data)
            if opcode == 0x8:
                raise ConnectionError("server closed the WebSocket")
            if opcode == 0x9:  # ping → pong
                self.sock.sendall(bytes([0x8A, 0x80]) + os.urandom(4))

    def wait_for(self, event, timeout=10):
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.sock.settimeout(max(0.1, deadline - time.time()))
            try:
                frame = self.recv()
            except socket.timeout:
                break
            if frame.get("event") == event:
                return frame
            if frame.get("event") in ("pusher:error", "pusher:subscription_error"):
                fail(f"server sent {frame}")
        fail(f"timed out waiting for {event}")


# ── Checks ────────────────────────────────────────────────────────────────────


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--url", required=True, help="https://ws.example.com")
    ap.add_argument("--app-id", required=True)
    ap.add_argument("--key", required=True)
    ap.add_argument("--secret", required=True)
    ap.add_argument("--admin-key")
    ap.add_argument("--proxy-ip", action="append", default=[],
                    help="reverse proxy address that must NOT appear as the client IP")
    ap.add_argument("--insecure", action="store_true", help="skip TLS verification")
    ap.add_argument("--allow-public-metrics", action="store_true",
                    help="don't fail when /metrics and /stats are reachable (e.g. no proxy)")
    a = ap.parse_args()

    base = a.url.rstrip("/")
    ctx = ssl.create_default_context()
    if a.insecure:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE

    status, _ = http("GET", f"{base}/health", ctx=ctx)
    if status != 200:
        fail(f"/health returned {status}")
    ok("/health")

    if not a.allow_public_metrics:
        for path in ("/metrics", "/stats"):
            status, _ = http("GET", f"{base}{path}", ctx=ctx)
            if status != 404:
                fail(f"{path} is publicly reachable (HTTP {status}); block it at the proxy")
        ok("/metrics and /stats are not public")

    status, body = http("GET", f"{base}/version", ctx=ctx)
    ok(f"/version {body.strip()}")

    ws_url = base.replace("https://", "wss://").replace("http://", "ws://")
    ws = WebSocket(f"{ws_url}/app/{a.key}?protocol=7&client=smoke", ctx)
    est = ws.wait_for("pusher:connection_established")
    if not isinstance(est.get("data"), str):
        fail(f"connection_established data should be a JSON string: {est}")
    socket_id = json.loads(est["data"])["socket_id"]
    ok(f"WebSocket connected, socket_id={socket_id}")

    channel = f"smoke-{os.getpid()}-{int(time.time())}"
    ws.send({"event": "pusher:subscribe", "data": {"channel": channel}})
    ws.wait_for("pusher_internal:subscription_succeeded")
    ok(f"subscribed to {channel}")

    path = f"/apps/{a.app_id}/events"
    marker = os.urandom(6).hex()
    body = json.dumps({"name": "smoke", "channel": channel,
                       "data": json.dumps({"marker": marker})}).encode()
    status, resp = http("POST", f"{base}{path}?{signed_query(a.key, a.secret, 'POST', path, body)}",
                        body, {"Content-Type": "application/json"}, ctx)
    if status != 200:
        fail(f"signed REST publish returned {status}: {resp}")
    evt = ws.wait_for("smoke")
    if marker not in json.dumps(evt):
        fail(f"received event without our marker: {evt}")
    ok("signed REST publish delivered over the WebSocket")

    private = f"private-{channel}"
    sig = hmac.new(a.secret.encode(), f"{socket_id}:{private}".encode(), hashlib.sha256).hexdigest()
    ws.send({"event": "pusher:subscribe", "data": {"channel": private, "auth": f"{a.key}:{sig}"}})
    ws.wait_for("pusher_internal:subscription_succeeded")
    ok("private channel auth accepted (app secret matches)")

    status, _ = http("POST", f"{base}/apps/{a.app_id}/auth",
                     json.dumps({"socket_id": socket_id, "channel_name": private}).encode(),
                     {"Content-Type": "application/json"}, ctx)
    if status != 403:
        fail(f"unsigned /auth returned {status}, expected 403")
    ok("unsigned /apps/{id}/auth is rejected")

    if a.admin_key:
        status, body = http("GET", f"{base}/dashboard/api/connections?app_id={a.app_id}&limit=500",
                            headers={"X-Admin-Key": a.admin_key}, ctx=ctx)
        if status != 200:
            fail(f"dashboard connections API returned {status}")
        rows = [c for c in json.loads(body)["connections"] if c["socket_id"] == socket_id]
        if not rows:
            fail("our socket is missing from the dashboard connections list")
        ip = rows[0]["remote_ip"]
        if ip in a.proxy_ip:
            fail(f"server sees the proxy's IP ({ip}) as the client: fix trusted_proxies")
        ok(f"server sees client IP {ip}")

    print("\nall checks passed")


if __name__ == "__main__":
    main()

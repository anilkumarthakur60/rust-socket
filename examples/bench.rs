//! Load test / benchmark for a running pusher-server.
//!
//! Opens `--subs` WebSocket subscribers spread over `--channels` public
//! channels, publishes signed REST events at `--rate` per second for
//! `--duration` seconds, and reports delivery rate, loss and end-to-end
//! latency (publish → received on the socket).
//!
//! ```bash
//! ulimit -n 65536   # one fd per socket, on both client and server
//! cargo run --release --example bench -- \
//!   --url http://127.0.0.1:6001 --app-id app-1 --key app-key --secret app-secret \
//!   --subs 5000 --channels 10 --rate 200 --duration 20
//! ```
//!
//! Run it from a different machine than the server for honest numbers; on
//! the same machine the client competes with the server for CPU.

use futures_util::{SinkExt, StreamExt};
use pusher_server::crypto::hmac_sha256;
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::Semaphore;
use tokio_tungstenite::tungstenite::Message;

struct Args {
    url: String,
    app_id: String,
    key: String,
    secret: String,
    subs: usize,
    channels: usize,
    rate: u64,
    duration: u64,
    payload: usize,
    connect_concurrency: usize,
    admin_key: Option<String>,
    timeline: bool,
}

const USAGE: &str = "\
Usage: bench [--url URL] [--app-id ID] [--key KEY] [--secret SECRET]
             [--subs N] [--channels N] [--rate EVENTS_PER_SEC] [--duration SECS]
             [--payload BYTES] [--connect-concurrency N] [--admin-key KEY]
             [--timeline]

Defaults: --url http://127.0.0.1:6001 --app-id app-1 --key app-key
          --secret app-secret --subs 1000 --channels 10 --rate 100
          --duration 20 --payload 100 --connect-concurrency 200
With --admin-key, the server's RSS, CPU and open files are printed at the end.
With --timeline, latency is also printed for each second of publishing, to
tell a stall from a steady slowdown.";

/// Print `message` and the usage, then exit with status 2.
fn usage_error(message: &str) -> ! {
    eprintln!("{message}\n\n{USAGE}");
    std::process::exit(2)
}

fn parse_args() -> Args {
    let mut a = Args {
        url: "http://127.0.0.1:6001".into(),
        app_id: "app-1".into(),
        key: "app-key".into(),
        secret: "app-secret".into(),
        subs: 1000,
        channels: 10,
        rate: 100,
        duration: 20,
        payload: 100,
        connect_concurrency: 200,
        admin_key: None,
        timeline: false,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut val = || {
            it.next()
                .unwrap_or_else(|| usage_error(&format!("{flag} needs a value")))
        };
        let number = |v: String| {
            v.parse()
                .unwrap_or_else(|_| usage_error(&format!("{flag} needs a number, got {v:?}")))
        };
        match flag.as_str() {
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            "--url" => a.url = val(),
            "--app-id" => a.app_id = val(),
            "--key" => a.key = val(),
            "--secret" => a.secret = val(),
            "--subs" => a.subs = number(val()),
            "--channels" => a.channels = number(val()),
            "--rate" => a.rate = number(val()) as u64,
            "--duration" => a.duration = number(val()) as u64,
            "--payload" => a.payload = number(val()),
            "--connect-concurrency" => a.connect_concurrency = number(val()),
            "--admin-key" => a.admin_key = Some(val()),
            "--timeline" => a.timeline = true,
            other => usage_error(&format!("unknown flag {other}")),
        }
    }
    if a.subs == 0 || a.channels == 0 || a.rate == 0 || a.connect_concurrency == 0 {
        usage_error("--subs, --channels, --rate and --connect-concurrency must be at least 1");
    }
    a.url = a.url.trim_end_matches('/').to_string();
    a
}

fn now_micros() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
}

fn pct(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i] as f64 / 1000.0
}

fn signed_url(a: &Args, path: &str, body: &str) -> String {
    let qs = format!(
        "auth_key={}&auth_timestamp={}&auth_version=1.0&body_md5={:x}",
        a.key,
        now_micros() / 1_000_000,
        md5::compute(body)
    );
    let sig = hmac_sha256(&a.secret, &format!("POST\n{path}\n{qs}"));
    format!("{}{path}?{qs}&auth_signature={sig}", a.url)
}

#[tokio::main]
async fn main() {
    let a = Arc::new(parse_args());
    let ws_base = a.url.replacen("http", "ws", 1);
    let run_id = now_micros() % 1_000_000;
    let channel = |i: usize| format!("bench-{run_id}-{}", i % a.channels);

    println!(
        "pusher-server bench: {} subs over {} channels, {} msg/s for {}s, {} B payload",
        a.subs, a.channels, a.rate, a.duration, a.payload
    );

    // ── Connect + subscribe ──────────────────────────────────────────────────
    let started = Instant::now();
    let gate = Arc::new(Semaphore::new(a.connect_concurrency));
    let stop = Arc::new(AtomicBool::new(false));
    let received = Arc::new(AtomicU64::new(0));
    // Ok(()) when a subscriber is ready, Err(reason) when it failed.
    let (ready_tx, mut ready_rx) = tokio::sync::mpsc::unbounded_channel::<Result<(), String>>();
    let mut readers = Vec::with_capacity(a.subs);

    for i in 0..a.subs {
        let (gate, stop, received, ready_tx) = (
            gate.clone(),
            stop.clone(),
            received.clone(),
            ready_tx.clone(),
        );
        let url = format!("{ws_base}/app/{}?protocol=7", a.key);
        let ch = channel(i);
        readers.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            let permit = gate.acquire_owned().await.unwrap();
            let ws = match tokio_tungstenite::connect_async(&url).await {
                Ok((ws, _)) => ws,
                Err(e) => {
                    let _ = ready_tx.send(Err(format!("connect: {e}")));
                    return lat;
                }
            };
            let (mut tx, mut rx) = ws.split();
            let sub = json!({ "event": "pusher:subscribe", "data": { "channel": ch } });
            let _ = tx.send(Message::Text(sub.to_string())).await;
            // Wait for subscription_succeeded before counting as ready.
            loop {
                match tokio::time::timeout(Duration::from_secs(10), rx.next()).await {
                    Ok(Some(Ok(Message::Text(t)))) if t.contains("subscription_succeeded") => break,
                    Ok(Some(Ok(_))) => continue,
                    _ => {
                        let _ = ready_tx.send(Err("no subscription_succeeded within 10s".into()));
                        return lat;
                    }
                }
            }
            drop(permit);
            let _ = ready_tx.send(Ok(()));

            while !stop.load(Ordering::Relaxed) {
                let frame = match tokio::time::timeout(Duration::from_millis(500), rx.next()).await
                {
                    Ok(Some(Ok(f))) => f,
                    Ok(_) => break,
                    Err(_) => continue,
                };
                let Message::Text(t) = frame else { continue };
                if !t.contains("\"bench\"") {
                    if t.contains("pusher:ping") {
                        let pong = r#"{"event":"pusher:pong","data":{}}"#;
                        let _ = tx.send(Message::Text(pong.into())).await;
                    }
                    continue;
                }
                let recv = now_micros();
                // The timestamp sits inside the JSON-encoded `data` string as
                // \"t\":<micros>; scan for it instead of parsing JSON twice so
                // the client stays cheap at high delivery rates.
                const MARK: &str = r#"\"t\":"#;
                if let Some(i) = t.find(MARK) {
                    let digits: String = t[i + MARK.len()..]
                        .chars()
                        .take_while(|c| c.is_ascii_digit())
                        .collect();
                    if let Ok(sent) = digits.parse::<u64>() {
                        lat.push((sent, recv.saturating_sub(sent)));
                        received.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            lat
        }));
    }
    drop(ready_tx);

    let mut ok = 0usize;
    let mut failed = 0usize;
    let mut first_error: Option<String> = None;
    while ok + failed < a.subs {
        match ready_rx.recv().await {
            Some(Ok(())) => ok += 1,
            Some(Err(e)) => {
                failed += 1;
                first_error.get_or_insert(e);
            }
            None => break,
        }
    }
    let connect_secs = started.elapsed().as_secs_f64();
    println!(
        "connected {ok}/{} in {connect_secs:.2}s ({:.0} conn/s), {failed} failed",
        a.subs,
        ok as f64 / connect_secs
    );
    if let Some(e) = &first_error {
        println!("first failure: {e}");
    }
    if ok == 0 {
        std::process::exit(1);
    }

    // Subscribers per channel, to compute expected deliveries.
    let per_channel: Vec<u64> = (0..a.channels)
        .map(|c| (0..a.subs).filter(|i| i % a.channels == c).count() as u64)
        .collect();

    // ── Publish ──────────────────────────────────────────────────────────────
    let client = reqwest::Client::builder()
        .danger_accept_invalid_certs(true)
        .pool_max_idle_per_host(64)
        .build()
        .unwrap();
    let path = format!("/apps/{}/events", a.app_id);
    let pad = "x".repeat(a.payload.saturating_sub(30));
    let pub_gate = Arc::new(Semaphore::new(64));
    // (start, latency) of each REST publish, in µs.
    let rest_lat = Arc::new(tokio::sync::Mutex::new(Vec::<(u64, u64)>::new()));
    let rest_errors = Arc::new(AtomicU64::new(0));
    let mut expected = 0u64;
    let mut sent = 0u64;

    let mut tick = tokio::time::interval(Duration::from_secs_f64(1.0 / a.rate as f64));
    let pub_start = Instant::now();
    let pub_start_micros = now_micros();
    let deadline = pub_start + Duration::from_secs(a.duration);
    let mut pubs = Vec::new();
    while Instant::now() < deadline {
        tick.tick().await;
        let c = (sent as usize) % a.channels;
        expected += per_channel[c];
        sent += 1;
        let data = json!({ "t": now_micros(), "pad": pad }).to_string();
        let body = json!({ "name": "bench", "channel": channel(c), "data": data }).to_string();
        let url = signed_url(&a, &path, &body);
        let (client, gate, rest_lat, rest_errors) = (
            client.clone(),
            pub_gate.clone(),
            rest_lat.clone(),
            rest_errors.clone(),
        );
        pubs.push(tokio::spawn(async move {
            let _p = gate.acquire_owned().await.unwrap();
            let started_at = now_micros();
            let t0 = Instant::now();
            let r = client
                .post(url)
                .header("content-type", "application/json")
                .body(body)
                .send()
                .await;
            match r {
                Ok(r) if r.status().is_success() => {
                    let took = t0.elapsed().as_micros() as u64;
                    rest_lat.lock().await.push((started_at, took));
                }
                _ => {
                    rest_errors.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    for p in pubs {
        let _ = p.await;
    }
    let pub_secs = pub_start.elapsed().as_secs_f64();

    // Let in-flight deliveries land, then stop readers.
    tokio::time::sleep(Duration::from_secs(2)).await;
    stop.store(true, Ordering::Relaxed);
    let mut timed: Vec<(u64, u64)> = Vec::new();
    for r in readers {
        timed.extend(r.await.unwrap_or_default());
    }
    let mut lat: Vec<u64> = timed.iter().map(|&(_, l)| l).collect();
    lat.sort_unstable();
    let rest_timed = rest_lat.lock().await.clone();
    let mut rest: Vec<u64> = rest_timed.iter().map(|&(_, l)| l).collect();
    rest.sort_unstable();

    let delivered = lat.len() as u64;
    let lost = expected.saturating_sub(delivered);
    println!(
        "published {sent} events in {pub_secs:.1}s ({:.0}/s), {} REST errors",
        sent as f64 / pub_secs,
        rest_errors.load(Ordering::Relaxed)
    );
    println!(
        "delivered {delivered}/{expected} ({:.3}% lost), {:.0} msg/s to sockets",
        lost as f64 * 100.0 / expected.max(1) as f64,
        delivered as f64 / pub_secs
    );
    println!(
        "end-to-end latency ms: p50 {:.2}  p90 {:.2}  p99 {:.2}  max {:.2}",
        pct(&lat, 0.50),
        pct(&lat, 0.90),
        pct(&lat, 0.99),
        pct(&lat, 1.0)
    );
    println!(
        "REST publish latency ms: p50 {:.2}  p99 {:.2}",
        pct(&rest, 0.50),
        pct(&rest, 0.99)
    );

    if a.timeline {
        print_timeline(pub_start_micros, a.duration, &timed, &rest_timed);
    }

    if let Some(key) = &a.admin_key {
        if let Ok(r) = client
            .get(format!("{}/dashboard/api/process", a.url))
            .header("x-admin-key", key)
            .send()
            .await
        {
            if let Ok(p) = r.json::<Value>().await {
                println!(
                    "server: rss {} MB, cpu {}%, fds {}",
                    p["rss_mb"], p["cpu_percent"], p["fd_count"]
                );
            }
        }
    }
}

/// Latency by the second each event was published in: deliveries, their
/// p50 / p99 / max, and the slowest REST publish started that second.
fn print_timeline(start: u64, duration: u64, deliveries: &[(u64, u64)], rest: &[(u64, u64)]) {
    let seconds = duration as usize + 1;
    let second = |t: u64| ((t.saturating_sub(start) / 1_000_000) as usize).min(seconds - 1);
    let mut lat = vec![Vec::new(); seconds];
    for &(sent, l) in deliveries {
        lat[second(sent)].push(l);
    }
    let mut rest_max = vec![0u64; seconds];
    for &(started, l) in rest {
        let m = &mut rest_max[second(started)];
        *m = (*m).max(l);
    }
    println!("second  deliveries  p50 ms  p99 ms  max ms  REST max ms");
    for (i, l) in lat.iter_mut().enumerate() {
        l.sort_unstable();
        println!(
            "{i:>6}  {:>10}  {:>6.1}  {:>6.1}  {:>6.1}  {:>11.1}",
            l.len(),
            pct(l, 0.50),
            pct(l, 0.99),
            pct(l, 1.0),
            rest_max[i] as f64 / 1000.0
        );
    }
}

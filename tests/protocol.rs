//! End-to-end Pusher protocol test.
//!
//! Boots the full router in-process on an ephemeral port, opens a real
//! WebSocket as a client, walks the protocol (`pusher:connection_established`
//! → `pusher:subscribe` → `pusher_internal:subscription_succeeded`), then hits
//! the REST `/apps/{id}/events` endpoint with an HMAC-signed request and
//! confirms the broadcast frame arrives on the WebSocket.
//!
//! This is a **smoke test** for protocol compatibility — it doesn't try to
//! cover every edge case (presence, private auth, etc.). The point is: if a
//! protocol regression slips in, this fails on every PR.

use futures_util::{SinkExt, StreamExt};
use pusher_server::{
    app::AppRegistry,
    config::{AppConfig, Config, LogFormat},
    crypto::hmac_sha256,
    server,
};
use serde_json::Value;
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::watch, time::timeout};
use tokio_tungstenite::tungstenite::Message;

/// Small helper: read frames until we get one matching `wanted_event`, with
/// a 3-second cap. Lets us skip incidental frames like `pusher:ping` if the
/// test is slow enough that a heartbeat lands in between.
async fn read_until<S>(ws: &mut S, wanted_event: &str) -> Value
where
    S: futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    loop {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            panic!("timeout waiting for event '{wanted_event}'");
        }
        let frame = timeout(remaining, ws.next())
            .await
            .expect("read timeout")
            .expect("stream closed")
            .expect("ws error");
        let text = match frame {
            Message::Text(t) => t,
            Message::Ping(_) | Message::Pong(_) => continue,
            other => panic!("unexpected frame: {other:?}"),
        };
        let v: Value = serde_json::from_str(&text).expect("non-json frame");
        if v["event"] == wanted_event {
            return v;
        }
    }
}

#[tokio::test]
async fn pusher_protocol_round_trip() {
    // ── Build a config with one app, admin disabled ────────────────
    let app = AppConfig {
        id: "test-app".to_string(),
        key: "test-key".to_string(),
        secret: "test-secret".to_string(),
        name: "Test".to_string(),
        max_connections: 100,
        enable_client_messages: true,
        enabled: true,
        viewer_key: None,
        rate_limit: None,
        max_client_events_per_second: None,
        subscription_count: false,
        max_channels: 0,
        max_presence_members: None,
        channel_allow: vec![],
        webhooks: vec![],
    };

    let json = format!(
        r#"{{ "apps": [{}] }}"#,
        serde_json::to_string(&app).unwrap()
    );
    let mut config: Config = serde_json::from_str(&json)
        .unwrap_or_else(|e| panic!("config parse failed: {e} for: {json}"));
    config.log_format = LogFormat::Pretty;
    assert_eq!(config.apps.len(), 1, "config did not retain the app");
    assert_eq!(config.apps[0].key, "test-key");
    let config = Arc::new(config);

    // ── Start the server on an ephemeral port ────────────────────────────────
    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let registry = Arc::new(AppRegistry::new(config.apps.clone()));
    let router = server::build(config.clone(), registry, shutdown_rx)
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();

    let make_service = router.into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move {
        axum::serve(listener, make_service).await.unwrap();
    });

    // Give the server a tick to start accepting.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // ── Client: open WebSocket ───────────────────────────────────────────────
    let ws_url = format!("ws://{addr}/app/{}", app.key);
    let (ws_stream, _) = tokio_tungstenite::connect_async(&ws_url)
        .await
        .expect("ws connect");
    let (mut tx, mut rx) = ws_stream.split();

    // Expect connection_established with a socket_id. Internal Pusher events
    // carry `data` as an object; broadcast events carry it as a string. Handle
    // both by trying string-decode first and falling back to the object form.
    let est = read_until(&mut rx, "pusher:connection_established").await;
    let est_data: Value = match est["data"].as_str() {
        Some(s) => serde_json::from_str(s).unwrap_or_else(|_| est["data"].clone()),
        None => est["data"].clone(),
    };
    let socket_id = est_data["socket_id"]
        .as_str()
        .expect("socket_id missing")
        .to_string();
    assert!(!socket_id.is_empty(), "socket_id should be non-empty");

    // ── Subscribe to a public channel ────────────────────────────────────────
    let channel_name = "test-channel";
    let subscribe = serde_json::json!({
        "event": "pusher:subscribe",
        "data":  { "channel": channel_name },
    });
    tx.send(Message::Text(subscribe.to_string())).await.unwrap();

    let succ = read_until(&mut rx, "pusher_internal:subscription_succeeded").await;
    assert_eq!(succ["channel"], channel_name);

    // ── REST broadcast with a real Pusher HMAC signature ─────────────────────
    let body = serde_json::json!({
        "name":     "test-event",
        "data":     "{\"hello\":\"world\"}",
        "channels": [channel_name],
    })
    .to_string();
    let body_md5 = format!("{:x}", md5::compute(&body));

    let auth_timestamp = chrono::Utc::now().timestamp().to_string();
    let auth_version = "1.0";
    let auth_key = &app.key;
    let path = format!("/apps/{}/events", app.id);

    // Pusher signs over a sorted query string; build it the same way the server does.
    let mut params: Vec<(&str, &str)> = vec![
        ("auth_key", auth_key),
        ("auth_timestamp", auth_timestamp.as_str()),
        ("auth_version", auth_version),
        ("body_md5", body_md5.as_str()),
    ];
    params.sort_by_key(|(k, _)| *k);
    let qs = params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let to_sign = format!("POST\n{path}\n{qs}");
    let sig = hmac_sha256(&app.secret, &to_sign);

    let url = format!("http://{addr}{path}?{qs}&auth_signature={sig}");
    let resp = reqwest::Client::new()
        .post(&url)
        .header("Content-Type", "application/json")
        .body(body)
        .send()
        .await
        .expect("rest call");
    assert!(
        resp.status().is_success(),
        "broadcast failed: {} {}",
        resp.status(),
        resp.text().await.unwrap_or_default()
    );

    // ── Confirm the broadcast hit the WebSocket subscriber ───────────────────
    let evt = read_until(&mut rx, "test-event").await;
    assert_eq!(evt["channel"], channel_name);
    let inner: Value =
        serde_json::from_str(evt["data"].as_str().unwrap_or("{}")).unwrap_or(evt["data"].clone());
    assert_eq!(inner["hello"], "world");
}

/// Per-app drain test: remove an app from the registry via `replace_apps`
/// (the same path SIGHUP uses) and assert that the open WebSocket for that
/// app receives a Pusher 4200 reconnect frame and closes — *without* the
/// global shutdown channel being touched.
#[tokio::test]
async fn per_app_drain_on_removal_closes_with_4001() {
    let app = AppConfig {
        id: "drain-app".to_string(),
        key: "drain-key".to_string(),
        secret: "drain-secret".to_string(),
        name: "Drain".to_string(),
        max_connections: 100,
        enable_client_messages: true,
        enabled: true,
        viewer_key: None,
        rate_limit: None,
        max_client_events_per_second: None,
        subscription_count: false,
        max_channels: 0,
        max_presence_members: None,
        channel_allow: vec![],
        webhooks: vec![],
    };

    let json = format!(
        r#"{{ "apps": [{}] }}"#,
        serde_json::to_string(&app).unwrap()
    );
    let mut config: Config = serde_json::from_str(&json).unwrap();
    config.log_format = LogFormat::Pretty;
    let config = Arc::new(config);

    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let registry = Arc::new(AppRegistry::new(config.apps.clone()));
    let router = server::build(config.clone(), registry.clone(), shutdown_rx)
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let make_service = router.into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move {
        axum::serve(listener, make_service).await.unwrap();
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    let (ws_stream, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/app/{}", app.key))
        .await
        .expect("ws connect");
    let (_tx, mut rx) = ws_stream.split();

    // Drain the connection_established frame before triggering removal.
    let est = read_until(&mut rx, "pusher:connection_established").await;
    assert_eq!(est["event"], "pusher:connection_established");

    // Tiny gap so the actor's reader loop is parked on its select! when we
    // fire the per-app watch. Without this the watch can race the actor's
    // initial setup and the test becomes order-sensitive.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Remove the only app from the registry. This is the exact path SIGHUP
    // takes after `Config::load()` returns a config with the app missing.
    let diff = registry.replace_apps(vec![]);
    assert_eq!(diff.removed, vec!["drain-app"]);
    assert!(diff.added.is_empty() && diff.updated.is_empty());

    // The actor should now send 4001 ("Application does not exist") and
    // close with that code, so SDKs stop instead of reconnecting only to be
    // refused. Pusher's `pusher:error.data` arrives either as a JSON string
    // (older SDK contract) or a JSON object, so we handle both.
    let err = read_until(&mut rx, "pusher:error").await;
    let data: Value = match err["data"].as_str() {
        Some(s) => serde_json::from_str(s).unwrap_or_else(|_| err["data"].clone()),
        None => err["data"].clone(),
    };
    assert_eq!(data["code"], 4001, "expected Pusher 4001, got: {data}");
    let close = timeout(Duration::from_secs(3), async {
        while let Some(Ok(frame)) = rx.next().await {
            if let Message::Close(f) = frame {
                return f.map(|f| u16::from(f.code));
            }
        }
        None
    })
    .await
    .expect("socket was not closed");
    assert_eq!(close, Some(4001));
}

/// Per-IP connection cap: hold N concurrent sockets from 127.0.0.1, the
/// `N+1`th must be rejected with Pusher error 4004 and a "source IP" hint.
#[tokio::test]
async fn per_ip_connection_cap_rejects_overflow() {
    let app = AppConfig {
        id: "ip-app".to_string(),
        key: "ip-key".to_string(),
        secret: "ip-secret".to_string(),
        name: "PerIP".to_string(),
        max_connections: 100,
        enable_client_messages: true,
        enabled: true,
        viewer_key: None,
        rate_limit: None,
        max_client_events_per_second: None,
        subscription_count: false,
        max_channels: 0,
        max_presence_members: None,
        channel_allow: vec![],
        webhooks: vec![],
    };

    let json = format!(
        r#"{{ "apps": [{}], "max_connections_per_ip": 2 }}"#,
        serde_json::to_string(&app).unwrap()
    );
    let mut config: Config = serde_json::from_str(&json).unwrap();
    config.log_format = LogFormat::Pretty;
    assert_eq!(
        config.max_connections_per_ip, 2,
        "config did not retain the per-ip cap"
    );
    let config = Arc::new(config);

    let (_shutdown_tx, shutdown_rx) = watch::channel(false);
    let registry = Arc::new(AppRegistry::new(config.apps.clone()));
    let router = server::build(config.clone(), registry, shutdown_rx)
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    let make_service = router.into_make_service_with_connect_info::<SocketAddr>();
    tokio::spawn(async move {
        axum::serve(listener, make_service).await.unwrap();
    });
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Open and HOLD two connections so the per-IP counter stays at 2.
    let url = format!("ws://{addr}/app/{}", app.key);
    let (s1, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (s2, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    // Tiny gap so the tracker increments are visible before the 3rd attempt.
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Third attempt should connect at the TCP/HTTP layer but immediately
    // receive a Pusher 4100 error frame, then a close with code 4100 so
    // SDKs back off instead of reconnecting straight away.
    let (s3, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    let (_t3, mut r3) = s3.split();
    let err = read_until(&mut r3, "pusher:error").await;
    let data: Value = match err["data"].as_str() {
        Some(s) => serde_json::from_str(s).unwrap_or_else(|_| err["data"].clone()),
        None => err["data"].clone(),
    };
    assert_eq!(
        data["code"], 4100,
        "expected Pusher 4100 for per-IP cap, got: {data}"
    );
    let msg = data["message"].as_str().unwrap_or_default().to_lowercase();
    assert!(msg.contains("ip"), "expected IP wording in {data}");
    let close = timeout(Duration::from_secs(3), async {
        loop {
            match r3.next().await {
                Some(Ok(Message::Close(f))) => return f.map(|f| u16::from(f.code)),
                Some(Ok(_)) => continue,
                _ => return None,
            }
        }
    })
    .await
    .expect("no close frame");
    assert_eq!(close, Some(4100));

    drop(s1);
    drop(s2);
}

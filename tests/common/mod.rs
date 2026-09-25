//! Shared helpers for integration tests: boot the router in-process and sign
//! REST requests the way the official Pusher libraries do.

#![allow(dead_code)]

use axum::{routing::post, Router};
use futures_util::{SinkExt, StreamExt};
use pusher_server::{
    app::AppRegistry,
    config::{AppConfig, Config},
    crypto::hmac_sha256,
    serve, server,
};
use serde_json::{json, Value};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};

pub const APP_ID: &str = "sec-app";
pub const APP_KEY: &str = "sec-key";
pub const SECRET: &str = "sec-secret";

pub fn test_app() -> AppConfig {
    AppConfig {
        id: APP_ID.into(),
        key: APP_KEY.into(),
        secret: SECRET.into(),
        name: "Sec".into(),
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
    }
}

/// Start a server for `app`. `extra` is spliced into the root config JSON
/// (e.g. `r#""max_connections_per_ip": 1"#`).
pub async fn start_with(app: AppConfig, extra: &str) -> SocketAddr {
    start_with_registry(app, extra).await.0
}

/// Like `start_with`, also returning the app registry so a test can reload
/// apps (`replace_apps`) while connections are open.
pub async fn start_with_registry(app: AppConfig, extra: &str) -> (SocketAddr, Arc<AppRegistry>) {
    let (addr, registry, shutdown) = start_with_shutdown(app, extra).await;
    // Keep the sender alive for the whole test process.
    std::mem::forget(shutdown);
    (addr, registry)
}

/// Like `start_with_registry`, also returning the shutdown switch: sending
/// `true` starts a graceful shutdown, as SIGTERM does.
pub async fn start_with_shutdown(
    app: AppConfig,
    extra: &str,
) -> (SocketAddr, Arc<AppRegistry>, watch::Sender<bool>) {
    start_server(app, extra, serve::HEADER_READ_TIMEOUT).await
}

/// Start a server through the production accept loop (`serve::serve`), with
/// the given deadline for reading request headers.
pub async fn start_server(
    app: AppConfig,
    extra: &str,
    header_read_timeout: Duration,
) -> (SocketAddr, Arc<AppRegistry>, watch::Sender<bool>) {
    // Dashboard off unless the caller configures `admin` itself.
    let admin = if extra.contains("\"admin\"") {
        ""
    } else {
        r#", "admin": { "enabled": false }"#
    };
    let extra = if extra.is_empty() {
        String::new()
    } else {
        format!(", {extra}")
    };
    let json = format!(
        r#"{{ "apps": [{}]{admin}{extra} }}"#,
        serde_json::to_string(&app).unwrap()
    );
    let config: Arc<Config> = Arc::new(serde_json::from_str(&json).unwrap());
    let (tx, rx) = watch::channel(false);
    let registry = Arc::new(AppRegistry::new(config.apps.clone()));
    let router = server::build(config, registry.clone(), rx).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(serve::serve(
        listener,
        router,
        std::future::pending(),
        header_read_timeout,
        Duration::from_secs(5),
    ));
    (addr, registry, tx)
}

pub async fn start() -> SocketAddr {
    start_with(test_app(), "").await
}

/// Build a signed URL the way the official Pusher libraries do.
pub fn signed_url(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
    extra: &[(&str, &str)],
    timestamp: Option<i64>,
) -> String {
    let ts = timestamp
        .unwrap_or_else(|| chrono::Utc::now().timestamp())
        .to_string();
    let md5 = format!("{:x}", md5::compute(body));
    let mut params: Vec<(String, String)> = vec![
        ("auth_key".into(), APP_KEY.into()),
        ("auth_timestamp".into(), ts),
        ("auth_version".into(), "1.0".into()),
    ];
    if !body.is_empty() {
        params.push(("body_md5".into(), md5));
    }
    for (k, v) in extra {
        params.push((k.to_string(), v.to_string()));
    }
    params.sort();
    let qs = params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let sig = hmac_sha256(SECRET, &format!("{method}\n{path}\n{qs}"));
    format!("http://{addr}{path}?{qs}&auth_signature={sig}")
}

/// POST a signed JSON body; returns the status code.
pub async fn post_signed(addr: SocketAddr, path: &str, body: &str) -> u16 {
    reqwest::Client::new()
        .post(signed_url(addr, "POST", path, body, &[], None))
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

// ── WebSocket + webhook helpers ──────────────────────────────────────────────

pub type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Connect and return the socket plus its `socket_id`.
pub async fn connect(addr: SocketAddr) -> (Ws, String) {
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/app/{APP_KEY}"))
        .await
        .unwrap();
    let est = next_event(&mut ws, "pusher:connection_established").await;
    // `data` may be an object or a JSON-encoded string; pusher-js accepts both.
    let data = match &est["data"] {
        Value::String(raw) => serde_json::from_str(raw).unwrap(),
        other => other.clone(),
    };
    (ws, data["socket_id"].as_str().unwrap().to_string())
}

/// Next frame whose `event` is `wanted`, skipping others (3 s cap).
pub async fn next_event(ws: &mut Ws, wanted: &str) -> Value {
    timeout(Duration::from_secs(3), async {
        loop {
            if let Message::Text(t) = ws.next().await.unwrap().unwrap() {
                let mut v: Value = serde_json::from_str(&t).unwrap();
                if v["event"] == wanted {
                    // Decode JSON-string `data` like an SDK does.
                    if let Some(inner) = v["data"]
                        .as_str()
                        .and_then(|s| serde_json::from_str(s).ok())
                    {
                        v["data"] = inner;
                    }
                    return v;
                }
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timeout waiting for {wanted}"))
}

/// Assert no frame with `event == unwanted` arrives within 300 ms.
pub async fn assert_no_event(ws: &mut Ws, unwanted: &str) {
    let got = timeout(Duration::from_millis(300), async {
        loop {
            if let Message::Text(t) = ws.next().await.unwrap().unwrap() {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["event"] == unwanted {
                    return v;
                }
            }
        }
    })
    .await;
    assert!(got.is_err(), "unexpected {unwanted}: {:?}", got.unwrap());
}

pub async fn send(ws: &mut Ws, v: Value) {
    ws.send(Message::Text(v.to_string())).await.unwrap();
}

/// Subscribe, signing private/presence channels like an app backend would.
pub async fn subscribe(
    ws: &mut Ws,
    socket_id: &str,
    channel: &str,
    channel_data: Option<Value>,
) -> Value {
    let channel_data = channel_data.map(|d| d.to_string());
    let mut data = json!({ "channel": channel });
    if channel.starts_with("private-") || channel.starts_with("presence-") {
        let to_sign = match &channel_data {
            Some(cd) => format!("{socket_id}:{channel}:{cd}"),
            None => format!("{socket_id}:{channel}"),
        };
        data["auth"] = json!(format!("{APP_KEY}:{}", hmac_sha256(SECRET, &to_sign)));
    }
    if let Some(cd) = channel_data {
        data["channel_data"] = json!(cd);
    }
    send(ws, json!({ "event": "pusher:subscribe", "data": data })).await;
    next_event(ws, "pusher_internal:subscription_succeeded").await
}

/// Start a webhook receiver; every delivered event arrives on the channel.
pub async fn webhook_sink() -> (String, mpsc::UnboundedReceiver<Value>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let app = Router::new().route(
        "/hook",
        post(move |body: String| {
            let tx = tx.clone();
            async move {
                let v: Value = serde_json::from_str(&body).unwrap();
                for e in v["events"].as_array().unwrap() {
                    let _ = tx.send(e.clone());
                }
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/hook"), rx)
}

pub async fn next_hook(rx: &mut mpsc::UnboundedReceiver<Value>, name: &str) -> Value {
    timeout(Duration::from_secs(3), async {
        loop {
            let e = rx.recv().await.unwrap();
            if e["name"] == name {
                return e;
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timeout waiting for webhook {name}"))
}

/// Like `webhook_sink`, but yields whole request bodies (with `time_ms`).
pub async fn webhook_sink_raw() -> (String, mpsc::UnboundedReceiver<Value>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let app = Router::new().route(
        "/hook",
        post(move |body: String| {
            let tx = tx.clone();
            async move {
                let _ = tx.send(serde_json::from_str::<Value>(&body).unwrap());
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{addr}/hook"), rx)
}

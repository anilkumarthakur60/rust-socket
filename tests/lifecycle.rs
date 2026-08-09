//! App lifecycle and shutdown: unknown and disabled app keys, disabling an
//! app by reload, and long-lived HTTP streams (SSE, the dashboard's metrics
//! stream) ending so a graceful shutdown can finish.

mod common;

use common::{
    connect, post_signed, start_with, start_with_shutdown, test_app, Ws, APP_ID, APP_KEY,
};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::{net::SocketAddr, time::Duration};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

/// Read until the server closes the socket. Returns the code of the last
/// `pusher:error` it sent and the close code.
async fn closing(mut ws: Ws) -> (Option<u64>, Option<u16>) {
    timeout(Duration::from_secs(3), async {
        let mut error = None;
        while let Some(Ok(frame)) = ws.next().await {
            match frame {
                Message::Text(t) => {
                    let v: Value = serde_json::from_str(&t).unwrap();
                    if v["event"] == "pusher:error" {
                        error = v["data"]["code"].as_u64();
                    }
                }
                Message::Close(f) => return (error, f.map(|f| u16::from(f.code))),
                _ => {}
            }
        }
        (error, None)
    })
    .await
    .expect("socket was not closed")
}

/// Open a socket with `key`, expecting the server to refuse it.
async fn refused(addr: SocketAddr, key: &str) -> (Option<u64>, Option<u16>) {
    let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/app/{key}"))
        .await
        .unwrap();
    closing(ws).await
}

/// Read a streaming response until it ends; panics if it's still open after
/// 3 s. Returns the body.
async fn ends(mut resp: reqwest::Response) -> String {
    let mut body = String::new();
    timeout(Duration::from_secs(3), async {
        while let Ok(Some(chunk)) = resp.chunk().await {
            body.push_str(&String::from_utf8_lossy(&chunk));
        }
    })
    .await
    .expect("stream still open");
    body
}

#[tokio::test]
async fn unknown_app_key_is_refused_with_4001() {
    let addr = start_with(test_app(), "").await;
    // 4001 tells Pusher SDKs to stop; an HTTP 404 made them retry forever.
    assert_eq!(refused(addr, "no-such-key").await, (Some(4001), Some(4001)));
}

#[tokio::test]
async fn disabled_app_is_refused_with_4003() {
    let mut app = test_app();
    app.enabled = false;
    let addr = start_with(app, "").await;
    assert_eq!(refused(addr, APP_KEY).await, (Some(4003), Some(4003)));
    let sse = reqwest::get(format!("http://{addr}/sse/{APP_KEY}/news"))
        .await
        .unwrap();
    assert_eq!(sse.status(), 403);
}

#[tokio::test]
async fn disabling_an_app_closes_its_sockets() {
    let (addr, registry, _shutdown) = start_with_shutdown(test_app(), "").await;
    let (ws, _) = connect(addr).await;

    let mut disabled = test_app();
    disabled.enabled = false;
    registry.replace_apps(vec![disabled]);

    // Open sockets are closed with 4003 right away (SDKs stop), and a new
    // connection is refused the same way.
    assert_eq!(closing(ws).await, (Some(4003), Some(4003)));
    assert_eq!(refused(addr, APP_KEY).await, (Some(4003), Some(4003)));
    let body = json!({ "name": "e", "channel": "news", "data": "{}" }).to_string();
    let publish = post_signed(addr, &format!("/apps/{APP_ID}/events"), &body).await;
    assert_eq!(publish, 403);

    // Enabled again, it works as before.
    registry.replace_apps(vec![test_app()]);
    connect(addr).await;
    let publish = post_signed(addr, &format!("/apps/{APP_ID}/events"), &body).await;
    assert_eq!(publish, 200);
}

#[tokio::test]
async fn sse_stream_ends_on_shutdown() {
    let (addr, _, shutdown) = start_with_shutdown(test_app(), "").await;
    let resp = reqwest::get(format!("http://{addr}/sse/{APP_KEY}/news"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    shutdown.send(true).unwrap();
    ends(resp).await;
}

#[tokio::test]
async fn dashboard_stream_ends_on_shutdown() {
    let admin = r#""admin": { "enabled": true, "key": "admin-key" }"#;
    let (addr, _, shutdown) = start_with_shutdown(test_app(), admin).await;
    let resp = reqwest::Client::new()
        .get(format!("http://{addr}/dashboard/api/stream"))
        .header("x-admin-key", "admin-key")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    shutdown.send(true).unwrap();
    ends(resp).await;
}

#[tokio::test]
async fn sse_stream_ends_when_app_is_removed() {
    let (addr, registry, _shutdown) = start_with_shutdown(test_app(), "").await;
    let resp = reqwest::get(format!("http://{addr}/sse/{APP_KEY}/news"))
        .await
        .unwrap();
    registry.replace_apps(vec![]);
    ends(resp).await;
}

#[tokio::test]
async fn slow_sse_client_is_disconnected() {
    let mut app = test_app();
    app.id = "slow-sse".into();
    let (addr, _, _shutdown) = start_with_shutdown(app, r#""channel_capacity": 4"#).await;
    let resp = reqwest::get(format!("http://{addr}/sse/{APP_KEY}/feed"))
        .await
        .unwrap();

    // Publish ~12 MB without reading: socket buffers fill up and the stream
    // falls far more than `channel_capacity` messages behind.
    let body = json!({ "name": "e", "channel": "feed", "data": "x".repeat(40_000) }).to_string();
    for _ in 0..300 {
        assert_eq!(post_signed(addr, "/apps/slow-sse/events", &body).await, 200);
    }

    // The stream ends (EventSource reconnects) instead of skipping messages.
    let received = ends(resp).await.matches("data:").count();
    assert!(received < 300, "received all {received} events");
    let metrics = reqwest::get(format!("http://{addr}/metrics"))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        metrics
            .lines()
            .any(|l| l == r#"pusher_slow_client_disconnects_total{app_id="slow-sse"} 1"#),
        "no slow-client disconnect recorded"
    );
}

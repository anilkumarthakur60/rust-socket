//! A client that falls a full channel buffer behind is disconnected with
//! close code 4100 ("reconnect with backoff") instead of silently missing
//! messages.

mod common;

use common::{post_signed, start_with, test_app, APP_ID, APP_KEY};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use std::time::Duration;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{protocol::frame::coding::CloseCode, Message};

#[tokio::test]
async fn slow_client_is_closed_with_4100() {
    let addr = start_with(
        test_app(),
        r#""channel_capacity": 4, "admin": { "enabled": true, "key": "k" }"#,
    )
    .await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/app/{APP_KEY}"))
        .await
        .unwrap();
    ws.send(Message::Text(
        json!({ "event": "pusher:subscribe", "data": { "channel": "firehose" } }).to_string(),
    ))
    .await
    .unwrap();
    // Wait until subscribed.
    loop {
        if let Message::Text(t) = ws.next().await.unwrap().unwrap() {
            if t.contains("subscription_succeeded") {
                break;
            }
        }
    }

    // Publish ~5 MB while the client isn't reading: socket buffers fill,
    // the writer stalls, and the 4-slot channel buffer overflows.
    let path = format!("/apps/{APP_ID}/events");
    let body =
        json!({ "name": "big", "channel": "firehose", "data": "x".repeat(50 * 1024) }).to_string();
    for _ in 0..100 {
        assert_eq!(post_signed(addr, &path, &body).await, 200);
    }

    // Now read: we must reach a 4100 close frame.
    let code = timeout(Duration::from_secs(20), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Close(Some(frame)))) => return Some(frame.code),
                Some(Ok(_)) => continue,
                _ => return None,
            }
        }
    })
    .await
    .expect("no close frame within 20s");
    assert_eq!(code, Some(CloseCode::from(4100)));

    // The disconnect is logged as `message_dropped` (Errors tab, app health).
    let errors: serde_json::Value = reqwest::Client::new()
        .get(format!(
            "http://{addr}/dashboard/api/recent-errors?kind=message_dropped"
        ))
        .header("x-admin-key", "k")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let entry = &errors["errors"][0];
    assert_eq!(entry["channel"], "firehose", "{errors}");
    assert!(
        entry["detail"].as_str().unwrap().contains("4100"),
        "{errors}"
    );
}

#[tokio::test]
async fn keeping_up_client_gets_everything() {
    let addr = start_with(test_app(), r#""channel_capacity": 4"#).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/app/{APP_KEY}"))
        .await
        .unwrap();
    ws.send(Message::Text(
        json!({ "event": "pusher:subscribe", "data": { "channel": "steady" } }).to_string(),
    ))
    .await
    .unwrap();
    loop {
        if let Message::Text(t) = ws.next().await.unwrap().unwrap() {
            if t.contains("subscription_succeeded") {
                break;
            }
        }
    }

    let path = format!("/apps/{APP_ID}/events");
    let reader = tokio::spawn(async move {
        let mut got = 0;
        while got < 50 {
            match timeout(Duration::from_secs(5), ws.next()).await {
                Ok(Some(Ok(Message::Text(t)))) if t.contains("\"tick\"") => got += 1,
                Ok(Some(Ok(Message::Close(f)))) => panic!("closed: {f:?}"),
                Ok(Some(Ok(_))) => {}
                other => panic!("stream ended after {got}: {other:?}"),
            }
        }
        got
    });
    for i in 0..50 {
        let body =
            json!({ "name": "tick", "channel": "steady", "data": i.to_string() }).to_string();
        assert_eq!(post_signed(addr, &path, &body).await, 200);
    }
    assert_eq!(reader.await.unwrap(), 50);
}

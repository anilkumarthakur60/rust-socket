//! Limits that protect the server and other clients from one misbehaving
//! client: client-event rate, throttled rate-limit notices, presence
//! subscriptions without a member, and close codes for over-quota sockets.

mod common;

use common::{connect, next_event, send, start_with, subscribe, test_app, Ws, APP_KEY, SECRET};
use futures_util::StreamExt;
use pusher_server::crypto::hmac_sha256;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

/// Count frames named `event` arriving within `window`.
async fn count_events(ws: &mut Ws, event: &str, window: Duration) -> usize {
    let mut n = 0;
    let _ = timeout(window, async {
        while let Some(Ok(frame)) = ws.next().await {
            if let Message::Text(t) = frame {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["event"] == event {
                    n += 1;
                }
            }
        }
    })
    .await;
    n
}

#[tokio::test]
async fn client_events_are_limited_per_connection() {
    let addr = start_with(test_app(), "").await;
    let (mut sender, s_id) = connect(addr).await;
    let (mut receiver, r_id) = connect(addr).await;
    subscribe(&mut sender, &s_id, "private-room", None).await;
    subscribe(&mut receiver, &r_id, "private-room", None).await;

    for i in 0..30 {
        send(
            &mut sender,
            json!({ "event": "client-move", "channel": "private-room", "data": { "i": i } }),
        )
        .await;
    }
    // Default limit: 10/s (Pusher's). A burst of 30 delivers about 10.
    let delivered = count_events(&mut receiver, "client-move", Duration::from_millis(500)).await;
    assert!((10..=12).contains(&delivered), "delivered {delivered}");
    let err = next_event(&mut sender, "pusher:error").await;
    assert_eq!(err["data"]["code"], 4301);
}

#[tokio::test]
async fn rate_limit_notices_are_throttled() {
    let addr = start_with(
        test_app(),
        r#""rate_limit": { "enabled": true, "max_messages_per_second": 5 }"#,
    )
    .await;
    let (mut ws, _) = connect(addr).await;
    for _ in 0..50 {
        send(&mut ws, json!({ "event": "pusher:ping" })).await;
    }
    // 50 frames over the limit, but only one "Rate limit exceeded" back.
    let notices = count_events(&mut ws, "pusher:error", Duration::from_millis(500)).await;
    assert_eq!(notices, 1);
}

#[tokio::test]
async fn presence_subscribe_needs_a_member() {
    let addr = start_with(test_app(), "").await;
    let (mut ws, sid) = connect(addr).await;
    // Correctly signed, but without channel_data.
    let sig = hmac_sha256(SECRET, &format!("{sid}:presence-room"));
    send(
        &mut ws,
        json!({ "event": "pusher:subscribe",
                "data": { "channel": "presence-room", "auth": format!("{APP_KEY}:{sig}") } }),
    )
    .await;
    next_event(&mut ws, "pusher:subscription_error").await;
}

#[tokio::test]
async fn over_app_quota_closes_with_4004() {
    let mut app = test_app();
    app.max_connections = 1;
    let addr = start_with(app, "").await;
    let (_first, _) = connect(addr).await;

    let (ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/app/{APP_KEY}"))
        .await
        .unwrap();
    let (_, mut rx) = ws.split();
    let code = timeout(Duration::from_secs(3), async {
        while let Some(Ok(frame)) = rx.next().await {
            if let Message::Close(f) = frame {
                return f.map(|f| u16::from(f.code));
            }
        }
        None
    })
    .await
    .expect("no close frame");
    // 4004: SDKs must not reconnect in a loop against a full app.
    assert_eq!(code, Some(4004));
}

//! Size and connection limits: batch publishes, per-event payload cap, and
//! SSE streams counting toward the connection caps.

mod common;

use common::{post_signed, start, start_with, test_app, APP_ID, APP_KEY};
use std::time::Duration;

fn event(data_len: usize, channel: &str) -> serde_json::Value {
    serde_json::json!({ "name": "e", "data": "x".repeat(data_len), "channel": channel })
}

#[tokio::test]
async fn batch_may_exceed_single_event_body_limit() {
    // 100 KB data cap (default): 5 × 60 KB events is 300 KB in one body.
    let addr = start().await;
    let body =
        serde_json::json!({ "batch": (0..5).map(|_| event(60 * 1024, "c")).collect::<Vec<_>>() })
            .to_string();
    let status = post_signed(addr, &format!("/apps/{APP_ID}/batch_events"), &body).await;
    assert_eq!(status, 200);
}

#[tokio::test]
async fn batch_rejects_more_than_ten_events() {
    let addr = start().await;
    let body = serde_json::json!({ "batch": (0..11).map(|_| event(1, "c")).collect::<Vec<_>>() })
        .to_string();
    let status = post_signed(addr, &format!("/apps/{APP_ID}/batch_events"), &body).await;
    assert_eq!(status, 400);
}

#[tokio::test]
async fn oversized_event_data_is_rejected() {
    let addr = start().await;
    let path = format!("/apps/{APP_ID}/events");

    let ok = event(100 * 1024, "c").to_string();
    assert_eq!(post_signed(addr, &path, &ok).await, 200);

    let too_big = event(100 * 1024 + 1, "c").to_string();
    assert_eq!(post_signed(addr, &path, &too_big).await, 413);

    let batch =
        serde_json::json!({ "batch": [event(1, "c"), event(100 * 1024 + 1, "c")] }).to_string();
    assert_eq!(
        post_signed(addr, &format!("/apps/{APP_ID}/batch_events"), &batch).await,
        413
    );
}

#[tokio::test]
async fn sse_counts_toward_connection_caps() {
    let mut app = test_app();
    app.max_connections = 1;
    let addr = start_with(app, "").await;
    let url = format!("http://{addr}/sse/{APP_KEY}/news");

    let first = reqwest::get(&url).await.unwrap();
    assert_eq!(first.status(), 200);

    // The open stream holds the app's only slot.
    let second = reqwest::get(&url).await.unwrap();
    assert_eq!(second.status(), 503);

    // Closing the stream frees the slot.
    drop(first);
    let mut status = 0;
    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        status = reqwest::get(&url).await.unwrap().status().as_u16();
        if status == 200 {
            break;
        }
    }
    assert_eq!(status, 200, "slot was not released after SSE disconnect");
}

#[tokio::test]
async fn sse_respects_channel_allowlist() {
    let mut app = test_app();
    app.channel_allow = vec!["public-*".into()];
    let addr = start_with(app, "").await;

    let denied = reqwest::get(format!("http://{addr}/sse/{APP_KEY}/news"))
        .await
        .unwrap();
    assert_eq!(denied.status(), 401);

    let allowed = reqwest::get(format!("http://{addr}/sse/{APP_KEY}/public-news"))
        .await
        .unwrap();
    assert_eq!(allowed.status(), 200);
}

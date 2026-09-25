//! Pusher's subscription count: for apps with `subscription_count: true`,
//! the subscribers of a public or private channel receive
//! `pusher_internal:subscription_count` when their number changes, at most
//! once a second, and `subscription_count` webhooks fire.

mod common;

use common::{connect, next_event, next_hook, start_with, subscribe, test_app, webhook_sink, Ws};
use futures_util::StreamExt;
use pusher_server::config::{AppConfig, WebhookConfig};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

const COUNT: &str = "pusher_internal:subscription_count";

fn counting_app() -> AppConfig {
    let mut app = test_app();
    app.subscription_count = true;
    app
}

/// Subscription counts received within `window`.
async fn counts_within(ws: &mut Ws, window: Duration) -> Vec<u64> {
    let mut counts = Vec::new();
    let _ = timeout(window, async {
        while let Some(Ok(frame)) = ws.next().await {
            if let Message::Text(t) = frame {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["event"] == COUNT {
                    let data: Value = serde_json::from_str(v["data"].as_str().unwrap()).unwrap();
                    counts.push(data["subscription_count"].as_u64().unwrap());
                }
            }
        }
    })
    .await;
    counts
}

async fn count_of(ws: &mut Ws) -> Value {
    next_event(ws, COUNT).await["data"]["subscription_count"].clone()
}

#[tokio::test]
async fn subscribers_get_the_count_when_it_changes() {
    let addr = start_with(counting_app(), "").await;
    let (mut a, a_id) = connect(addr).await;
    subscribe(&mut a, &a_id, "news", None).await;
    let first = next_event(&mut a, COUNT).await;
    assert_eq!(first["channel"], "news");
    assert_eq!(first["data"]["subscription_count"], 1);

    let (mut b, b_id) = connect(addr).await;
    subscribe(&mut b, &b_id, "news", None).await;
    assert_eq!(count_of(&mut a).await, 2);
    assert_eq!(count_of(&mut b).await, 2);

    drop(b);
    assert_eq!(count_of(&mut a).await, 1);
}

#[tokio::test]
async fn bursts_of_changes_are_coalesced() {
    let addr = start_with(counting_app(), "").await;
    let (mut a, a_id) = connect(addr).await;
    subscribe(&mut a, &a_id, "private-room", None).await;
    let mut others = Vec::new();
    for _ in 0..20 {
        let (mut s, id) = connect(addr).await;
        subscribe(&mut s, &id, "private-room", None).await;
        others.push(s);
    }
    // 21 joins, but only a few count events (one a second at most), the
    // last one right.
    let counts = counts_within(&mut a, Duration::from_millis(2500)).await;
    assert!(!counts.is_empty() && counts.len() <= 4, "{counts:?}");
    assert_eq!(counts.last(), Some(&21));
}

#[tokio::test]
async fn off_by_default_and_never_on_presence_channels() {
    let addr = start_with(test_app(), "").await;
    let (mut a, a_id) = connect(addr).await;
    subscribe(&mut a, &a_id, "news", None).await;
    assert!(counts_within(&mut a, Duration::from_millis(1500))
        .await
        .is_empty());

    let addr = start_with(counting_app(), "").await;
    let (mut p, p_id) = connect(addr).await;
    subscribe(
        &mut p,
        &p_id,
        "presence-room",
        Some(json!({ "user_id": "1" })),
    )
    .await;
    assert!(counts_within(&mut p, Duration::from_millis(1500))
        .await
        .is_empty());
}

#[tokio::test]
async fn subscription_count_webhook() {
    let (url, mut hooks) = webhook_sink().await;
    let mut app = counting_app();
    app.webhooks = vec![WebhookConfig {
        url,
        event_types: vec!["subscription_count".into()],
        secret: None,
    }];
    let addr = start_with(app, "").await;
    let (mut a, a_id) = connect(addr).await;
    subscribe(&mut a, &a_id, "news", None).await;
    let hook = next_hook(&mut hooks, "subscription_count").await;
    assert_eq!(hook["channel"], "news");
    assert_eq!(hook["subscription_count"], 1);
}

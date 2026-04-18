//! Cache channels: a new subscriber immediately receives the last event, or
//! `pusher:cache_miss` (plus a `cache_miss` webhook) when there is none.

mod common;

use common::{
    connect, next_event, next_hook, post_signed, start_with, subscribe, test_app, webhook_sink,
    APP_ID,
};
use pusher_server::config::WebhookConfig;
use serde_json::json;

async fn publish(addr: std::net::SocketAddr, channel: &str, data: &str) {
    let body = json!({ "name": "price", "channel": channel, "data": data }).to_string();
    assert_eq!(
        post_signed(addr, &format!("/apps/{APP_ID}/events"), &body).await,
        200
    );
}

#[tokio::test]
async fn empty_cache_channel_reports_miss_and_fires_webhook() {
    let (hook_url, mut hooks) = webhook_sink().await;
    let mut app = test_app();
    app.webhooks = vec![WebhookConfig {
        url: hook_url,
        event_types: vec!["cache_miss".into()],
        secret: None,
    }];
    let addr = start_with(app, "").await;
    let (mut ws, id) = connect(addr).await;
    subscribe(&mut ws, &id, "cache-btc", None).await;
    let miss = next_event(&mut ws, "pusher:cache_miss").await;
    assert_eq!(miss["channel"], "cache-btc");
    assert_eq!(
        next_hook(&mut hooks, "cache_miss").await["channel"],
        "cache-btc"
    );
}

#[tokio::test]
async fn new_subscriber_gets_last_event() {
    let addr = start_with(test_app(), "").await;
    // Published while nobody is subscribed: still cached.
    publish(addr, "cache-btc", "100").await;
    publish(addr, "cache-btc", "101").await;

    let (mut ws, id) = connect(addr).await;
    subscribe(&mut ws, &id, "cache-btc", None).await;
    let evt = next_event(&mut ws, "price").await;
    assert_eq!(evt["channel"], "cache-btc");
    assert_eq!(evt["data"], 101, "should replay the latest event: {evt}");
}

#[tokio::test]
async fn private_cache_channel_requires_auth_and_replays() {
    let addr = start_with(test_app(), "").await;
    publish(addr, "private-cache-orders", r#"{"open":3}"#).await;
    let (mut ws, id) = connect(addr).await;
    // `subscribe` signs private channels with the app secret.
    subscribe(&mut ws, &id, "private-cache-orders", None).await;
    let evt = next_event(&mut ws, "price").await;
    assert_eq!(evt["data"]["open"], 3);
}

#[tokio::test]
async fn regular_channels_are_not_cached() {
    let addr = start_with(test_app(), "").await;
    publish(addr, "btc", "100").await;
    let (mut ws, id) = connect(addr).await;
    subscribe(&mut ws, &id, "btc", None).await;
    common::assert_no_event(&mut ws, "price").await;
    common::assert_no_event(&mut ws, "pusher:cache_miss").await;
}

//! Reloading an app's config (SIGHUP / auto_reload) applies to connections
//! that are already open, not just new ones.

mod common;

use common::{connect, next_event, send, start_with, start_with_registry, test_app, Ws, APP_KEY};
use pusher_server::{config::WebhookConfig, crypto::hmac_sha256};
use serde_json::json;
use std::time::Duration;
use tokio::time::timeout;

async fn subscribe_private(ws: &mut Ws, socket_id: &str, channel: &str, secret: &str) {
    let sig = hmac_sha256(secret, &format!("{socket_id}:{channel}"));
    send(
        ws,
        json!({ "event": "pusher:subscribe",
                "data": { "channel": channel, "auth": format!("{APP_KEY}:{sig}") } }),
    )
    .await;
}

#[tokio::test]
async fn rotated_secret_applies_to_open_connections() {
    let (addr, registry) = start_with_registry(test_app(), "").await;
    let (mut ws, sid) = connect(addr).await;

    let mut rotated = test_app();
    rotated.secret = "rotated-secret".into();
    registry.replace_apps(vec![rotated]);

    // Signed with the old (leaked) secret: refused on the already-open socket.
    subscribe_private(&mut ws, &sid, "private-a", common::SECRET).await;
    next_event(&mut ws, "pusher:subscription_error").await;
    // Signed with the new secret: accepted.
    subscribe_private(&mut ws, &sid, "private-b", "rotated-secret").await;
    let ok = next_event(&mut ws, "pusher_internal:subscription_succeeded").await;
    assert_eq!(ok["channel"], "private-b");
}

#[tokio::test]
async fn disabling_client_events_applies_to_open_connections() {
    let (addr, registry) = start_with_registry(test_app(), "").await;
    let (mut ws, sid) = connect(addr).await;
    subscribe_private(&mut ws, &sid, "private-room", common::SECRET).await;
    next_event(&mut ws, "pusher_internal:subscription_succeeded").await;

    let mut app = test_app();
    app.enable_client_messages = false;
    registry.replace_apps(vec![app]);

    send(
        &mut ws,
        json!({ "event": "client-typing", "channel": "private-room", "data": {} }),
    )
    .await;
    let err = next_event(&mut ws, "pusher:error").await;
    assert_eq!(err["data"]["code"], 4301);
}

#[tokio::test]
async fn sse_subscribers_fire_lifecycle_webhooks() {
    let (hook_url, mut hooks) = common::webhook_sink().await;
    let mut app = test_app();
    app.webhooks = vec![WebhookConfig {
        url: hook_url,
        event_types: vec!["channel_occupied".into(), "channel_vacated".into()],
        secret: None,
    }];
    let addr = start_with(app, "").await;

    let resp = reqwest::get(format!("http://{addr}/sse/{APP_KEY}/feed"))
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(
        common::next_hook(&mut hooks, "channel_occupied").await["channel"],
        "feed"
    );

    drop(resp);
    assert_eq!(
        common::next_hook(&mut hooks, "channel_vacated").await["channel"],
        "feed"
    );
}

#[tokio::test]
async fn webhook_time_ms_is_event_time() {
    let (hook_url, mut hooks) = common::webhook_sink_raw().await;
    let mut app = test_app();
    app.webhooks = vec![WebhookConfig {
        url: hook_url,
        event_types: vec!["channel_occupied".into()],
        secret: None,
    }];
    let addr = start_with(app, "").await;
    let before = chrono::Utc::now().timestamp_millis();
    let (mut ws, sid) = connect(addr).await;
    common::subscribe(&mut ws, &sid, "news", None).await;
    let after = chrono::Utc::now().timestamp_millis();
    let body = timeout(Duration::from_secs(3), hooks.recv())
        .await
        .unwrap()
        .unwrap();
    let t = body["time_ms"].as_i64().unwrap();
    assert!(
        before <= t && t <= after,
        "time_ms {t} not within [{before}, {after}]"
    );
}

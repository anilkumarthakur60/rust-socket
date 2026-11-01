//! WebSocket-side behaviour: client-event authorization, unsubscribe as
//! pusher-js sends it, presence semantics (integer ids, one member per user),
//! and the webhooks those fire.

mod common;

use common::{
    assert_no_event, connect, next_event, next_hook, send, signed_url, start_with, subscribe,
    test_app, webhook_sink, APP_ID,
};
use pusher_server::config::WebhookConfig;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
async fn client_events_require_subscription() {
    let addr = start_with(test_app(), "").await;
    let (mut a, a_id) = connect(addr).await;
    let (mut b, b_id) = connect(addr).await;
    subscribe(&mut a, &a_id, "private-room", None).await;

    // B is not subscribed: its client event must not reach A.
    let evt = json!({ "event": "client-typing", "channel": "private-room", "data": {"x": 1} });
    send(&mut b, evt.clone()).await;
    assert_no_event(&mut a, "client-typing").await;

    // After subscribing (with valid auth) it does.
    subscribe(&mut b, &b_id, "private-room", None).await;
    send(&mut b, evt).await;
    let got = next_event(&mut a, "client-typing").await;
    assert_eq!(got["channel"], "private-room");
}

/// A frame much larger than the per-socket read buffer arrives whole.
#[tokio::test]
async fn large_client_event_is_relayed_intact() {
    let addr = start_with(test_app(), "").await;
    let (mut a, a_id) = connect(addr).await;
    let (mut b, b_id) = connect(addr).await;
    subscribe(&mut a, &a_id, "private-room", None).await;
    subscribe(&mut b, &b_id, "private-room", None).await;

    let text = "0123456789".repeat(800); // 8 KB
    let evt = json!({ "event": "client-note", "channel": "private-room", "data": {"text": text} });
    send(&mut b, evt).await;
    let got = next_event(&mut a, "client-note").await;
    let data: Value = match &got["data"] {
        Value::String(s) => serde_json::from_str(s).unwrap(),
        other => other.clone(),
    };
    assert_eq!(data["text"].as_str(), Some(text.as_str()));
}

#[tokio::test]
async fn unsubscribe_with_data_channel() {
    let addr = start_with(test_app(), "").await;
    let (mut ws, id) = connect(addr).await;
    subscribe(&mut ws, &id, "news", None).await;

    // pusher-js shape: channel inside `data`.
    send(
        &mut ws,
        json!({ "event": "pusher:unsubscribe", "data": { "channel": "news" } }),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let path = format!("/apps/{APP_ID}/channels/news");
    let info: Value = reqwest::get(signed_url(addr, "GET", &path, "", &[], None))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(info["occupied"], false, "still subscribed: {info}");
}

#[tokio::test]
async fn presence_integer_ids_and_one_member_per_user() {
    let (hook_url, mut hooks) = webhook_sink().await;
    let mut app = test_app();
    app.webhooks = vec![WebhookConfig {
        url: hook_url,
        event_types: vec![
            "member_added".into(),
            "member_removed".into(),
            "client_event".into(),
        ],
        secret: None,
    }];
    let addr = start_with(app, "").await;
    let ch = "presence-room";

    let (mut a, a_id) = connect(addr).await;
    subscribe(
        &mut a,
        &a_id,
        ch,
        Some(json!({ "user_id": 1, "user_info": {"n": "a"} })),
    )
    .await;
    let hook = next_hook(&mut hooks, "member_added").await;
    assert_eq!(hook["user_id"], "1");

    // Same user, second tab: no member_added for A.
    let (mut a2, a2_id) = connect(addr).await;
    subscribe(&mut a2, &a2_id, ch, Some(json!({ "user_id": 1 }))).await;
    assert_no_event(&mut a, "pusher_internal:member_added").await;

    // Different user: announced, and counted once per user.
    let (mut b, b_id) = connect(addr).await;
    let succ = subscribe(&mut b, &b_id, ch, Some(json!({ "user_id": 2 }))).await;
    let presence = &succ["data"]["presence"];
    assert_eq!(presence["count"], 2, "{succ}");
    let added = next_event(&mut a, "pusher_internal:member_added").await;
    assert_eq!(added["data"]["user_id"], "2");
    assert_eq!(next_hook(&mut hooks, "member_added").await["user_id"], "2");

    // Client event from B fires a client_event webhook with B's user id.
    send(
        &mut b,
        json!({ "event": "client-hi", "channel": ch, "data": {"m": 1} }),
    )
    .await;
    let ce = next_hook(&mut hooks, "client_event").await;
    assert_eq!(ce["event"], "client-hi");
    assert_eq!(ce["user_id"], "2");
    assert_eq!(ce["socket_id"], b_id);
    // Receivers learn the sender (pusher-js `metadata.user_id`).
    let got = next_event(&mut a, "client-hi").await;
    assert_eq!(got["user_id"], "2", "{got}");
    assert_eq!(got["data"]["m"], 1);

    // User 1 closes one of two tabs: still present, no member_removed.
    drop(a2);
    assert_no_event(&mut b, "pusher_internal:member_removed").await;
    // Last tab closes: member_removed.
    drop(a);
    let removed = next_event(&mut b, "pusher_internal:member_removed").await;
    assert_eq!(removed["data"]["user_id"], "1");
    assert_eq!(
        next_hook(&mut hooks, "member_removed").await["user_id"],
        "1"
    );
}

#[tokio::test]
async fn rest_publish_does_not_fire_client_event_webhook() {
    let (hook_url, mut hooks) = webhook_sink().await;
    let mut app = test_app();
    app.webhooks = vec![WebhookConfig {
        url: hook_url,
        event_types: vec!["client_event".into()],
        secret: None,
    }];
    let addr = start_with(app, "").await;
    let body = json!({ "name": "e", "data": "{}", "channel": "c" }).to_string();
    assert_eq!(
        common::post_signed(addr, &format!("/apps/{APP_ID}/events"), &body).await,
        200
    );
    let got = timeout(Duration::from_millis(300), hooks.recv()).await;
    assert!(got.is_err(), "unexpected webhook: {got:?}");
}

#[tokio::test]
async fn invalid_channel_names_are_rejected() {
    let addr = start_with(test_app(), "").await;
    let (mut ws, _) = connect(addr).await;
    for bad in ["has space", "slash/name", "emoji-\u{1F600}"] {
        send(
            &mut ws,
            json!({ "event": "pusher:subscribe", "data": { "channel": bad } }),
        )
        .await;
        let err = next_event(&mut ws, "pusher:subscription_error").await;
        assert_eq!(err["channel"], bad);
    }

    let path = format!("/apps/{APP_ID}/events");
    for bad in ["has space".to_string(), "x".repeat(201)] {
        let body = json!({ "name": "e", "channel": bad, "data": "{}" }).to_string();
        assert_eq!(common::post_signed(addr, &path, &body).await, 400, "{bad}");
    }
}

#[tokio::test]
async fn signin_with_invalid_user_id_is_rejected() {
    let addr = start_with(test_app(), "").await;
    let (mut ws, sid) = connect(addr).await;
    let user_data = json!({ "id": "has space" }).to_string();
    let sig =
        pusher_server::crypto::hmac_sha256(common::SECRET, &format!("{sid}::user::{user_data}"));
    send(
        &mut ws,
        json!({ "event": "pusher:signin",
                "data": { "auth": format!("{}:{sig}", common::APP_KEY), "user_data": user_data } }),
    )
    .await;
    let err = next_event(&mut ws, "pusher:error").await;
    assert_eq!(err["data"]["code"], 4009);
}

#[tokio::test]
async fn concurrent_first_subscribers_fire_exactly_one_occupied() {
    let (hook_url, mut hooks) = webhook_sink().await;
    let mut app = test_app();
    app.webhooks = vec![WebhookConfig {
        url: hook_url,
        event_types: vec!["channel_occupied".into()],
        secret: None,
    }];
    let addr = start_with(app, "").await;

    let mut sockets = Vec::new();
    for _ in 0..20 {
        sockets.push(connect(addr).await);
    }
    // Fire all subscribes at once.
    let subs = sockets.iter_mut().map(|(ws, _)| {
        send(
            ws,
            json!({ "event": "pusher:subscribe", "data": { "channel": "busy" } }),
        )
    });
    futures_util::future::join_all(subs).await;
    for (ws, _) in sockets.iter_mut() {
        next_event(ws, "pusher_internal:subscription_succeeded").await;
    }

    let mut occupied = 0;
    while let Ok(Some(e)) = timeout(Duration::from_millis(500), hooks.recv()).await {
        if e["name"] == "channel_occupied" {
            occupied += 1;
        }
    }
    assert_eq!(occupied, 1);
}

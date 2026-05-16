//! REST publish details: the `info` attributes in the response, and reserved
//! event names.

mod common;

use common::{connect, post_signed, signed_url, start, subscribe, APP_ID};
use serde_json::{json, Value};

async fn post_json(addr: std::net::SocketAddr, path: &str, body: &Value) -> (u16, Value) {
    let body = body.to_string();
    let r = reqwest::Client::new()
        .post(signed_url(addr, "POST", path, &body, &[], None))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap();
    let status = r.status().as_u16();
    (status, r.json().await.unwrap_or(Value::Null))
}

#[tokio::test]
async fn publish_returns_requested_channel_info() {
    let addr = start().await;
    // Same user on two sockets: 2 subscriptions, 1 user.
    let (mut a, a_id) = connect(addr).await;
    subscribe(
        &mut a,
        &a_id,
        "presence-room",
        Some(json!({ "user_id": 1 })),
    )
    .await;
    let (mut b, b_id) = connect(addr).await;
    subscribe(
        &mut b,
        &b_id,
        "presence-room",
        Some(json!({ "user_id": 1 })),
    )
    .await;

    let path = format!("/apps/{APP_ID}/events");
    let (status, v) = post_json(
        addr,
        &path,
        &json!({ "name": "e", "channels": ["presence-room", "news"], "data": "{}",
                 "info": "subscription_count,user_count" }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(
        v["channels"]["presence-room"]["subscription_count"], 2,
        "{v}"
    );
    assert_eq!(v["channels"]["presence-room"]["user_count"], 1, "{v}");
    // Public channel: no user_count; nobody subscribed.
    assert_eq!(
        v["channels"]["news"],
        json!({ "subscription_count": 0 }),
        "{v}"
    );

    // Without `info` the response stays `{}`.
    let (_, v) = post_json(
        addr,
        &path,
        &json!({ "name": "e", "channel": "news", "data": "{}" }),
    )
    .await;
    assert_eq!(v, json!({}));

    // Batch: attributes per event, in order.
    let (status, v) = post_json(
        addr,
        &format!("/apps/{APP_ID}/batch_events"),
        &json!({ "batch": [
            { "name": "e", "channel": "presence-room", "data": "{}", "info": "user_count" },
            { "name": "e", "channel": "news", "data": "{}" }
        ] }),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(v["batch"], json!([{ "user_count": 1 }, {}]), "{v}");
}

#[tokio::test]
async fn protocol_event_names_cannot_be_published() {
    let addr = start().await;
    let path = format!("/apps/{APP_ID}/events");
    for name in ["pusher:error", "pusher_internal:member_added", ""] {
        let body = json!({ "name": name, "channel": "news", "data": "{}" }).to_string();
        assert_eq!(post_signed(addr, &path, &body).await, 400, "{name:?}");
    }
    let body = json!({ "name": "client-typing", "channel": "news", "data": "{}" }).to_string();
    assert_eq!(post_signed(addr, &path, &body).await, 200);
}

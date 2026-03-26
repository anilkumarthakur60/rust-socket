//! WebSocket-side behaviour: client-event authorization, unsubscribe as
//! pusher-js sends it, presence semantics (integer ids, one member per user),
//! and the webhooks those fire.

mod common;

use axum::{routing::post, Router};
use common::{signed_url, start_with, test_app, APP_ID, APP_KEY, SECRET};
use futures_util::{SinkExt, StreamExt};
use pusher_server::{config::WebhookConfig, crypto::hmac_sha256};
use serde_json::{json, Value};
use std::{net::SocketAddr, time::Duration};
use tokio::{net::TcpListener, sync::mpsc, time::timeout};
use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};

type Ws = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Connect and return the socket plus its `socket_id`.
async fn connect(addr: SocketAddr) -> (Ws, String) {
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
async fn next_event(ws: &mut Ws, wanted: &str) -> Value {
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
async fn assert_no_event(ws: &mut Ws, unwanted: &str) {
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

async fn send(ws: &mut Ws, v: Value) {
    ws.send(Message::Text(v.to_string())).await.unwrap();
}

/// Subscribe, signing private/presence channels like an app backend would.
async fn subscribe(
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
async fn webhook_sink() -> (String, mpsc::UnboundedReceiver<Value>) {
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

async fn next_hook(rx: &mut mpsc::UnboundedReceiver<Value>, name: &str) -> Value {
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

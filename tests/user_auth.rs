//! Pusher user authentication: `pusher:signin`, the per-user
//! `#server-to-user-{id}` channel (send to user), and terminating a user's
//! connections from the backend.

mod common;

use common::{
    assert_no_event, connect, next_event, post_signed, send, start, subscribe, Ws, APP_ID, APP_KEY,
    SECRET,
};
use futures_util::StreamExt;
use pusher_server::crypto::hmac_sha256;
use serde_json::{json, Value};
use std::{net::SocketAddr, time::Duration};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{protocol::frame::coding::CloseCode, Message};

/// Sign in the way pusher-js does after the backend signed `user_data`.
async fn signin(ws: &mut Ws, socket_id: &str, user_data: &Value, valid: bool) {
    let user_data = user_data.to_string();
    let secret = if valid { SECRET } else { "wrong-secret" };
    let sig = hmac_sha256(secret, &format!("{socket_id}::user::{user_data}"));
    send(
        ws,
        json!({ "event": "pusher:signin",
                "data": { "auth": format!("{APP_KEY}:{sig}"), "user_data": user_data } }),
    )
    .await;
}

/// Read until the socket closes; returns the close code.
async fn close_code(ws: &mut Ws) -> Option<CloseCode> {
    timeout(Duration::from_secs(3), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Close(f))) => return f.map(|f| f.code),
                Some(Ok(_)) => continue,
                _ => return None,
            }
        }
    })
    .await
    .expect("socket did not close")
}

async fn signed_in(addr: SocketAddr, id: &str) -> Ws {
    let (mut ws, sid) = connect(addr).await;
    signin(&mut ws, &sid, &json!({ "id": id, "name": "n" }), true).await;
    let ok = next_event(&mut ws, "pusher:signin_success").await;
    let user_data: Value = serde_json::from_str(ok["data"]["user_data"].as_str().unwrap()).unwrap();
    assert_eq!(user_data["id"], id);
    subscribe(&mut ws, &sid, &format!("#server-to-user-{id}"), None).await;
    ws
}

#[tokio::test]
async fn send_to_user_reaches_all_their_sockets_only() {
    let addr = start().await;
    let mut tab1 = signed_in(addr, "42").await;
    let mut tab2 = signed_in(addr, "42").await;
    let mut other = signed_in(addr, "7").await;

    let body = json!({ "name": "notify", "channel": "#server-to-user-42", "data": "{\"n\":1}" })
        .to_string();
    assert_eq!(
        post_signed(addr, &format!("/apps/{APP_ID}/events"), &body).await,
        200
    );
    assert_eq!(next_event(&mut tab1, "notify").await["data"]["n"], 1);
    assert_eq!(next_event(&mut tab2, "notify").await["data"]["n"], 1);
    assert_no_event(&mut other, "notify").await;
}

#[tokio::test]
async fn bad_signin_is_rejected_with_4009() {
    let addr = start().await;
    let (mut ws, sid) = connect(addr).await;
    signin(&mut ws, &sid, &json!({ "id": "42" }), false).await;
    let err = next_event(&mut ws, "pusher:error").await;
    assert_eq!(err["data"]["code"], 4009);
    assert_eq!(close_code(&mut ws).await, Some(CloseCode::from(4009)));
}

#[tokio::test]
async fn user_channels_require_matching_signin() {
    let addr = start().await;
    let (mut ws, _) = connect(addr).await;
    // Not signed in.
    send(
        &mut ws,
        json!({ "event": "pusher:subscribe", "data": { "channel": "#server-to-user-42" } }),
    )
    .await;
    next_event(&mut ws, "pusher:subscription_error").await;

    // Signed in as 7, asking for 42's channel.
    let (mut ws, sid) = connect(addr).await;
    signin(&mut ws, &sid, &json!({ "id": "7" }), true).await;
    next_event(&mut ws, "pusher:signin_success").await;
    send(
        &mut ws,
        json!({ "event": "pusher:subscribe", "data": { "channel": "#server-to-user-42" } }),
    )
    .await;
    next_event(&mut ws, "pusher:subscription_error").await;

    // Other `#` names are reserved, for subscribe, publish and SSE.
    send(
        &mut ws,
        json!({ "event": "pusher:subscribe", "data": { "channel": "#internal" } }),
    )
    .await;
    next_event(&mut ws, "pusher:subscription_error").await;
    let body = json!({ "name": "x", "channel": "#internal", "data": "{}" }).to_string();
    assert_eq!(
        post_signed(addr, &format!("/apps/{APP_ID}/events"), &body).await,
        400
    );
    let sse = reqwest::get(format!("http://{addr}/sse/{APP_KEY}/%23server-to-user-42"))
        .await
        .unwrap();
    assert_eq!(sse.status(), 401);
}

#[tokio::test]
async fn terminate_user_connections_closes_only_that_user() {
    let addr = start().await;
    let mut a = signed_in(addr, "42").await;
    let mut b = signed_in(addr, "42").await;
    let mut other = signed_in(addr, "7").await;

    let status = post_signed(
        addr,
        &format!("/apps/{APP_ID}/users/42/terminate_connections"),
        "{}",
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(close_code(&mut a).await, Some(CloseCode::from(4009)));
    assert_eq!(close_code(&mut b).await, Some(CloseCode::from(4009)));

    // User 7 is untouched and still receives events.
    let body = json!({ "name": "still", "channel": "#server-to-user-7", "data": "{}" }).to_string();
    assert_eq!(
        post_signed(addr, &format!("/apps/{APP_ID}/events"), &body).await,
        200
    );
    next_event(&mut other, "still").await;
}

#[tokio::test]
async fn terminate_requires_signature() {
    let addr = start().await;
    let r = reqwest::Client::new()
        .post(format!(
            "http://{addr}/apps/{APP_ID}/users/42/terminate_connections"
        ))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
}

// ── Watchlists ───────────────────────────────────────────────────────────────

/// Signed in as `id` with `watchlist` in `user_data`.
async fn watching(addr: SocketAddr, id: &str, watchlist: &[&str]) -> Ws {
    let (mut ws, sid) = connect(addr).await;
    signin(
        &mut ws,
        &sid,
        &json!({ "id": id, "watchlist": watchlist }),
        true,
    )
    .await;
    next_event(&mut ws, "pusher:signin_success").await;
    ws
}

/// The next watchlist event, as `(name, user_ids)` pairs.
async fn watchlist_event(ws: &mut Ws) -> Vec<(String, Vec<String>)> {
    let e = next_event(ws, "pusher_internal:watchlist_events").await;
    e["data"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|ev| {
            let ids = ev["user_ids"].as_array().unwrap();
            (
                ev["name"].as_str().unwrap().to_string(),
                ids.iter()
                    .map(|id| id.as_str().unwrap().to_string())
                    .collect(),
            )
        })
        .collect()
}

fn event(name: &str, ids: &[&str]) -> Vec<(String, Vec<String>)> {
    vec![(name.into(), ids.iter().map(|s| s.to_string()).collect())]
}

#[tokio::test]
async fn watchlist_reports_users_coming_online_and_going_offline() {
    let addr = start().await;
    let ada = signed_in(addr, "ada").await;
    let mut watcher = watching(addr, "watcher", &["ada", "bob"]).await;

    // Right after sign-in: the watched users already online.
    assert_eq!(
        watchlist_event(&mut watcher).await,
        event("online", &["ada"])
    );

    // A user's first socket brings them online; more sockets change nothing.
    let bob1 = signed_in(addr, "bob").await;
    assert_eq!(
        watchlist_event(&mut watcher).await,
        event("online", &["bob"])
    );
    let bob2 = signed_in(addr, "bob").await;
    assert_no_event(&mut watcher, "pusher_internal:watchlist_events").await;

    // Offline only when the last socket is gone.
    drop(bob1);
    assert_no_event(&mut watcher, "pusher_internal:watchlist_events").await;
    drop(bob2);
    assert_eq!(
        watchlist_event(&mut watcher).await,
        event("offline", &["bob"])
    );
    drop(ada);
    assert_eq!(
        watchlist_event(&mut watcher).await,
        event("offline", &["ada"])
    );

    // Users not on the watchlist are not reported.
    let _carol = signed_in(addr, "carol").await;
    assert_no_event(&mut watcher, "pusher_internal:watchlist_events").await;
}

#[tokio::test]
async fn watchlist_must_be_valid() {
    let addr = start().await;
    let too_long: Vec<String> = (0..101).map(|i| format!("u{i}")).collect();
    for watchlist in [json!("ada"), json!(["no spaces"]), json!(too_long)] {
        let (mut ws, sid) = connect(addr).await;
        signin(
            &mut ws,
            &sid,
            &json!({ "id": "w", "watchlist": watchlist }),
            true,
        )
        .await;
        assert_eq!(
            next_event(&mut ws, "pusher:error").await["data"]["code"],
            4009
        );
        assert_eq!(close_code(&mut ws).await, Some(CloseCode::from(4009)));
    }
}

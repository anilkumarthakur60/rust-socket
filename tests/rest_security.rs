//! REST API signature rules: every Pusher REST endpoint (including channel
//! auth) must be signed with the app secret, carry a fresh timestamp and the
//! app's key, and sign over every query parameter.

mod common;

use common::{signed_url, start, APP_ID, APP_KEY, SECRET};
use pusher_server::crypto::hmac_sha256;
use serde_json::Value;

#[tokio::test]
async fn channel_auth_requires_signature() {
    let addr = start().await;
    let path = format!("/apps/{APP_ID}/auth");
    let body = r#"{"socket_id":"123.456","channel_name":"private-orders"}"#;
    let client = reqwest::Client::new();

    // Unsigned: rejected.
    let resp = client
        .post(format!("http://{addr}{path}"))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403, "unsigned auth must be rejected");

    // Signed: returns `key:signature` for the channel.
    let resp = client
        .post(signed_url(addr, "POST", &path, body, &[], None))
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap();
    assert!(
        resp.status().is_success(),
        "signed auth failed: {}",
        resp.status()
    );
    let v: Value = resp.json().await.unwrap();
    let expected = hmac_sha256(SECRET, "123.456:private-orders");
    assert_eq!(v["auth"], format!("{APP_KEY}:{expected}"));
}

#[tokio::test]
async fn rejects_stale_or_missing_timestamp() {
    let addr = start().await;
    let path = format!("/apps/{APP_ID}/channels");
    let client = reqwest::Client::new();

    let stale = signed_url(addr, "GET", &path, "", &[], Some(1_000_000));
    assert_eq!(client.get(stale).send().await.unwrap().status(), 401);

    // Validly signed but without auth_timestamp in the signed params.
    let qs = format!("auth_key={APP_KEY}&auth_version=1.0");
    let sig = hmac_sha256(SECRET, &format!("GET\n{path}\n{qs}"));
    let url = format!("http://{addr}{path}?{qs}&auth_signature={sig}");
    assert_eq!(client.get(url).send().await.unwrap().status(), 403);
}

#[tokio::test]
async fn signs_over_all_query_params() {
    let addr = start().await;
    let path = format!("/apps/{APP_ID}/channels");
    let url = signed_url(
        addr,
        "GET",
        &path,
        "",
        &[("filter_by_prefix", "presence-"), ("info", "user_count")],
        None,
    );
    let resp = reqwest::get(url).await.unwrap();
    assert!(resp.status().is_success(), "got {}", resp.status());

    // Tampering with a signed param must fail.
    let url = signed_url(addr, "GET", &path, "", &[("filter_by_prefix", "a")], None)
        .replace("filter_by_prefix=a", "filter_by_prefix=b");
    assert_eq!(reqwest::get(url).await.unwrap().status(), 403);
}

#[tokio::test]
async fn post_requires_body_md5() {
    let addr = start().await;
    let path = format!("/apps/{APP_ID}/events");
    let body = r#"{"name":"e","data":"{}","channel":"c"}"#;
    // Sign as if the body were empty, i.e. without body_md5.
    let url = signed_url(addr, "POST", &path, "", &[], None);
    let resp = reqwest::Client::new()
        .post(url)
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 403);
}

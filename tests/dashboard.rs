//! Dashboard API: Debug Console write endpoints (off by default, global
//! admin key only), admin key handling, secrets, and channel lists.

mod common;

use common::{connect, start_with, subscribe, test_app, APP_ID};
use serde_json::{json, Value};

const ADMIN: &str = "admin-secret-key";

async fn post(addr: std::net::SocketAddr, path: &str, key: &str, body: Value) -> (u16, Value) {
    let r = reqwest::Client::new()
        .post(format!("http://{addr}{path}"))
        .header("x-admin-key", key)
        .json(&body)
        .send()
        .await
        .unwrap();
    let status = r.status().as_u16();
    (status, r.json().await.unwrap_or(Value::Null))
}

#[tokio::test]
async fn debug_console_disabled_by_default() {
    let extra = format!(r#""admin": {{ "enabled": true, "key": "{ADMIN}" }}"#);
    let addr = start_with(test_app(), &extra).await;
    let body = json!({ "app_id": APP_ID, "channel": "c", "event": "e", "data": {} });
    let (status, _) = post(addr, "/dashboard/api/publish", ADMIN, body).await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn debug_console_requires_admin_key() {
    let mut app = test_app();
    app.viewer_key = Some("viewer".into());
    let extra =
        format!(r#""admin": {{ "enabled": true, "key": "{ADMIN}", "debug_console": true }}"#);
    let addr = start_with(app, &extra).await;
    let body = json!({ "app_id": APP_ID, "channel": "c", "event": "e", "data": {"a": 1} });

    let (status, _) = post(addr, "/dashboard/api/publish", "viewer", body.clone()).await;
    assert_eq!(status, 401, "viewer key must not publish");

    let (status, v) = post(addr, "/dashboard/api/publish", ADMIN, body).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["delivered"], 0);

    let sign = json!({ "app_id": APP_ID, "socket_id": "1.2", "channel": "private-x" });
    let (status, v) = post(addr, "/dashboard/api/sign", ADMIN, sign).await;
    assert_eq!(status, 200);
    assert!(v["auth"].as_str().unwrap().starts_with("sec-key:"));
}

#[tokio::test]
async fn channel_list_is_capped_busiest_first() {
    let extra = format!(r#""admin": {{ "enabled": true, "key": "{ADMIN}" }}"#);
    let addr = start_with(test_app(), &extra).await;
    let mut sockets = Vec::new();
    for channel in ["busy", "busy", "busy", "quiet", "calm"] {
        let (mut ws, socket_id) = connect(addr).await;
        subscribe(&mut ws, &socket_id, channel, None).await;
        sockets.push(ws);
    }

    let list: Value = reqwest::Client::new()
        .get(format!(
            "http://{addr}/dashboard/api/apps/{APP_ID}/channels?limit=2"
        ))
        .header("x-admin-key", ADMIN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    // The two with the most subscribers (ties by name), and the total.
    let names: Vec<&str> = list["channels"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["busy", "calm"]);
    assert_eq!(list["channels"][0]["subscribers"], 3);
    assert_eq!(list["total"], 3);
}

#[tokio::test]
async fn admin_key_only_in_header_and_no_secrets_leak() {
    let mut app = test_app();
    app.webhooks = vec![pusher_server::config::WebhookConfig {
        url: "https://example.com/hook".into(),
        event_types: vec!["channel_occupied".into()],
        secret: Some("webhook-signing-secret".into()),
    }];
    let extra = format!(r#""admin": {{ "enabled": true, "key": "{ADMIN}" }}"#);
    let addr = start_with(app, &extra).await;
    let client = reqwest::Client::new();

    // A key in the URL ends up in proxy logs; it is not accepted.
    let r = client
        .get(format!("http://{addr}/dashboard/api/apps?key={ADMIN}"))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 401);

    let body = client
        .get(format!("http://{addr}/dashboard/api/apps"))
        .header("x-admin-key", ADMIN)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(!body.contains("webhook-signing-secret"), "{body}");
    assert!(body.contains(r#""secret_set":true"#), "{body}");

    // Live stream with the header.
    let r = client
        .get(format!("http://{addr}/dashboard/api/stream"))
        .header("x-admin-key", ADMIN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    let p: Value = client
        .get(format!("http://{addr}/dashboard/api/process"))
        .header("x-admin-key", ADMIN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(p["rss_mb"].as_u64().is_some(), "{p}");
}

#[tokio::test]
async fn dashboard_pages_are_self_contained() {
    let extra = format!(r#""admin": {{ "enabled": true, "key": "{ADMIN}" }}"#);
    let addr = start_with(test_app(), &extra).await;
    for page in ["/dashboard", "/dashboard/apps/sec-app"] {
        let r = reqwest::get(format!("http://{addr}{page}")).await.unwrap();
        let csp = r.headers()["content-security-policy"]
            .to_str()
            .unwrap()
            .to_string();
        assert!(csp.contains("script-src 'self'"), "{csp}");
        assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
        let html = r.text().await.unwrap();
        assert!(!html.contains("cdn."), "{page} still loads from a CDN");
        assert!(
            !html.contains("x-init=\"init()\""),
            "{page} would init twice"
        );
    }
    for asset in ["alpine-3.17.4.min.js", "chart-4.4.2.umd.js"] {
        let r = reqwest::get(format!("http://{addr}/dashboard/assets/{asset}"))
            .await
            .unwrap();
        assert_eq!(r.status(), 200, "{asset}");
        assert!(r.bytes().await.unwrap().len() > 10_000);
    }
    let missing = reqwest::get(format!("http://{addr}/dashboard/assets/other.js"))
        .await
        .unwrap();
    assert_eq!(missing.status(), 404);
}

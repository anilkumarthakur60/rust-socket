//! Debug Console write endpoints: off by default, global admin key only.

mod common;

use common::{start_with, test_app, APP_ID};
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

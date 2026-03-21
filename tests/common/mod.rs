//! Shared helpers for integration tests: boot the router in-process and sign
//! REST requests the way the official Pusher libraries do.

#![allow(dead_code)]

use pusher_server::{
    app::AppRegistry,
    config::{AppConfig, Config},
    crypto::hmac_sha256,
    server,
};
use std::{net::SocketAddr, sync::Arc};
use tokio::{net::TcpListener, sync::watch};

pub const APP_ID: &str = "sec-app";
pub const APP_KEY: &str = "sec-key";
pub const SECRET: &str = "sec-secret";

pub fn test_app() -> AppConfig {
    AppConfig {
        id: APP_ID.into(),
        key: APP_KEY.into(),
        secret: SECRET.into(),
        name: "Sec".into(),
        max_connections: 100,
        enable_client_messages: true,
        enabled: true,
        viewer_key: None,
        rate_limit: None,
        max_channels: 0,
        max_presence_members: None,
        channel_allow: vec![],
        webhooks: vec![],
    }
}

/// Start a server for `app`. `extra` is spliced into the root config JSON
/// (e.g. `r#""max_connections_per_ip": 1"#`).
pub async fn start_with(app: AppConfig, extra: &str) -> SocketAddr {
    // Dashboard off unless the caller configures `admin` itself.
    let admin = if extra.contains("\"admin\"") {
        ""
    } else {
        r#", "admin": { "enabled": false }"#
    };
    let extra = if extra.is_empty() {
        String::new()
    } else {
        format!(", {extra}")
    };
    let json = format!(
        r#"{{ "apps": [{}]{admin}{extra} }}"#,
        serde_json::to_string(&app).unwrap()
    );
    let config: Arc<Config> = Arc::new(serde_json::from_str(&json).unwrap());
    let (tx, rx) = watch::channel(false);
    // Keep the sender alive for the whole test process.
    std::mem::forget(tx);
    let registry = Arc::new(AppRegistry::new(config.apps.clone()));
    let router = server::build(config, registry, rx).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });
    addr
}

pub async fn start() -> SocketAddr {
    start_with(test_app(), "").await
}

/// Build a signed URL the way the official Pusher libraries do.
pub fn signed_url(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
    extra: &[(&str, &str)],
    timestamp: Option<i64>,
) -> String {
    let ts = timestamp
        .unwrap_or_else(|| chrono::Utc::now().timestamp())
        .to_string();
    let md5 = format!("{:x}", md5::compute(body));
    let mut params: Vec<(String, String)> = vec![
        ("auth_key".into(), APP_KEY.into()),
        ("auth_timestamp".into(), ts),
        ("auth_version".into(), "1.0".into()),
    ];
    if !body.is_empty() {
        params.push(("body_md5".into(), md5));
    }
    for (k, v) in extra {
        params.push((k.to_string(), v.to_string()));
    }
    params.sort();
    let qs = params
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let sig = hmac_sha256(SECRET, &format!("{method}\n{path}\n{qs}"));
    format!("http://{addr}{path}?{qs}&auth_signature={sig}")
}

/// POST a signed JSON body; returns the status code.
pub async fn post_signed(addr: SocketAddr, path: &str, body: &str) -> u16 {
    reqwest::Client::new()
        .post(signed_url(addr, "POST", path, body, &[], None))
        .header("content-type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

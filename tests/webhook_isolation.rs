//! A slow or dead webhook endpoint of one app must not delay another app's
//! webhooks.

mod common;

use axum::{routing::post, Router};
use futures_util::{SinkExt, StreamExt};
use pusher_server::{app::AppRegistry, config::Config, server};
use serde_json::{json, Value};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::watch, time::timeout};
use tokio_tungstenite::tungstenite::Message;

/// An endpoint that accepts webhook POSTs and never answers.
async fn black_hole() -> String {
    let app = Router::new().route(
        "/hook",
        post(|| async {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            ""
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}/hook")
}

#[tokio::test]
async fn dead_endpoint_does_not_block_other_apps() {
    let dead = black_hole().await;
    let (good, mut hooks) = common::webhook_sink().await;
    let config: Config = serde_json::from_value(json!({
        "admin": { "enabled": false },
        "apps": [
            { "id": "slow", "key": "slow-key", "secret": "s", "name": "slow",
              "webhooks": [{ "url": dead, "event_types": ["channel_occupied"] }] },
            { "id": "fast", "key": "fast-key", "secret": "s", "name": "fast",
              "webhooks": [{ "url": good, "event_types": ["channel_occupied"] }] }
        ]
    }))
    .unwrap();
    let config = Arc::new(config);
    let (tx, rx) = watch::channel(false);
    std::mem::forget(tx);
    let registry = Arc::new(AppRegistry::new(config.apps.clone()));
    let router = server::build(config, registry, rx).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(
            listener,
            router.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await
        .unwrap();
    });

    let subscribe_many = |key: &'static str, n: usize| async move {
        let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://{addr}/app/{key}"))
            .await
            .unwrap();
        for i in 0..n {
            let frame =
                json!({ "event": "pusher:subscribe", "data": { "channel": format!("c{i}") } });
            ws.send(Message::Text(frame.to_string())).await.unwrap();
        }
        // Wait for the last subscription so all webhooks were queued.
        let last = format!("c{}", n - 1);
        loop {
            if let Message::Text(t) = ws.next().await.unwrap().unwrap() {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["event"] == "pusher_internal:subscription_succeeded" && v["channel"] == last {
                    break;
                }
            }
        }
        ws
    };

    // 40 webhooks to the dead endpoint: more than the 16 delivery slots.
    let _slow = subscribe_many("slow-key", 40).await;
    let _fast = subscribe_many("fast-key", 1).await;

    let hook = timeout(Duration::from_secs(2), hooks.recv())
        .await
        .expect("fast app's webhook was held up by the slow app's endpoint")
        .unwrap();
    assert_eq!(hook["name"], "channel_occupied");
}

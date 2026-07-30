//! The accept loop's header deadline: a client can't hold a socket open by
//! sending half a request, or nothing at all, while WebSockets and SSE
//! streams outlive the deadline.

mod common;

use common::{
    connect, next_event, post_signed, start_server, subscribe, test_app, APP_ID, APP_KEY,
};
use serde_json::json;
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{sleep, timeout, Instant},
};

const DEADLINE: Duration = Duration::from_millis(300);

/// Open a raw TCP connection, send `bytes`, and return how long the server
/// takes to close it (panics if it's still open after 3 s).
async fn closed_after(addr: SocketAddr, bytes: &[u8]) -> Duration {
    let mut tcp = TcpStream::connect(addr).await.unwrap();
    tcp.write_all(bytes).await.unwrap();
    let start = Instant::now();
    let mut buf = [0u8; 1024];
    timeout(Duration::from_secs(3), async {
        // The server may answer (e.g. 408) before closing; read to the end.
        while let Ok(n) = tcp.read(&mut buf).await {
            if n == 0 {
                break;
            }
        }
    })
    .await
    .expect("connection still open after 3 s");
    start.elapsed()
}

#[tokio::test]
async fn half_sent_request_is_closed() {
    let (addr, _, _shutdown) = start_server(test_app(), "", DEADLINE).await;
    let after = closed_after(addr, b"GET /health HTTP/1.1\r\nHost: x\r\n").await;
    assert!(after < Duration::from_secs(2), "closed after {after:?}");
}

#[tokio::test]
async fn silent_connection_is_closed() {
    let (addr, _, _shutdown) = start_server(test_app(), "", DEADLINE).await;
    let after = closed_after(addr, b"").await;
    assert!(after < Duration::from_secs(2), "closed after {after:?}");
}

#[tokio::test]
async fn websocket_and_sse_outlive_the_header_deadline() {
    let (addr, _, _shutdown) = start_server(test_app(), "", DEADLINE).await;
    let (mut ws, socket_id) = connect(addr).await;
    subscribe(&mut ws, &socket_id, "news", None).await;
    let mut sse = reqwest::get(format!("http://{addr}/sse/{APP_KEY}/news"))
        .await
        .unwrap();

    sleep(DEADLINE * 3).await;
    let body = json!({ "name": "update", "channel": "news", "data": "{}" }).to_string();
    let publish = post_signed(addr, &format!("/apps/{APP_ID}/events"), &body).await;
    assert_eq!(publish, 200);

    next_event(&mut ws, "update").await;
    let chunk = timeout(Duration::from_secs(3), sse.chunk())
        .await
        .expect("no SSE event")
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&chunk).contains("update"));
}

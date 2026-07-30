//! The HTTP accept loop: what `axum::serve` does, plus a deadline for reading
//! request headers, which `axum::serve` can't set (hyper's needs a timer).
//!
//! HTTP/1.1 only, like the Pusher protocol and its SDKs. `axum::serve` also
//! sniffs for HTTP/2, and no deadline covers that sniffing: a client that
//! sends nothing would hold its socket forever.

use axum::{serve::Listener, Router};
use hyper::server::conn::http1;
use hyper_util::{
    rt::{TokioIo, TokioTimer},
    service::TowerToHyperService,
};
use std::{future::Future, net::SocketAddr, time::Duration};
use tokio::sync::watch;
use tower::ServiceExt;
use tracing::trace;

/// How long a client gets to send a request's headers, counted from when the
/// server starts waiting for them: a new connection that sends nothing, or
/// an idle keep-alive connection, is closed after this too. Without it a
/// client could hold a socket open forever (slowloris), and such sockets
/// count toward no connection cap. Upgraded WebSockets and SSE responses
/// that are already streaming are not affected.
pub const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Serve `router` on `listener` until `signal` completes. Then stop accepting,
/// let in-flight requests finish, and return once they have, or after `drain`
/// (`false` if some were still open).
///
/// Handlers get the client address as `ConnectInfo<SocketAddr>`.
pub async fn serve<L>(
    mut listener: L,
    router: Router,
    signal: impl Future<Output = ()>,
    header_read_timeout: Duration,
    drain: Duration,
) -> bool
where
    L: Listener<Addr = SocketAddr>,
{
    let mut make_service = router.into_make_service_with_connect_info::<SocketAddr>();
    // Dropped to tell every connection to finish its request and close.
    let (stop_tx, stop_rx) = watch::channel(());
    // Each connection task holds a receiver; `closed()` resolves when all are gone.
    let (done_tx, done_rx) = watch::channel(());

    tokio::pin!(signal);
    loop {
        let (io, remote) = tokio::select! {
            accepted = listener.accept() => accepted,
            () = &mut signal => break,
        };
        let service = match (&mut make_service).oneshot(remote).await {
            Ok(service) => service,
            Err(never) => match never {},
        };
        let mut stop = stop_rx.clone();
        let done = done_rx.clone();
        tokio::spawn(async move {
            let conn = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(header_read_timeout)
                .serve_connection(TokioIo::new(io), TowerToHyperService::new(service))
                .with_upgrades();
            tokio::pin!(conn);
            let mut stopping = false;
            loop {
                tokio::select! {
                    result = conn.as_mut() => {
                        if let Err(e) = result {
                            trace!("connection from {remote} ended: {e}");
                        }
                        break;
                    }
                    _ = stop.changed(), if !stopping => {
                        stopping = true;
                        conn.as_mut().graceful_shutdown();
                    }
                }
            }
            drop(done);
        });
    }

    drop(listener);
    drop(stop_tx);
    drop(done_rx);
    tokio::time::timeout(drain, done_tx.closed()).await.is_ok()
}

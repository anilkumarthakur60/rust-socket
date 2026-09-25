use crate::{
    connection::RejectReason,
    error::{ApiResult, AppError},
    metrics,
    observability::ErrorKind,
    protocol::ChannelType,
    pubsub::{
        subscription_count,
        webhook::{self, WebhookEvent},
    },
    router::state::AppState,
};
use axum::{
    extract::{ConnectInfo, Path, State},
    http::{HeaderMap, StatusCode},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse, Response,
    },
};
use futures_util::Stream;
use rand::Rng;
use std::{
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio_stream::{
    wrappers::{errors::BroadcastStreamRecvError, BroadcastStream},
    StreamExt,
};

/// `GET /sse/{app_key}/{channel_name}` — Server-Sent Events fallback.
///
/// Only public channels are supported (no auth). Each connection gets a unique
/// socket_id so subscriber counts and exclusion logic are correct across
/// concurrent SSE connections. SSE streams count toward the same global,
/// per-app and per-IP connection caps as WebSockets. A stream ends on
/// shutdown, when a reload removes or disables the app, or when the client
/// falls `channel_capacity` messages behind (a WebSocket would get 4100);
/// EventSource then reconnects by itself.
pub async fn sse_handler(
    Path((app_key, channel_name)): Path<(String, String)>,
    State(state): State<Arc<AppState>>,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
) -> ApiResult<Response> {
    let Some(found) = state.apps.get_by_key(&app_key) else {
        return Err(AppError::AppNotFound(app_key));
    };
    // Take the drain signal before re-reading the app, as `ws_handler` does,
    // so a reload that removes or disables the app can't be missed.
    let app_drain = state.apps.drain_watch(&found.id);
    let app = match state.apps.get_by_id(&found.id) {
        Some(app) if app.enabled => app,
        Some(_) => return Err(AppError::AppDisabled(app_key)),
        None => return Err(AppError::AppNotFound(app_key)),
    };

    // SSE has no auth or sign-in, so private, presence and `#` channels are out.
    if ChannelType::from_name(&channel_name).requires_auth()
        || channel_name.starts_with('#')
        || !app.channel_allowed(&channel_name)
    {
        return Err(AppError::Unauthorized);
    }
    if !ChannelType::is_valid_name(&channel_name)
        || channel_name.len() > state.config.max_channel_name_length
    {
        return Err(AppError::InvalidChannelName(channel_name));
    }

    if *state.shutdown.borrow() {
        metrics::CONNECTIONS_SHED
            .with_label_values(&["shutting_down"])
            .inc();
        return Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            [("retry-after", "1")],
            "server shutting down",
        )
            .into_response());
    }

    let remote_ip = state.trusted_proxies.client_ip(remote.ip(), &headers);
    if let Err(reason) =
        state
            .connections
            .try_register(&app.id, app.max_connections, Some(remote_ip))
    {
        // Same metrics as the WebSocket path in `connection::run`.
        match reason {
            RejectReason::AppLimit => metrics::CONNECTIONS_REJECTED
                .with_label_values(&[&app.id])
                .inc(),
            RejectReason::GlobalLimit => metrics::CONNECTIONS_SHED
                .with_label_values(&["global_cap"])
                .inc(),
            RejectReason::PerIpLimit => metrics::CONNECTIONS_SHED
                .with_label_values(&["per_ip_cap"])
                .inc(),
        }
        return Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            [("retry-after", "5")],
            "connection limit reached",
        )
            .into_response());
    }

    let socket_id = {
        let mut rng = rand::thread_rng();
        format!("sse-{}.{}", rng.gen::<u32>(), rng.gen::<u32>())
    };

    let sub = state
        .channels
        .subscribe(&app.id, &channel_name, &socket_id, None);
    if app.subscription_count && subscription_count::counted(&channel_name) {
        state.channels.mark_count_changed(&app.id, &channel_name);
    }
    if sub.occupied {
        webhook::dispatch(
            &app,
            &state.webhook_tx,
            &state.recorder,
            WebhookEvent::new("channel_occupied", &channel_name),
            Some(&socket_id),
        );
    }
    let rx = sub.rx;

    let guard = SseCleanup {
        state: state.clone(),
        remote_ip,
        app_id: app.id.clone(),
        channel_name: channel_name.clone(),
        socket_id: socket_id.clone(),
    };

    // Cache channels: start with the last event, if any.
    let cached = ChannelType::is_cache(&channel_name)
        .then(|| state.channels.cached(&app.id, &channel_name))
        .flatten()
        .map(|frame| Ok(Event::default().data(frame.as_str())));
    let recorder = state.recorder.clone();
    let app_id = app.id.clone();
    let live = BroadcastStream::new(rx).map_while(move |result| match result {
        Ok(msg) => Some(Ok::<_, std::convert::Infallible>(
            Event::default().data(msg.payload.as_str()),
        )),
        // Same policy as WebSockets: a client that falls `channel_capacity`
        // messages behind is disconnected rather than silently skipping
        // them. EventSource reconnects by itself.
        Err(BroadcastStreamRecvError::Lagged(missed)) => {
            metrics::MESSAGES_DROPPED
                .with_label_values(&[&app_id])
                .inc_by(missed);
            metrics::SLOW_CLIENT_DISCONNECTS
                .with_label_values(&[&app_id])
                .inc();
            recorder.record_error(
                ErrorKind::MessageDropped,
                &app_id,
                format!("slow SSE client disconnected after missing {missed} message(s)"),
                Some(&channel_name),
                Some(&socket_id),
            );
            None
        }
    });

    // End the stream on shutdown, or when a reload removes or disables the
    // app. An endless response would also hold up graceful shutdown, which
    // waits for in-flight HTTP responses to finish.
    let mut shutdown = state.shutdown.clone();
    let stop = async move {
        let drained = async {
            match app_drain {
                Some(mut rx) => drop(rx.wait_for(|drained| *drained).await),
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = shutdown.wait_for(|stopping| *stopping) => {}
            _ = drained => {}
        }
    };
    let inner =
        futures_util::StreamExt::take_until(tokio_stream::iter(cached).chain(live), Box::pin(stop));

    Ok(Sse::new(GuardedStream {
        inner,
        _guard: guard,
    })
    .keep_alive(KeepAlive::default())
    .into_response())
}

// ── SSE cleanup guard ─────────────────────────────────────────────────────────

/// Unsubscribes and releases the connection slot when the SSE connection is
/// dropped, keeping `subscriber_count` and the connection caps accurate, and
/// fires `channel_vacated` if this was the last subscriber.
struct SseCleanup {
    state: Arc<AppState>,
    remote_ip: IpAddr,
    app_id: String,
    channel_name: String,
    socket_id: String,
}

impl Drop for SseCleanup {
    fn drop(&mut self) {
        let outcome =
            self.state
                .channels
                .unsubscribe(&self.app_id, &self.channel_name, &self.socket_id);
        self.state
            .connections
            .unregister(&self.app_id, Some(self.remote_ip));
        let Some(app) = self.state.apps.get_by_id(&self.app_id) else {
            return;
        };
        if app.subscription_count && subscription_count::counted(&self.channel_name) {
            self.state
                .channels
                .mark_count_changed(&self.app_id, &self.channel_name);
        }
        if outcome.vacant {
            webhook::dispatch(
                &app,
                &self.state.webhook_tx,
                &self.state.recorder,
                WebhookEvent::new("channel_vacated", &self.channel_name),
                Some(&self.socket_id),
            );
        }
    }
}

/// Wraps a stream and keeps a `SseCleanup` guard alive for the stream's
/// entire lifetime.
struct GuardedStream<S> {
    inner: S,
    _guard: SseCleanup,
}

impl<S: Unpin> Unpin for GuardedStream<S> {}

impl<S: Stream + Unpin> Stream for GuardedStream<S> {
    type Item = S::Item;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

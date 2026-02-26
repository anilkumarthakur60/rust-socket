use crate::{
    channel::ChannelManager,
    error::{ApiResult, AppError},
    protocol::ChannelType,
    router::state::AppState,
};
use axum::{
    extract::{Path, State},
    response::{
        sse::{Event, KeepAlive, Sse},
        IntoResponse,
    },
};
use futures_util::Stream;
use rand::Rng;
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio_stream::{wrappers::BroadcastStream, StreamExt};

/// `GET /sse/{app_key}/{channel_name}` — Server-Sent Events fallback.
///
/// Only public channels are supported (no auth). Each connection gets a unique
/// socket_id so subscriber counts and exclusion logic are correct across
/// concurrent SSE connections.
pub async fn sse_handler(
    Path((app_key, channel_name)): Path<(String, String)>,
    State(state): State<Arc<AppState>>,
) -> ApiResult<impl IntoResponse> {
    let app = state
        .apps
        .get_by_key(&app_key)
        .filter(|a| a.enabled)
        .ok_or_else(|| AppError::AppNotFound(app_key))?;

    if ChannelType::from_name(&channel_name).requires_auth() {
        return Err(AppError::Unauthorized);
    }

    let socket_id = {
        let mut rng = rand::thread_rng();
        format!("sse-{}.{}", rng.gen::<u32>(), rng.gen::<u32>())
    };

    let rx = state
        .channels
        .subscribe(&app.id, &channel_name, &socket_id, None);

    let guard = SseCleanup {
        channel_manager: state.channels.clone(),
        app_id: app.id.clone(),
        channel_name: channel_name.clone(),
        socket_id,
    };

    let inner = BroadcastStream::new(rx).filter_map(|result| match result {
        Ok(msg) => Some(Ok::<_, std::convert::Infallible>(
            Event::default().data(msg.payload.as_ref()),
        )),
        Err(_) => None, // lagged — drop and continue
    });

    Ok(Sse::new(GuardedStream {
        inner,
        _guard: guard,
    })
    .keep_alive(KeepAlive::default()))
}

// ── SSE cleanup guard ─────────────────────────────────────────────────────────

/// Calls `channel_manager.unsubscribe` when the SSE connection is dropped,
/// keeping `subscriber_count` accurate.
struct SseCleanup {
    channel_manager: Arc<ChannelManager>,
    app_id: String,
    channel_name: String,
    socket_id: String,
}

impl Drop for SseCleanup {
    fn drop(&mut self) {
        let _ = self
            .channel_manager
            .unsubscribe(&self.app_id, &self.channel_name, &self.socket_id);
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

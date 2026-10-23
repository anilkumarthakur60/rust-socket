//! Per-connection writer task.
//!
//! One task per socket owns the WebSocket sink and reads, directly:
//! - its [`Inbox`]: the connection's own frames (replies, errors,
//!   subscription results), subscription changes and a close code (user
//!   termination, app removed),
//! - every channel it is subscribed to (broadcast receivers).
//!
//! Reading channel broadcasts here, rather than through a relay task per
//! subscription, makes each delivery a single task wake-up.

use crate::{
    metrics,
    observability::{ErrorKind, Recorder},
    protocol::{ChannelMessage, Frame},
};
use axum::extract::ws::{CloseFrame, Message, WebSocket};
use futures_util::{stream::SplitSink, FutureExt, SinkExt, StreamExt};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use tokio::{
    sync::{broadcast, Notify},
    task::JoinHandle,
    time::{interval, timeout, Duration},
};
use tokio_stream::{
    wrappers::{errors::BroadcastStreamRecvError, BroadcastStream},
    StreamMap,
};
use tracing::{debug, info};

const HEARTBEAT_SECS: u64 = 60;
pub const WRITE_TIMEOUT_SECS: u64 = 10;
/// Max extra ready frames written before a flush.
const WRITE_BATCH: usize = 64;

/// Shared heartbeat ping frame.
static PING_FRAME: Frame = Frame::from_static(r#"{"event":"pusher:ping"}"#);

/// Why the server is closing a connection. Sent as the WebSocket close code;
/// pusher-js treats 4000-4999 close codes like Pusher error codes
/// (4000-4099: don't reconnect, 4100-4199: reconnect with backoff,
/// 4200-4299: reconnect now).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloseReason {
    pub code: u16,
    pub reason: &'static str,
}

impl CloseReason {
    /// The client fell more than a channel buffer behind.
    pub const SLOW_CLIENT: Self = Self {
        code: 4100,
        reason: "Client too slow, reconnect",
    };
    /// `pusher:signin` failed.
    pub const UNAUTHORIZED: Self = Self {
        code: 4009,
        reason: "Invalid user authentication",
    };
    /// The app's backend terminated this user's connections.
    pub const TERMINATED: Self = Self {
        code: 4009,
        reason: "Connection terminated by the application",
    };
    /// No app has this key, or a reload removed it.
    pub const APP_NOT_FOUND: Self = Self {
        code: 4001,
        reason: "Application does not exist",
    };
    /// The app has `enabled: false`.
    pub const APP_DISABLED: Self = Self {
        code: 4003,
        reason: "Application disabled",
    };
    /// The app is at its `max_connections`.
    pub const APP_OVER_QUOTA: Self = Self {
        code: 4004,
        reason: "Connection limit exceeded",
    };
    /// The client's IP is at `max_connections_per_ip`.
    pub const IP_OVER_QUOTA: Self = Self {
        code: 4100,
        reason: "Too many connections from this IP, retry later",
    };
    /// The server is at `max_total_connections`.
    pub const SERVER_OVER_CAPACITY: Self = Self {
        code: 4100,
        reason: "Server over capacity, retry later",
    };
}

/// Subscription changes from the connection actor.
#[derive(Debug)]
enum SubCmd {
    Subscribe(String, broadcast::Receiver<ChannelMessage>),
    Unsubscribe(String),
}

/// Everything the writer is told besides channel broadcasts: the socket's
/// own frames (replies, errors, events for this socket alone), subscription
/// changes and a close code. Lists behind a `Notify` rather than channels: a
/// tokio channel allocates its state and first block of slots up front
/// (~2 KB for a frame queue, ~0.5 KB for a `watch`), which every idle socket
/// would hold for the few messages it gets.
#[derive(Debug)]
pub struct Inbox {
    state: std::sync::Mutex<InboxState>,
    /// Wakes the writer. One sent while it isn't waiting is kept as a
    /// permit, so none is missed.
    wake: Notify,
    /// Wakes a sender waiting for room in the frame queue.
    room: Notify,
    /// Most frames queued at once (`client_message_buffer`).
    capacity: usize,
}

#[derive(Debug, Default)]
struct InboxState {
    frames: Vec<Frame>,
    subs: Vec<SubCmd>,
    close: Option<CloseReason>,
    /// The actor is done: write what is queued, then close.
    finished: bool,
    /// The writer has stopped: nothing more is queued.
    gone: bool,
}

/// What the writer takes from its inbox in one go.
struct Taken {
    frames: Vec<Frame>,
    subs: Vec<SubCmd>,
    close: Option<CloseReason>,
    finished: bool,
}

impl Inbox {
    pub fn new(capacity: usize) -> Self {
        Self {
            state: Default::default(),
            wake: Notify::new(),
            room: Notify::new(),
            capacity: capacity.max(1),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, InboxState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Queue `frame`, waiting while the queue is full. `false` if the
    /// writer has stopped.
    pub async fn send(&self, frame: Frame) -> bool {
        loop {
            let room = self.room.notified();
            tokio::pin!(room);
            {
                let mut state = self.lock();
                if state.gone {
                    return false;
                }
                if state.frames.len() < self.capacity {
                    state.frames.push(frame);
                    drop(state);
                    self.wake.notify_one();
                    return true;
                }
                // Registered before the lock is released, so the writer
                // emptying the queue in between still wakes us.
                room.as_mut().enable();
            }
            room.await;
        }
    }

    /// Queue `frame` without waiting; `false` if the socket is closing or
    /// not keeping up.
    pub fn try_send(&self, frame: Frame) -> bool {
        let mut state = self.lock();
        if state.gone || state.finished || state.frames.len() >= self.capacity {
            return false;
        }
        state.frames.push(frame);
        drop(state);
        self.wake.notify_one();
        true
    }

    /// Start delivering a channel's broadcasts to this socket.
    pub fn subscribe(&self, channel: String, rx: broadcast::Receiver<ChannelMessage>) {
        self.command(SubCmd::Subscribe(channel, rx));
    }

    pub fn unsubscribe(&self, channel: String) {
        self.command(SubCmd::Unsubscribe(channel));
    }

    fn command(&self, cmd: SubCmd) {
        let mut state = self.lock();
        if state.gone {
            return;
        }
        state.subs.push(cmd);
        drop(state);
        self.wake.notify_one();
    }

    /// Close the socket with a Pusher close code, after the frames already
    /// queued (e.g. the `pusher:error` explaining it).
    pub fn close(&self, reason: CloseReason) {
        self.lock().close = Some(reason);
        self.wake.notify_one();
    }

    fn finish(&self) {
        self.lock().finished = true;
        self.wake.notify_one();
    }

    fn take(&self) -> Taken {
        let mut state = self.lock();
        let taken = Taken {
            frames: std::mem::take(&mut state.frames),
            subs: std::mem::take(&mut state.subs),
            close: state.close,
            finished: state.finished,
        };
        drop(state);
        if !taken.frames.is_empty() {
            self.room.notify_waiters();
        }
        taken
    }

    /// The writer is stopping: refuse new frames, let a waiting sender
    /// return, and hand back what is still queued.
    fn shut(&self) -> Vec<Frame> {
        let mut state = self.lock();
        state.gone = true;
        let frames = std::mem::take(&mut state.frames);
        state.subs.clear();
        drop(state);
        self.room.notify_waiters();
        frames
    }
}

/// The connection actor's handle on its writer's inbox. Dropping it
/// (however the actor ends) tells the writer to write what is queued and
/// close the socket.
#[derive(Debug)]
pub struct Outbox(Arc<Inbox>);

impl Outbox {
    pub fn new(capacity: usize) -> Self {
        Self(Arc::new(Inbox::new(capacity)))
    }

    /// The shared inbox, for the writer and the connection registry.
    pub fn inbox(&self) -> Arc<Inbox> {
        self.0.clone()
    }
}

impl std::ops::Deref for Outbox {
    type Target = Inbox;

    fn deref(&self) -> &Inbox {
        &self.0
    }
}

impl Drop for Outbox {
    fn drop(&mut self) {
        self.0.finish();
    }
}

pub struct WriterConfig {
    pub app_id: String,
    pub socket_id: Arc<str>,
    pub last_activity: Arc<AtomicU64>,
    pub stale_secs: u64,
    /// Slow-client disconnects are logged here (`message_dropped`), which
    /// also feeds the app's health status on the dashboard.
    pub recorder: Arc<Recorder>,
}

pub fn spawn_writer(
    mut sink: SplitSink<WebSocket, Message>,
    inbox: Arc<Inbox>,
    cfg: WriterConfig,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut channels: StreamMap<String, BroadcastStream<ChannelMessage>> = StreamMap::new();
        let mut hb = interval(Duration::from_secs(HEARTBEAT_SECS));
        // After a long stall, send one ping, not a burst of missed ones.
        hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        hb.tick().await; // discard the immediate first tick
        let mut close_with: Option<CloseReason> = None;
        // Frames queued with the close code, written before it.
        let mut unsent: Vec<Frame> = Vec::new();
        // Channel the client fell behind on, and how many messages it missed.
        let mut lagged: Option<(String, u64)> = None;

        loop {
            tokio::select! {
                biased;

                _ = inbox.wake.notified() => {
                    let Taken { frames, subs, close, finished } = inbox.take();
                    if let Some(reason) = close {
                        close_with = Some(reason);
                        unsent = frames;
                        break;
                    }
                    for cmd in subs {
                        match cmd {
                            SubCmd::Subscribe(ch, rx) => {
                                channels.insert(ch, BroadcastStream::new(rx));
                            }
                            SubCmd::Unsubscribe(ch) => {
                                channels.remove(&ch);
                            }
                        }
                    }
                    if !write_frames(&mut sink, frames).await || finished {
                        break;
                    }
                },

                Some((ch, item)) = channels.next(), if !channels.is_empty() => {
                    let first = match deliverable(item, &cfg) {
                        Ok(Some(m)) => m,
                        Ok(None) => continue,
                        Err(missed) => {
                            lagged = Some((ch, missed));
                            close_with = Some(CloseReason::SLOW_CLIENT);
                            break;
                        }
                    };
                    let ok = write_batch(&mut sink, first, || loop {
                        let (ch, item) = channels.next().now_or_never().flatten()?;
                        match deliverable(item, &cfg) {
                            Ok(Some(m)) => return Some(m),
                            Ok(None) => continue,
                            Err(missed) => {
                                lagged = Some((ch, missed));
                                return None;
                            }
                        }
                    })
                    .await;
                    if lagged.is_some() {
                        close_with = Some(CloseReason::SLOW_CLIENT);
                        break;
                    }
                    if !ok { break; }
                },

                _ = hb.tick() => {
                    let idle = unix_secs().saturating_sub(cfg.last_activity.load(Ordering::Relaxed));
                    if idle > cfg.stale_secs {
                        debug!("stale connection — closing");
                        break;
                    }
                    let ok = write_batch(&mut sink, Message::Text(PING_FRAME.clone()), || None).await;
                    if !ok { break; }
                }
            }
        }

        unsent.extend(inbox.shut());
        match close_with {
            Some(reason) => {
                if let Some((channel, missed)) = &lagged {
                    metrics::SLOW_CLIENT_DISCONNECTS
                        .with_label_values(&[&cfg.app_id])
                        .inc();
                    info!(
                        "disconnecting slow client socket={} app={} channel={channel} missed={missed}",
                        cfg.socket_id, cfg.app_id
                    );
                    cfg.recorder.record_error(
                        ErrorKind::MessageDropped,
                        &cfg.app_id,
                        format!(
                            "slow client disconnected (4100) after missing {missed} message(s)"
                        ),
                        Some(channel),
                        Some(&cfg.socket_id),
                    );
                }
                // Deliver frames the actor already queued (e.g. the
                // pusher:error explaining the close) before the close code.
                let _ = write_frames(&mut sink, unsent).await;
                let frame = Message::Close(Some(CloseFrame {
                    code: reason.code,
                    reason: reason.reason.into(),
                }));
                let _ = timeout(Duration::from_secs(WRITE_TIMEOUT_SECS), sink.send(frame)).await;
            }
            None => {
                let _ = timeout(Duration::from_secs(WRITE_TIMEOUT_SECS), sink.close()).await;
            }
        }
    })
}

/// A broadcast item as a frame to write: `Ok(None)` for one this socket must
/// skip (its own client event), `Err(missed)` when the socket has lagged.
fn deliverable(
    item: Result<ChannelMessage, BroadcastStreamRecvError>,
    cfg: &WriterConfig,
) -> Result<Option<Message>, u64> {
    match item {
        Ok(msg) => {
            if msg
                .exclude_socket_id
                .as_deref()
                .is_some_and(|e| e == cfg.socket_id.as_ref())
            {
                return Ok(None);
            }
            Ok(Some(Message::Text(msg.payload)))
        }
        Err(BroadcastStreamRecvError::Lagged(n)) => {
            metrics::MESSAGES_DROPPED
                .with_label_values(&[&cfg.app_id])
                .inc_by(n);
            Err(n)
        }
    }
}

/// Write the socket's own frames, flushing once per `write_batch`. Returns
/// `false` if the socket failed or timed out.
async fn write_frames(sink: &mut SplitSink<WebSocket, Message>, frames: Vec<Frame>) -> bool {
    let mut frames = frames.into_iter().map(Message::Text);
    while let Some(first) = frames.next() {
        if !write_batch(sink, first, || frames.next()).await {
            return false;
        }
    }
    true
}

/// Write `first` plus up to `WRITE_BATCH` more ready frames from `more`, then
/// flush once. Returns `false` if the socket failed or timed out.
async fn write_batch(
    sink: &mut SplitSink<WebSocket, Message>,
    first: Message,
    mut more: impl FnMut() -> Option<Message>,
) -> bool {
    let r = timeout(Duration::from_secs(WRITE_TIMEOUT_SECS), async {
        sink.feed(first).await?;
        for _ in 0..WRITE_BATCH {
            match more() {
                Some(m) => sink.feed(m).await?,
                None => break,
            }
        }
        sink.flush().await
    })
    .await;
    matches!(r, Ok(Ok(())))
}

pub fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(s: &'static str) -> Frame {
        Frame::from_static(s)
    }

    /// A lost wakeup fails the test instead of hanging it.
    async fn within_1s<T>(f: impl std::future::Future<Output = T>) -> T {
        timeout(Duration::from_secs(1), f).await.expect("not woken")
    }

    #[tokio::test]
    async fn send_waits_for_room_until_the_writer_takes() {
        let inbox = Arc::new(Inbox::new(2));
        assert!(inbox.send(frame("a")).await);
        assert!(inbox.send(frame("b")).await);
        assert!(!inbox.try_send(frame("x")), "full");

        let sender = {
            let inbox = inbox.clone();
            tokio::spawn(async move { inbox.send(frame("c")).await })
        };
        tokio::task::yield_now().await;
        assert!(!sender.is_finished(), "waits while the queue is full");

        let taken = inbox.take();
        assert_eq!(taken.frames, [frame("a"), frame("b")]);
        assert!(
            within_1s(sender).await.unwrap(),
            "room again once the writer took the queue"
        );
        assert_eq!(inbox.take().frames, [frame("c")]);
    }

    #[tokio::test]
    async fn a_stopped_writer_releases_a_waiting_sender() {
        let inbox = Arc::new(Inbox::new(1));
        assert!(inbox.send(frame("a")).await);
        let sender = {
            let inbox = inbox.clone();
            tokio::spawn(async move { inbox.send(frame("b")).await })
        };
        tokio::task::yield_now().await;
        assert_eq!(inbox.shut(), [frame("a")]);
        assert!(!within_1s(sender).await.unwrap(), "refused, not stuck");
        assert!(!inbox.send(frame("c")).await);
        assert!(!inbox.try_send(frame("d")));
    }

    #[tokio::test]
    async fn dropping_the_outbox_finishes_after_what_is_queued() {
        let out = Outbox::new(4);
        let inbox = out.inbox();
        assert!(out.send(frame("last words")).await);
        drop(out);
        assert!(!inbox.try_send(frame("late")), "nothing after finish");
        // The writer is woken, and gets the queued frame with `finished`.
        within_1s(inbox.wake.notified()).await;
        let taken = inbox.take();
        assert!(taken.finished);
        assert_eq!(taken.frames, [frame("last words")]);
    }

    #[tokio::test]
    async fn close_and_subscription_changes_wake_the_writer() {
        let inbox = Inbox::new(4);
        let (tx, rx) = broadcast::channel(1);
        inbox.subscribe("ch".into(), rx);
        inbox.unsubscribe("ch".into());
        inbox.close(CloseReason::TERMINATED);
        within_1s(inbox.wake.notified()).await;
        let taken = inbox.take();
        assert_eq!(taken.close, Some(CloseReason::TERMINATED));
        assert!(matches!(
            taken.subs.as_slice(),
            [SubCmd::Subscribe(a, _), SubCmd::Unsubscribe(b)] if a == "ch" && b == "ch"
        ));
        drop(tx);
    }
}

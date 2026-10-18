//! Per-connection writer task.
//!
//! One task per socket owns the WebSocket sink and reads, directly:
//! - the connection's own frames (replies, errors, subscription results),
//! - every channel it is subscribed to (broadcast receivers),
//! - a close signal (slow client, user termination, shutdown).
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
    sync::{broadcast, mpsc, watch, Notify},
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
pub enum SubCmd {
    Subscribe(String, broadcast::Receiver<ChannelMessage>),
    Unsubscribe(String),
}

/// Subscription changes waiting for the writer. A list plus a `Notify`
/// rather than a channel: a channel allocates its first block of slots up
/// front (~1.5 KB) that every idle socket would hold for a command or two.
#[derive(Default)]
pub struct SubCmds {
    pending: std::sync::Mutex<Vec<SubCmd>>,
    notify: Notify,
}

impl SubCmds {
    pub fn send(&self, cmd: SubCmd) {
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(cmd);
        // Kept as a permit if the writer isn't waiting, so none is missed.
        self.notify.notify_one();
    }

    fn take(&self) -> Vec<SubCmd> {
        std::mem::take(&mut *self.pending.lock().unwrap_or_else(|e| e.into_inner()))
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
    mut frames: mpsc::Receiver<Frame>,
    subs: Arc<SubCmds>,
    mut close: watch::Receiver<Option<CloseReason>>,
    cfg: WriterConfig,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut channels: StreamMap<String, BroadcastStream<ChannelMessage>> = StreamMap::new();
        let mut hb = interval(Duration::from_secs(HEARTBEAT_SECS));
        // After a long stall, send one ping, not a burst of missed ones.
        hb.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        hb.tick().await; // discard the immediate first tick
        let mut close_with: Option<CloseReason> = None;
        // Channel the client fell behind on, and how many messages it missed.
        let mut lagged: Option<(String, u64)> = None;

        loop {
            tokio::select! {
                biased;

                changed = close.changed() => {
                    if changed.is_err() {
                        // Sender gone: the actor is finished.
                        break;
                    }
                    if let Some(reason) = *close.borrow() {
                        close_with = Some(reason);
                        break;
                    }
                }

                _ = subs.notify.notified() => {
                    for cmd in subs.take() {
                        match cmd {
                            SubCmd::Subscribe(ch, rx) => {
                                channels.insert(ch, BroadcastStream::new(rx));
                            }
                            SubCmd::Unsubscribe(ch) => {
                                channels.remove(&ch);
                            }
                        }
                    }
                },

                frame = frames.recv() => match frame {
                    None => break,
                    Some(f) => {
                        let ok = write_batch(&mut sink, Message::Text(f), || {
                            frames.try_recv().ok().map(Message::Text)
                        })
                        .await;
                        if !ok { break; }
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
                if let Ok(f) = frames.try_recv() {
                    let _ = write_batch(&mut sink, Message::Text(f), || {
                        frames.try_recv().ok().map(Message::Text)
                    })
                    .await;
                }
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

use crate::{metrics, protocol::ChannelMessage};
use std::sync::Arc;
use tokio::{
    sync::{broadcast, mpsc},
    task::JoinHandle,
};
use tracing::warn;

/// Spawn a lightweight task bridging a broadcast channel receiver to a
/// connection's personal mpsc sender.
///
/// `try_send` is used so a slow client never stalls the broadcast pipeline.
/// Dropped messages are counted in metrics.
pub fn spawn_bridge(
    mut rx: broadcast::Receiver<ChannelMessage>,
    tx: mpsc::Sender<Arc<str>>,
    my_socket_id: Arc<str>,
    app_id: String,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(msg) => {
                    // Client-event echo suppression.
                    if msg
                        .exclude_socket_id
                        .as_deref()
                        .is_some_and(|e| e == my_socket_id.as_ref())
                    {
                        continue;
                    }
                    match tx.try_send(msg.payload) {
                        Ok(()) => {}
                        Err(mpsc::error::TrySendError::Full(_)) => {
                            metrics::MESSAGES_DROPPED
                                .with_label_values(&[&app_id])
                                .inc();
                        }
                        Err(mpsc::error::TrySendError::Closed(_)) => break,
                    }
                }
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    metrics::MESSAGES_DROPPED
                        .with_label_values(&[&app_id])
                        .inc_by(n);
                    warn!("bridge lagged {n} msgs app={app_id} socket={my_socket_id}");
                }
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    })
}

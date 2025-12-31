/// Channel manager using `tokio::sync::broadcast` for O(1) fan-out.
///
/// Architecture
/// ────────────
/// Each channel holds a `broadcast::Sender<ChannelMessage>`.  When a
/// WebSocket connection subscribes, it calls `subscribe()` which returns a
/// `broadcast::Receiver<ChannelMessage>`.  The connection spawns a lightweight
/// "bridge task" that reads from the receiver and forwards payloads to its
/// personal bounded `mpsc` channel.  Dropping (aborting) the bridge task
/// automatically unregisters the receiver from the broadcast channel — no
/// explicit bookkeeping required at the channel level.
///
/// Subscriber count is tracked with an `AtomicUsize` so the channel can be
/// pruned when empty.

use crate::{
    metrics,
    protocol::{ChannelMessage, ChannelType, PresenceMember, ServerEvent},
};
use dashmap::DashMap;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tokio::sync::broadcast;
use tracing::debug;

pub struct Channel {
    pub tx: broadcast::Sender<ChannelMessage>,
    pub presence: DashMap<String, PresenceMember>,
    pub subscriber_count: AtomicUsize,
}

impl Channel {
    fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Channel {
            tx,
            presence: DashMap::new(),
            subscriber_count: AtomicUsize::new(0),
        }
    }
}

#[derive(Clone)]
pub struct ChannelManager {
    channels: Arc<DashMap<String, Arc<Channel>>>,
    capacity: usize,
}

impl ChannelManager {
    pub fn new(capacity: usize) -> Self {
        ChannelManager {
            channels: Arc::new(DashMap::new()),
            capacity,
        }
    }

    fn key(app_id: &str, channel_name: &str) -> String {
        format!("{app_id}\x00{channel_name}")
    }

    fn get_or_create(&self, app_id: &str, channel_name: &str) -> Arc<Channel> {
        let key = Self::key(app_id, channel_name);
        self.channels
            .entry(key)
            .or_insert_with(|| {
                metrics::CHANNELS_ACTIVE
                    .with_label_values(&[app_id])
                    .inc();
                Arc::new(Channel::new(self.capacity))
            })
            .clone()
    }

    pub fn get(&self, app_id: &str, channel_name: &str) -> Option<Arc<Channel>> {
        let key = Self::key(app_id, channel_name);
        self.channels.get(&key).map(|r| r.clone())
    }

    // ── Subscribe ─────────────────────────────────────────────────────────────

    /// Returns a `broadcast::Receiver` the caller uses to receive messages.
    /// If `presence_member` is provided, the member is stored and all current
    /// subscribers are notified via the broadcast channel.
    pub fn subscribe(
        &self,
        app_id: &str,
        channel_name: &str,
        socket_id: &str,
        presence_member: Option<PresenceMember>,
    ) -> broadcast::Receiver<ChannelMessage> {
        let ch = self.get_or_create(app_id, channel_name);
        ch.subscriber_count.fetch_add(1, Ordering::Relaxed);

        // For presence channels: store member info and notify others.
        if let Some(member) = presence_member {
            ch.presence.insert(socket_id.to_string(), member.clone());
            let event = ServerEvent::member_added(channel_name, &member.user_id, member.user_info);
            let msg = ChannelMessage::excluding(
                event.to_arc_str(),
                Arc::from(socket_id),
            );
            let _ = ch.tx.send(msg);
        }

        debug!("socket {socket_id} subscribed to {app_id}/{channel_name}");
        ch.tx.subscribe()
    }

    // ── Unsubscribe ───────────────────────────────────────────────────────────

    pub fn unsubscribe(&self, app_id: &str, channel_name: &str, socket_id: &str) {
        let key = Self::key(app_id, channel_name);
        let should_remove = if let Some(ch) = self.channels.get(&key) {
            // Send member_removed to remaining subscribers before decrementing.
            if let Some((_, member)) = ch.presence.remove(socket_id) {
                let event = ServerEvent::member_removed(channel_name, &member.user_id);
                let _ = ch.tx.send(ChannelMessage::new(event.to_arc_str()));
            }

            let prev = ch.subscriber_count.fetch_sub(1, Ordering::AcqRel);
            debug!(
                "socket {socket_id} unsubscribed from {app_id}/{channel_name}, remaining={}",
                prev.saturating_sub(1)
            );
            prev <= 1
        } else {
            false
        };

        if should_remove {
            self.channels.remove(&key);
            metrics::CHANNELS_ACTIVE
                .with_label_values(&[app_id])
                .dec();
            debug!("channel {app_id}/{channel_name} removed (empty)");
        }
    }

    // ── Publish ───────────────────────────────────────────────────────────────

    /// Broadcast a pre-built `ChannelMessage` to all subscribers.
    /// Returns the number of receivers that were live at send time.
    pub fn publish(
        &self,
        app_id: &str,
        channel_name: &str,
        msg: ChannelMessage,
    ) -> usize {
        if let Some(ch) = self.get(app_id, channel_name) {
            match ch.tx.send(msg) {
                Ok(n) => {
                    metrics::MESSAGES_DELIVERED
                        .with_label_values(&[app_id])
                        .inc_by(n as u64);
                    return n;
                }
                Err(_) => {} // No active receivers — channel is empty
            }
        }
        0
    }

    /// Convenience wrapper: build a `ChannelMessage` from a raw JSON string and
    /// optional exclude socket_id, then publish.
    pub fn publish_raw(
        &self,
        app_id: &str,
        channel_name: &str,
        payload: Arc<str>,
        exclude_socket_id: Option<&str>,
    ) -> usize {
        let msg = match exclude_socket_id {
            Some(sid) => ChannelMessage::excluding(payload, Arc::from(sid)),
            None => ChannelMessage::new(payload),
        };
        self.publish(app_id, channel_name, msg)
    }

    // ── Introspection ─────────────────────────────────────────────────────────

    pub fn channel_info(&self, app_id: &str, channel_name: &str) -> ChannelInfo {
        match self.get(app_id, channel_name) {
            None => ChannelInfo { occupied: false, subscriber_count: 0, presence: None },
            Some(ch) => {
                let is_presence = ChannelType::from_name(channel_name) == ChannelType::Presence;
                let presence = is_presence.then(|| {
                    ch.presence.iter().map(|r| r.value().clone()).collect::<Vec<_>>()
                });
                ChannelInfo {
                    occupied: true,
                    subscriber_count: ch.subscriber_count.load(Ordering::Relaxed),
                    presence,
                }
            }
        }
    }

    pub fn app_channels(&self, app_id: &str) -> Vec<String> {
        let prefix = format!("{app_id}\x00");
        self.channels
            .iter()
            .filter(|r| r.key().starts_with(&prefix))
            .map(|r| r.key()[prefix.len()..].to_string())
            .collect()
    }

}

#[derive(Debug)]
pub struct ChannelInfo {
    pub occupied: bool,
    pub subscriber_count: usize,
    pub presence: Option<Vec<PresenceMember>>,
}

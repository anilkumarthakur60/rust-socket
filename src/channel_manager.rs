/// Channel pub/sub with explicit DashMap sharding for 1M-scale deployments.
///
/// Key tuning
/// ──────────
/// • `DashMap::with_shard_amount(1024)` — 1 024 independent RwLock shards
///   instead of the DashMap default (num_cpus × 4).  At 1M connections each
///   lookup touches at most one shard; contention probability ≈ 1/1024.
/// • Each channel owns a `broadcast::Sender<ChannelMessage>` with a bounded
///   ring buffer (`channel_capacity`, default 128).  Messages are `Arc<str>` —
///   cloning just increments an atomic counter.
/// • Subscriber count is an `AtomicUsize`; channel cleanup is O(1).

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
            // Presence map also gets many shards to avoid inner-map contention
            // when many presence subscribers join concurrently.
            presence: DashMap::with_shard_amount(64),
            subscriber_count: AtomicUsize::new(0),
        }
    }
}

#[derive(Clone)]
pub struct ChannelManager {
    /// Null-byte separator guarantees no collision between app_id and channel_name.
    channels: Arc<DashMap<String, Arc<Channel>>>,
    capacity: usize,
}

impl ChannelManager {
    pub fn new(capacity: usize) -> Self {
        ChannelManager {
            channels: Arc::new(
                DashMap::with_shard_amount(1024), // 1 024 shards — key for low contention
            ),
            capacity,
        }
    }

    #[inline]
    fn key(app_id: &str, channel_name: &str) -> String {
        // Use a null byte as separator — valid app IDs / channel names never contain \0.
        format!("{app_id}\x00{channel_name}")
    }

    fn get_or_create(&self, app_id: &str, channel_name: &str) -> Arc<Channel> {
        let key = Self::key(app_id, channel_name);
        self.channels
            .entry(key)
            .or_insert_with(|| {
                metrics::CHANNELS_ACTIVE.with_label_values(&[app_id]).inc();
                Arc::new(Channel::new(self.capacity))
            })
            .clone()
    }

    pub fn get(&self, app_id: &str, channel_name: &str) -> Option<Arc<Channel>> {
        let key = Self::key(app_id, channel_name);
        self.channels.get(&key).map(|r| r.clone())
    }

    // ── Subscribe ─────────────────────────────────────────────────────────────

    pub fn subscribe(
        &self,
        app_id: &str,
        channel_name: &str,
        socket_id: &str,
        presence_member: Option<PresenceMember>,
    ) -> broadcast::Receiver<ChannelMessage> {
        let ch = self.get_or_create(app_id, channel_name);
        ch.subscriber_count.fetch_add(1, Ordering::Relaxed);

        if let Some(member) = presence_member {
            ch.presence.insert(socket_id.to_string(), member.clone());
            let event = ServerEvent::member_added(channel_name, &member.user_id, member.user_info);
            // Notify all *other* subscribers of the new member.
            let _ = ch.tx.send(ChannelMessage::excluding(
                event.to_arc_str(),
                Arc::from(socket_id),
            ));
        }

        debug!("subscribed socket={socket_id} channel={app_id}/{channel_name}");
        ch.tx.subscribe()
    }

    // ── Unsubscribe ───────────────────────────────────────────────────────────

    pub fn unsubscribe(&self, app_id: &str, channel_name: &str, socket_id: &str) {
        let key = Self::key(app_id, channel_name);
        let should_drop = if let Some(ch) = self.channels.get(&key) {
            // Fire member_removed BEFORE decrementing count so remaining
            // subscribers still receive it through their bridge tasks.
            if let Some((_, member)) = ch.presence.remove(socket_id) {
                let evt = ServerEvent::member_removed(channel_name, &member.user_id);
                let _ = ch.tx.send(ChannelMessage::new(evt.to_arc_str()));
            }
            let prev = ch.subscriber_count.fetch_sub(1, Ordering::AcqRel);
            debug!("unsubscribed socket={socket_id} channel={app_id}/{channel_name} remaining={}", prev.saturating_sub(1));
            prev <= 1
        } else {
            false
        };

        if should_drop {
            self.channels.remove(&key);
            metrics::CHANNELS_ACTIVE.with_label_values(&[app_id]).dec();
        }
    }

    // ── Publish ───────────────────────────────────────────────────────────────

    pub fn publish(&self, app_id: &str, channel_name: &str, msg: ChannelMessage) -> usize {
        if let Some(ch) = self.get(app_id, channel_name) {
            match ch.tx.send(msg) {
                Ok(n) => {
                    metrics::MESSAGES_DELIVERED.with_label_values(&[app_id]).inc_by(n as u64);
                    return n;
                }
                Err(_) => {} // No active receivers — channel is empty
            }
        }
        0
    }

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

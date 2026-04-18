use crate::{
    metrics,
    protocol::{ChannelMessage, ChannelType, Frame, PresenceMember, ServerEvent},
};
use dashmap::DashMap;
use std::sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
};
use tokio::{
    sync::broadcast,
    time::{Duration, Instant},
};
use tracing::debug;

// ── Channel ───────────────────────────────────────────────────────────────────

pub struct Channel {
    pub tx: broadcast::Sender<ChannelMessage>,
    pub presence: DashMap<String, PresenceMember>,
    pub subscriber_count: AtomicUsize,
    /// Cumulative count of messages published to this channel since it was
    /// created. Used by the dashboard's "top channels" widget to rank by
    /// activity rather than subscriber count.
    pub messages_published: AtomicU64,
}

impl Channel {
    fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self {
            tx,
            // 64 shards on the inner map avoids contention when many
            // presence subscribers join the same channel concurrently.
            presence: DashMap::with_shard_amount(64),
            subscriber_count: AtomicUsize::new(0),
            messages_published: AtomicU64::new(0),
        }
    }
}

// ── ChannelManager ────────────────────────────────────────────────────────────

/// How long a cache channel remembers its last event (same as Pusher).
pub const CACHE_TTL: Duration = Duration::from_secs(30 * 60);

#[derive(Clone)]
pub struct ChannelManager {
    /// 1 024 independent RwLock shards keep contention probability ≈ 1/1024
    /// across 1 M concurrent subscribers.
    channels: Arc<DashMap<String, Arc<Channel>>>,
    capacity: usize,
    /// Last event per cache channel, kept even while nobody is subscribed.
    cache: Arc<DashMap<String, (Frame, Instant)>>,
}

impl ChannelManager {
    pub fn new(capacity: usize) -> Self {
        Self {
            channels: Arc::new(DashMap::with_shard_amount(1024)),
            capacity,
            cache: Arc::new(DashMap::new()),
        }
    }

    /// Composite key with a null-byte separator — valid names never contain `\0`.
    #[inline]
    fn key(app_id: &str, channel: &str) -> String {
        format!("{app_id}\x00{channel}")
    }

    fn get_or_create(&self, app_id: &str, channel: &str) -> Arc<Channel> {
        self.channels
            .entry(Self::key(app_id, channel))
            .or_insert_with(|| {
                metrics::CHANNELS_ACTIVE.with_label_values(&[app_id]).inc();
                Arc::new(Channel::new(self.capacity))
            })
            .clone()
    }

    pub fn get(&self, app_id: &str, channel: &str) -> Option<Arc<Channel>> {
        self.channels
            .get(&Self::key(app_id, channel))
            .map(|r| r.clone())
    }

    // ── Subscribe ─────────────────────────────────────────────────────────────

    /// Subscribe a socket. Returns the receiver and, for presence channels,
    /// the `user_id` if this is that user's first socket in the channel
    /// (Pusher only announces `member_added` once per user, not per tab).
    pub fn subscribe(
        &self,
        app_id: &str,
        channel: &str,
        socket_id: &str,
        presence_member: Option<PresenceMember>,
    ) -> (broadcast::Receiver<ChannelMessage>, Option<String>) {
        let ch = self.get_or_create(app_id, channel);
        ch.subscriber_count.fetch_add(1, Ordering::Relaxed);

        let mut member_added = None;
        if let Some(member) = presence_member {
            let is_new_user = !ch.presence.iter().any(|m| m.user_id == member.user_id);
            ch.presence.insert(socket_id.to_string(), member.clone());
            if is_new_user {
                let event = ServerEvent::member_added(channel, &member.user_id, member.user_info);
                let _ = ch.tx.send(ChannelMessage::excluding(
                    event.to_frame(),
                    Arc::from(socket_id),
                ));
                member_added = Some(member.user_id);
            }
        }

        debug!("subscribed socket={socket_id} channel={app_id}/{channel}");
        (ch.tx.subscribe(), member_added)
    }

    // ── Unsubscribe ───────────────────────────────────────────────────────────

    /// Unsubscribe a socket from a channel. Reports whether the channel is now
    /// vacant and which presence user left (if it was their last socket), so
    /// callers can fire `channel_vacated` / `member_removed` webhooks without
    /// coupling the manager to the webhook system.
    pub fn unsubscribe(&self, app_id: &str, channel: &str, socket_id: &str) -> Unsubscribed {
        let key = Self::key(app_id, channel);
        let mut member_removed = None;
        let should_drop = if let Some(ch) = self.channels.get(&key) {
            // Fire member_removed BEFORE decrementing so remaining subscribers
            // still receive the event through their bridge tasks. Only when
            // the user has no other socket left in the channel.
            if let Some((_, member)) = ch.presence.remove(socket_id) {
                if !ch.presence.iter().any(|m| m.user_id == member.user_id) {
                    let evt = ServerEvent::member_removed(channel, &member.user_id);
                    let _ = ch.tx.send(ChannelMessage::new(evt.to_frame()));
                    member_removed = Some(member.user_id);
                }
            }
            let prev = ch.subscriber_count.fetch_sub(1, Ordering::AcqRel);
            debug!(
                "unsubscribed socket={socket_id} channel={app_id}/{channel} remaining={}",
                prev.saturating_sub(1)
            );
            prev <= 1
        } else {
            false
        };

        if should_drop {
            self.channels.remove(&key);
            metrics::CHANNELS_ACTIVE.with_label_values(&[app_id]).dec();
        }

        Unsubscribed {
            vacant: should_drop,
            member_removed,
        }
    }

    // ── Publish ───────────────────────────────────────────────────────────────

    pub fn publish(&self, app_id: &str, channel: &str, msg: ChannelMessage) -> usize {
        if ChannelType::is_cache(channel) {
            self.cache.insert(
                Self::key(app_id, channel),
                (msg.payload.clone(), Instant::now()),
            );
        }
        if let Some(ch) = self.get(app_id, channel) {
            ch.messages_published.fetch_add(1, Ordering::Relaxed);
            if let Ok(n) = ch.tx.send(msg) {
                metrics::MESSAGES_DELIVERED
                    .with_label_values(&[app_id])
                    .inc_by(n as u64);
                return n;
            }
        }
        0
    }

    pub fn publish_raw(
        &self,
        app_id: &str,
        channel: &str,
        payload: Frame,
        exclude_socket_id: Option<&str>,
    ) -> usize {
        let msg = match exclude_socket_id {
            Some(sid) => ChannelMessage::excluding(payload, Arc::from(sid)),
            None => ChannelMessage::new(payload),
        };
        self.publish(app_id, channel, msg)
    }

    // ── Cache channels ────────────────────────────────────────────────────────

    /// The last event published on a cache channel, if still fresh.
    pub fn cached(&self, app_id: &str, channel: &str) -> Option<Frame> {
        let key = Self::key(app_id, channel);
        let hit = self
            .cache
            .get(&key)
            .filter(|e| e.1.elapsed() < CACHE_TTL)
            .map(|e| e.0.clone());
        if hit.is_none() {
            self.cache
                .remove_if(&key, |_, e| e.1.elapsed() >= CACHE_TTL);
        }
        hit
    }

    /// Drop cached events older than `CACHE_TTL`. Run periodically.
    pub fn evict_expired_cache(&self) {
        self.cache.retain(|_, e| e.1.elapsed() < CACHE_TTL);
    }

    // ── Introspection ─────────────────────────────────────────────────────────

    /// The presence `user_id` this socket joined `channel` with, if any.
    pub fn presence_user_id(&self, app_id: &str, channel: &str, socket_id: &str) -> Option<String> {
        self.get(app_id, channel)?
            .presence
            .get(socket_id)
            .map(|m| m.user_id.clone())
    }

    pub fn channel_info(&self, app_id: &str, channel: &str) -> ChannelInfo {
        match self.get(app_id, channel) {
            None => ChannelInfo {
                occupied: false,
                subscriber_count: 0,
                presence: None,
            },
            Some(ch) => {
                let is_presence = ChannelType::from_name(channel) == ChannelType::Presence;
                // One entry per user, even if they have several sockets open.
                let presence = is_presence.then(|| {
                    let mut seen = std::collections::HashSet::new();
                    ch.presence
                        .iter()
                        .filter(|r| seen.insert(r.user_id.clone()))
                        .map(|r| r.value().clone())
                        .collect()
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

    /// Snapshot of channels (optionally filtered to one app) sorted by either
    /// subscriber count or cumulative message activity.
    ///
    /// Used by the dashboard's "Top Channels" widget. We accept an optional
    /// `app_id` filter so multi-tenant deployments can drill down per app.
    pub fn top_channels(&self, app_id: Option<&str>, limit: usize, by: TopBy) -> Vec<ChannelStats> {
        let prefix = app_id.map(|id| format!("{id}\x00"));
        let mut rows: Vec<ChannelStats> = self
            .channels
            .iter()
            .filter(|r| match &prefix {
                Some(p) => r.key().starts_with(p),
                None => true,
            })
            .map(|r| {
                let key = r.key();
                let (app, name) = match key.split_once('\x00') {
                    Some((a, n)) => (a.to_string(), n.to_string()),
                    None => (String::new(), key.clone()),
                };
                ChannelStats {
                    app_id: app,
                    name: name.clone(),
                    channel_type: ChannelType::from_name(&name).label(),
                    subscribers: r.subscriber_count.load(Ordering::Relaxed),
                    messages_published: r.messages_published.load(Ordering::Relaxed),
                }
            })
            .collect();

        // sort_by_key + Reverse keeps the descending order without a manual closure.
        match by {
            TopBy::Subscribers => rows.sort_by_key(|r| std::cmp::Reverse(r.subscribers)),
            TopBy::Activity => rows.sort_by_key(|r| std::cmp::Reverse(r.messages_published)),
        }
        rows.truncate(limit);
        rows
    }
}

/// Sort order for `ChannelManager::top_channels`.
#[derive(Debug, Clone, Copy)]
pub enum TopBy {
    Subscribers,
    Activity,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ChannelStats {
    pub app_id: String,
    pub name: String,
    pub channel_type: &'static str,
    pub subscribers: usize,
    pub messages_published: u64,
}

/// Result of `ChannelManager::unsubscribe`.
#[derive(Debug)]
pub struct Unsubscribed {
    /// The last subscriber left; the channel was dropped.
    pub vacant: bool,
    /// Presence user whose last socket just left the channel.
    pub member_removed: Option<String>,
}

// ── ChannelInfo ───────────────────────────────────────────────────────────────

#[derive(Debug)]
pub struct ChannelInfo {
    pub occupied: bool,
    pub subscriber_count: usize,
    pub presence: Option<Vec<PresenceMember>>,
}

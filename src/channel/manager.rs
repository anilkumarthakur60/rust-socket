use crate::{
    metrics,
    protocol::{ChannelMessage, ChannelType, Frame, PresenceMember, ServerEvent},
};
use dashmap::DashMap;
use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
};
use tokio::{
    sync::broadcast,
    time::{Duration, Instant},
};
use tracing::debug;

fn saturating_decrement(counter: &AtomicUsize, success: Ordering, failure: Ordering) -> usize {
    let mut current = counter.load(failure);
    loop {
        if current == 0 {
            return 0;
        }
        match counter.compare_exchange_weak(current, current - 1, success, failure) {
            Ok(_) => return current,
            Err(actual) => current = actual,
        }
    }
}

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
    /// Live channels per app, so counting them doesn't scan every channel.
    /// Updated after the channel map's entry lock is released.
    app_counts: Arc<DashMap<String, AtomicUsize>>,
    /// Channels whose subscriber count changed since the last
    /// `take_count_changes` (apps with `subscription_count` on).
    count_changes: Arc<std::sync::Mutex<std::collections::HashSet<String>>>,
}

impl ChannelManager {
    pub fn new(capacity: usize) -> Self {
        Self {
            channels: Arc::new(DashMap::with_shard_amount(1024)),
            capacity,
            cache: Arc::new(DashMap::new()),
            app_counts: Arc::new(DashMap::new()),
            count_changes: Arc::default(),
        }
    }

    /// Composite key with a null-byte separator — valid names never contain `\0`.
    #[inline]
    fn key(app_id: &str, channel: &str) -> String {
        format!("{app_id}\x00{channel}")
    }

    /// Look up or create the channel and count one more subscriber on it.
    ///
    /// The count is taken while holding the map entry's lock: `unsubscribe`
    /// only removes a channel whose count is zero *under that same lock*, so
    /// a joiner can never end up attached to a channel that is being removed.
    fn get_or_create_counted(&self, app_id: &str, channel: &str) -> (Arc<Channel>, bool) {
        let mut created = false;
        let ch = {
            let entry = self
                .channels
                .entry(Self::key(app_id, channel))
                .or_insert_with(|| {
                    created = true;
                    Arc::new(Channel::new(self.capacity))
                });
            entry.subscriber_count.fetch_add(1, Ordering::AcqRel);
            entry.clone()
        };
        if created {
            metrics::CHANNELS_ACTIVE.with_label_values(&[app_id]).inc();
            self.app_counts
                .entry(app_id.to_string())
                .or_insert_with(|| AtomicUsize::new(0))
                .fetch_add(1, Ordering::Relaxed);
        }
        (ch, created)
    }

    pub fn get(&self, app_id: &str, channel: &str) -> Option<Arc<Channel>> {
        self.channels
            .get(&Self::key(app_id, channel))
            .map(|r| r.clone())
    }

    // ── Subscribe ─────────────────────────────────────────────────────────────

    /// Subscribe a socket. See [`Subscribed`] for what it reports.
    pub fn subscribe(
        &self,
        app_id: &str,
        channel: &str,
        socket_id: &str,
        presence_member: Option<PresenceMember>,
    ) -> Subscribed {
        let (ch, occupied) = self.get_or_create_counted(app_id, channel);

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
        Subscribed {
            rx: ch.tx.subscribe(),
            member_added,
            occupied,
        }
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
            // Saturating: an unbalanced unsubscribe must not wrap the count.
            let prev =
                saturating_decrement(&ch.subscriber_count, Ordering::AcqRel, Ordering::Acquire);
            debug!(
                "unsubscribed socket={socket_id} channel={app_id}/{channel} remaining={}",
                prev.saturating_sub(1)
            );
            prev <= 1
        } else {
            false
        };

        // Re-check under the entry's write lock: a subscriber that joined
        // after our decrement keeps the channel alive.
        let vacant = should_drop
            && self
                .channels
                .remove_if(&key, |_, ch| {
                    ch.subscriber_count.load(Ordering::Acquire) == 0
                })
                .is_some();
        if vacant {
            metrics::CHANNELS_ACTIVE.with_label_values(&[app_id]).dec();
            if let Some(n) = self.app_counts.get(app_id) {
                saturating_decrement(n.value(), Ordering::Relaxed, Ordering::Relaxed);
            }
        }

        Unsubscribed {
            vacant,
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

    /// Send a protocol event (e.g. a subscription count) to a channel's
    /// subscribers. Unlike `publish`, it is not kept as a cache channel's
    /// last event and not counted as a published message.
    pub fn send_internal(&self, app_id: &str, channel: &str, frame: Frame) -> usize {
        self.get(app_id, channel)
            .and_then(|ch| ch.tx.send(ChannelMessage::new(frame)).ok())
            .unwrap_or(0)
    }

    // ── Subscription counts ───────────────────────────────────────────────────

    /// Note that a channel's subscriber count changed.
    pub fn mark_count_changed(&self, app_id: &str, channel: &str) {
        if let Ok(mut changed) = self.count_changes.lock() {
            changed.insert(Self::key(app_id, channel));
        }
    }

    /// The `(app_id, channel)`s whose count changed since the last call.
    pub fn take_count_changes(&self) -> Vec<(String, String)> {
        let changed = match self.count_changes.lock() {
            Ok(mut set) => std::mem::take(&mut *set),
            Err(_) => return Vec::new(),
        };
        changed
            .into_iter()
            .filter_map(|key| {
                let (app, channel) = key.split_once('\x00')?;
                Some((app.to_string(), channel.to_string()))
            })
            .collect()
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

    /// Number of live channels of `app_id`, without scanning.
    pub fn app_channel_count(&self, app_id: &str) -> usize {
        self.app_counts
            .get(app_id)
            .map(|n| n.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    pub fn app_channels(&self, app_id: &str) -> Vec<String> {
        let prefix = format!("{app_id}\x00");
        self.channels
            .iter()
            .filter(|r| r.key().starts_with(&prefix))
            .map(|r| r.key()[prefix.len()..].to_string())
            .collect()
    }

    /// The `limit` channels (optionally of one app) with the most subscribers
    /// or the most messages published, best first; ties by name.
    ///
    /// Used by the dashboard's channel lists and "Top Channels" widget. Keeps
    /// only the best `limit` rows while scanning, so a large app costs no
    /// copy of every channel name and no sort of the whole list.
    pub fn top_channels(&self, app_id: Option<&str>, limit: usize, by: TopBy) -> Vec<ChannelStats> {
        let prefix = app_id.map(|id| format!("{id}\x00"));
        let mut best: BinaryHeap<Reverse<Ranked>> = BinaryHeap::with_capacity(limit + 1);
        for r in self.channels.iter() {
            if prefix
                .as_ref()
                .is_some_and(|p| !r.key().starts_with(p.as_str()))
            {
                continue;
            }
            let subscribers = r.subscriber_count.load(Ordering::Relaxed);
            let messages_published = r.messages_published.load(Ordering::Relaxed);
            let score = match by {
                TopBy::Subscribers => subscribers as u64,
                TopBy::Activity => messages_published,
            };
            // Skip without copying the name unless it beats the worst kept row.
            if best.len() == limit {
                match best.peek() {
                    Some(Reverse(worst)) if worst.beats(score, r.key()) => continue,
                    None => continue,
                    _ => {}
                }
            }
            best.push(Reverse(Ranked {
                score,
                key: r.key().clone(),
                subscribers,
                messages_published,
            }));
            if best.len() > limit {
                best.pop();
            }
        }
        best.into_sorted_vec()
            .into_iter()
            .map(|Reverse(row)| {
                let (app, name) = row
                    .key
                    .split_once('\x00')
                    .map(|(a, n)| (a.to_string(), n.to_string()))
                    .unwrap_or_else(|| (String::new(), row.key.clone()));
                ChannelStats {
                    app_id: app,
                    channel_type: ChannelType::from_name(&name).label(),
                    name,
                    subscribers: row.subscribers,
                    messages_published: row.messages_published,
                }
            })
            .collect()
    }

    /// Sockets subscribed to a channel (0 if it doesn't exist).
    pub fn subscriber_count(&self, app_id: &str, channel: &str) -> usize {
        self.get(app_id, channel)
            .map(|ch| ch.subscriber_count.load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Distinct users in a presence channel (a user with several sockets
    /// counts once), without copying the member list.
    pub fn presence_user_count(&self, app_id: &str, channel: &str) -> usize {
        let Some(ch) = self.get(app_id, channel) else {
            return 0;
        };
        let mut seen = std::collections::HashSet::new();
        ch.presence
            .iter()
            .filter(|r| seen.insert(r.user_id.clone()))
            .count()
    }
}

/// A channel in the running for `top_channels`: higher score is better,
/// then the smaller key (so ties list alphabetically).
#[derive(PartialEq, Eq)]
struct Ranked {
    score: u64,
    key: String,
    subscribers: usize,
    messages_published: u64,
}

impl Ranked {
    /// Whether this row ranks at least as well as one with `score` and `key`.
    fn beats(&self, score: u64, key: &str) -> bool {
        self.score > score || (self.score == score && self.key.as_str() <= key)
    }
}

impl Ord for Ranked {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.score
            .cmp(&other.score)
            .then_with(|| other.key.cmp(&self.key))
    }
}

impl PartialOrd for Ranked {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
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

/// Result of `ChannelManager::subscribe`.
pub struct Subscribed {
    pub rx: broadcast::Receiver<ChannelMessage>,
    /// Presence user whose first socket just joined (Pusher announces
    /// `member_added` once per user, not per tab).
    pub member_added: Option<String>,
    /// This subscribe created the channel (0 → 1 subscribers), decided under
    /// the entry lock, so exactly one subscriber fires `channel_occupied`.
    pub occupied: bool,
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

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(s: &str) -> ChannelMessage {
        ChannelMessage::new(Frame::from(s.to_string()))
    }

    #[test]
    fn top_channels_keeps_the_busiest_in_order() {
        let cm = ChannelManager::new(16);
        for (channel, subscribers) in [("b", 2), ("a", 2), ("quiet", 1), ("busy", 5)] {
            for i in 0..subscribers {
                let _ = cm.subscribe("app", channel, &format!("{channel}-{i}"), None);
            }
        }
        let _ = cm.subscribe("other-app", "huge", "x", None);
        let names =
            |rows: Vec<ChannelStats>| -> Vec<String> { rows.into_iter().map(|r| r.name).collect() };
        // Most subscribers first, ties by name; other apps excluded.
        assert_eq!(
            names(cm.top_channels(Some("app"), 3, TopBy::Subscribers)),
            ["busy", "a", "b"]
        );
        assert_eq!(
            names(cm.top_channels(Some("app"), 10, TopBy::Subscribers)).len(),
            4
        );
        assert!(cm
            .top_channels(Some("app"), 0, TopBy::Subscribers)
            .is_empty());
        assert_eq!(cm.top_channels(None, 1, TopBy::Subscribers)[0].name, "busy");
    }

    #[test]
    fn presence_user_count_counts_users_not_sockets() {
        let cm = ChannelManager::new(16);
        let member = |id: &str| PresenceMember {
            user_id: id.into(),
            user_info: serde_json::Value::Null,
        };
        let _ = cm.subscribe("app", "presence-room", "s1", Some(member("ada")));
        let _ = cm.subscribe("app", "presence-room", "s2", Some(member("ada")));
        let _ = cm.subscribe("app", "presence-room", "s3", Some(member("bob")));
        assert_eq!(cm.presence_user_count("app", "presence-room"), 2);
        assert_eq!(cm.subscriber_count("app", "presence-room"), 3);
        assert_eq!(cm.presence_user_count("app", "missing"), 0);
    }

    #[test]
    fn last_unsubscribe_vacates_channel() {
        let cm = ChannelManager::new(16);
        let sub = cm.subscribe("app", "news", "a", None);
        assert!(sub.occupied);
        assert!(!cm.subscribe("app", "news", "b", None).occupied);
        assert_eq!(cm.app_channel_count("app"), 1);
        cm.unsubscribe("app", "news", "b");
        let out = cm.unsubscribe("app", "news", "a");
        assert!(out.vacant);
        assert_eq!(cm.app_channel_count("app"), 0);
        assert!(cm.get("app", "news").is_none());
        // A second unsubscribe of the same socket must not underflow.
        assert!(!cm.unsubscribe("app", "news", "a").vacant);
    }

    #[test]
    fn saturating_decrement_does_not_underflow() {
        let counter = AtomicUsize::new(1);
        assert_eq!(
            saturating_decrement(&counter, Ordering::AcqRel, Ordering::Acquire),
            1
        );
        assert_eq!(counter.load(Ordering::Relaxed), 0);
        assert_eq!(
            saturating_decrement(&counter, Ordering::Relaxed, Ordering::Relaxed),
            0
        );
        assert_eq!(counter.load(Ordering::Relaxed), 0);
    }

    /// The last subscriber leaving while a new one joins must never leave
    /// the joiner attached to a removed channel (it would silently receive
    /// nothing from then on). One thread churns subscriber "a" while the
    /// other repeatedly joins as "b" and checks its own publish arrives.
    #[test]
    fn join_racing_last_leave_still_receives() {
        use std::sync::atomic::AtomicBool;
        let cm = ChannelManager::new(16);
        let done = AtomicBool::new(false);
        let orphaned = std::thread::scope(|s| {
            s.spawn(|| {
                while !done.load(Ordering::Relaxed) {
                    let _sub = cm.subscribe("app", "race", "a", None);
                    cm.unsubscribe("app", "race", "a");
                }
            });
            let checker = s.spawn(|| {
                let mut orphaned = 0;
                for _ in 0..200_000 {
                    let mut rx = cm.subscribe("app", "race", "b", None).rx;
                    cm.publish("app", "race", frame("ping"));
                    if rx.try_recv().is_err() {
                        orphaned += 1;
                    }
                    cm.unsubscribe("app", "race", "b");
                }
                done.store(true, Ordering::Relaxed);
                orphaned
            });
            checker.join().unwrap()
        });
        assert_eq!(
            orphaned, 0,
            "joiner attached to a removed channel {orphaned} times"
        );
    }
}

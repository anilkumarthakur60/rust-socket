//! Pusher's subscription counting. For apps with `subscription_count: true`,
//! the subscribers of a public or private channel receive
//! `pusher_internal:subscription_count` when the number of subscribers
//! changes (pusher-js: `channel.subscriptionCount` and the
//! `pusher:subscription_count` event), and `subscription_count` webhooks
//! fire. Changes are coalesced to at most one per channel per second, so a
//! channel with heavy churn doesn't flood its own subscribers.

use crate::{
    app::AppRegistry,
    channel::ChannelManager,
    observability::Recorder,
    protocol::ServerEvent,
    pubsub::webhook::{self, WebhookEvent, WebhookJob},
};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;

/// How often changed counts are sent.
pub const INTERVAL: Duration = Duration::from_secs(1);

/// Whether subscribers of `channel` are counted: public and private
/// channels. Presence channels report members instead; user channels are
/// internal.
pub fn counted(channel: &str) -> bool {
    use crate::protocol::ChannelType;
    !matches!(
        ChannelType::from_name(channel),
        ChannelType::Presence | ChannelType::ServerToUser | ChannelType::Reserved
    )
}

/// Send the current count of every channel whose count changed since the
/// last call, to its subscribers and the app's `subscription_count` webhooks.
pub fn flush(
    channels: &ChannelManager,
    apps: &AppRegistry,
    webhook_tx: &mpsc::Sender<WebhookJob>,
    recorder: &Recorder,
) {
    for (app_id, channel) in channels.take_count_changes() {
        let Some(app) = apps.get_by_id(&app_id) else {
            continue;
        };
        if !app.subscription_count {
            continue;
        }
        let count = channels.subscriber_count(&app_id, &channel);
        if count > 0 {
            let event = ServerEvent::subscription_count(&channel, count);
            channels.send_internal(&app_id, &channel, event.to_frame());
        }
        webhook::dispatch(
            &app,
            webhook_tx,
            recorder,
            WebhookEvent {
                subscription_count: Some(count),
                ..WebhookEvent::new("subscription_count", &channel)
            },
            None,
        );
    }
}

/// Run `flush` every `INTERVAL`.
pub fn spawn(
    channels: Arc<ChannelManager>,
    apps: Arc<AppRegistry>,
    webhook_tx: mpsc::Sender<WebhookJob>,
    recorder: Arc<Recorder>,
) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            flush(&channels, &apps, &webhook_tx, &recorder);
        }
    });
}

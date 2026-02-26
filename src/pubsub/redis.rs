use crate::{
    channel::ChannelManager,
    observability::{EventSource, Recorder},
    protocol::ChannelMessage,
};
use anyhow::Result;
use futures_util::StreamExt;
use rand::Rng;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tracing::{error, info, warn};

// ── Cross-node broadcast envelope ─────────────────────────────────────────────

#[derive(Debug, Serialize, Deserialize)]
pub struct RedisEnvelope {
    pub app_id: String,
    pub channel: String,
    pub payload: String,
    pub exclude_socket_id: Option<String>,
}

// ── RedisAdapter ──────────────────────────────────────────────────────────────

pub struct RedisAdapter {
    publisher: redis::aio::ConnectionManager,
    channel: String,
}

impl RedisAdapter {
    pub async fn new(url: &str, channel: String) -> Result<Self> {
        let client = redis::Client::open(url)?;
        let publisher = redis::aio::ConnectionManager::new(client).await?;
        info!("Redis publisher connected to {url}");
        Ok(Self { publisher, channel })
    }

    /// Publish a broadcast envelope so every node in the cluster fans it out.
    pub async fn publish(&self, envelope: &RedisEnvelope) -> Result<()> {
        let payload = serde_json::to_string(envelope)?;
        let mut conn = self.publisher.clone();
        conn.publish::<_, _, ()>(&self.channel, payload).await?;
        Ok(())
    }

    /// Spawn a background subscriber task with exponential-backoff reconnection.
    pub async fn start_listener(
        url: &str,
        channel: String,
        channel_manager: Arc<ChannelManager>,
        max_backoff_secs: u64,
        recorder: Arc<Recorder>,
    ) -> Result<()> {
        let client = redis::Client::open(url)?;
        let url_str = url.to_string();
        let chan = channel.clone();

        tokio::spawn(async move {
            let mut backoff_secs: u64 = 1;
            loop {
                match run_listener(&client, &chan, channel_manager.clone(), recorder.clone()).await
                {
                    Ok(_) => {
                        info!("Redis listener exited cleanly");
                        backoff_secs = 1;
                    }
                    Err(e) => {
                        warn!("Redis listener error: {e}, reconnecting in {backoff_secs}s");
                        tokio::time::sleep(tokio::time::Duration::from_secs(backoff_secs)).await;
                        let jitter = rand::thread_rng().gen_range(0..=(backoff_secs / 4).max(1));
                        backoff_secs = (backoff_secs * 2 + jitter).min(max_backoff_secs);
                    }
                }
            }
        });

        info!("Redis listener started (channel={channel}, url={url_str})");
        Ok(())
    }
}

// ── Listener loop ─────────────────────────────────────────────────────────────

async fn run_listener(
    client: &redis::Client,
    channel: &str,
    channel_manager: Arc<ChannelManager>,
    recorder: Arc<Recorder>,
) -> Result<()> {
    let mut pubsub = client.get_async_pubsub().await?;
    pubsub.subscribe(channel).await?;
    info!("Redis subscribed to '{channel}'");

    let mut stream = pubsub.on_message();
    while let Some(msg) = stream.next().await {
        let raw: String = match msg.get_payload() {
            Ok(s) => s,
            Err(e) => {
                error!("Redis payload error: {e}");
                continue;
            }
        };

        let envelope: RedisEnvelope = match serde_json::from_str(&raw) {
            Ok(e) => e,
            Err(e) => {
                warn!("Redis bad envelope: {e}");
                continue;
            }
        };

        // Tail the cross-node event so the dashboard's "Events" view shows
        // incoming traffic from other nodes too (labelled `redis`).
        let event_name = serde_json::from_str::<serde_json::Value>(&envelope.payload)
            .ok()
            .and_then(|v| v.get("event").and_then(|e| e.as_str().map(String::from)))
            .unwrap_or_else(|| "<unknown>".into());
        recorder.record_event(
            &envelope.app_id,
            &envelope.channel,
            &event_name,
            envelope.payload.len(),
            EventSource::Redis,
            envelope.exclude_socket_id.as_deref(),
        );

        let payload: Arc<str> = Arc::from(envelope.payload.as_str());
        channel_manager.publish(
            &envelope.app_id,
            &envelope.channel,
            match envelope.exclude_socket_id.as_deref() {
                Some(sid) => ChannelMessage::excluding(payload, Arc::from(sid)),
                None => ChannelMessage::new(payload),
            },
        );
    }

    Ok(())
}

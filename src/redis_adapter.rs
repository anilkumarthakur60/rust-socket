/// Redis pub/sub adapter for horizontal scaling.
///
/// When Redis is enabled, REST API broadcasts are published to a Redis
/// channel.  Every node subscribes to that channel and fans the messages out
/// to its local WebSocket connections.  This lets you run any number of
/// pusher-server instances behind a load balancer without sticky sessions.
///
/// Message format on the Redis channel: JSON-encoded `RedisEnvelope`.

use crate::{
    channel_manager::ChannelManager,
    protocol::RedisEnvelope,
};
use anyhow::Result;
use futures_util::StreamExt;
use rand::Rng;
use redis::AsyncCommands;
use std::sync::Arc;
use tracing::{error, info, warn};

pub struct RedisAdapter {
    publisher: redis::aio::ConnectionManager,
    channel: String,
}

impl RedisAdapter {
    pub async fn new(
        url: &str,
        redis_channel: String,
        _channel_manager: Arc<ChannelManager>,
    ) -> Result<Self> {
        let client = redis::Client::open(url)?;
        let publisher = redis::aio::ConnectionManager::new(client).await?;
        info!("Redis publisher connected to {url}");
        Ok(RedisAdapter {
            publisher,
            channel: redis_channel,
        })
    }

    /// Publish a broadcast envelope to Redis so all nodes fan it out locally.
    pub async fn publish(&self, envelope: &RedisEnvelope) -> Result<()> {
        let payload = serde_json::to_string(envelope)?;
        let mut conn = self.publisher.clone();
        conn.publish::<_, _, ()>(&self.channel, payload).await?;
        Ok(())
    }

    /// Spawn a background task that subscribes to the Redis broadcast channel
    /// and fans incoming messages out to local WebSocket connections.
    pub async fn start_listener(
        url: &str,
        redis_channel: String,
        channel_manager: Arc<ChannelManager>,
        max_backoff_secs: u64,
    ) -> Result<()> {
        let client = redis::Client::open(url)?;
        let url = url.to_string();
        let chan = redis_channel.clone();

        tokio::spawn(async move {
            let mut backoff_secs: u64 = 1;
            loop {
                match run_listener(&client, &chan, channel_manager.clone()).await {
                    Ok(_) => {
                        info!("Redis listener exited cleanly");
                        backoff_secs = 1;
                    }
                    Err(e) => {
                        warn!("Redis listener error: {e}, reconnecting in {backoff_secs}s");
                        tokio::time::sleep(tokio::time::Duration::from_secs(backoff_secs)).await;
                        // Exponential backoff with ±25 % jitter to avoid thundering herd.
                        let jitter = rand::thread_rng().gen_range(0..=(backoff_secs / 4).max(1));
                        backoff_secs = (backoff_secs * 2 + jitter).min(max_backoff_secs);
                    }
                }
            }
        });

        info!("Redis listener started (channel={redis_channel}, url={url})");
        Ok(())
    }
}

async fn run_listener(
    client: &redis::Client,
    channel: &str,
    channel_manager: Arc<ChannelManager>,
) -> Result<()> {
    let mut pubsub = client.get_async_pubsub().await?;
    pubsub.subscribe(channel).await?;
    info!("Redis subscribed to '{channel}'");

    let mut stream = pubsub.on_message();
    while let Some(msg) = stream.next().await {
        let raw: String = match msg.get_payload() {
            Ok(s) => s,
            Err(e) => { error!("Redis payload error: {e}"); continue; }
        };

        let envelope: RedisEnvelope = match serde_json::from_str(&raw) {
            Ok(e) => e,
            Err(e) => { warn!("Redis bad envelope: {e}"); continue; }
        };

        let payload: std::sync::Arc<str> = std::sync::Arc::from(envelope.payload.as_str());
        channel_manager.publish_raw(
            &envelope.app_id,
            &envelope.channel,
            payload,
            envelope.exclude_socket_id.as_deref(),
        );
    }

    Ok(())
}

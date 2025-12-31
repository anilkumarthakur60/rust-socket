/// Async webhook delivery with exponential-backoff retry.
///
/// The REST API and channel events enqueue `WebhookJob`s onto an unbounded
/// channel.  A background worker processes them sequentially and retries up
/// to 3 times before giving up.  The reqwest Client is shared and reuses
/// connections via an internal connection pool.

use crate::{crypto::hmac_sha256, metrics};
use anyhow::Result;
use chrono::Utc;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use tracing::{error, info, warn};

// ── Public types ─────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebhookEvent {
    pub name: String,
    pub channel: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub socket_id: Option<String>,
}

#[derive(Debug)]
pub struct WebhookJob {
    pub url: String,
    pub app_key: String,
    pub app_secret: String,
    pub events: Vec<WebhookEvent>,
}

// ── Worker ────────────────────────────────────────────────────────────────────

pub struct WebhookWorker {
    rx: mpsc::UnboundedReceiver<WebhookJob>,
    client: Client,
}

impl WebhookWorker {
    pub fn new(rx: mpsc::UnboundedReceiver<WebhookJob>) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(10)
            .build()
            .expect("reqwest client build");
        WebhookWorker { rx, client }
    }

    pub async fn run(mut self) {
        info!("Webhook worker started");
        while let Some(job) = self.rx.recv().await {
            if let Err(e) = deliver(&self.client, job).await {
                error!("Webhook delivery failed permanently: {e}");
                metrics::WEBHOOK_DELIVERIES
                    .with_label_values(&["failed"])
                    .inc();
            }
        }
    }
}

// ── Delivery logic ────────────────────────────────────────────────────────────

#[derive(Serialize)]
struct WebhookPayload<'a> {
    time_ms: i64,
    events: &'a [WebhookEvent],
}

async fn deliver(client: &Client, job: WebhookJob) -> Result<()> {
    let payload = WebhookPayload {
        time_ms: Utc::now().timestamp_millis(),
        events: &job.events,
    };
    let body = serde_json::to_string(&payload)?;
    let signature = hmac_sha256(&job.app_secret, &body);

    for attempt in 0u32..3 {
        if attempt > 0 {
            // Exponential backoff: 100ms, 200ms, 400ms
            sleep(Duration::from_millis(100 * (1 << attempt))).await;
        }

        match client
            .post(&job.url)
            .header("Content-Type", "application/json")
            .header("X-Pusher-Key", &job.app_key)
            .header("X-Pusher-Signature", &signature)
            .body(body.clone())
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                metrics::WEBHOOK_DELIVERIES
                    .with_label_values(&["success"])
                    .inc();
                return Ok(());
            }
            Ok(resp) => {
                warn!("Webhook {} returned HTTP {}, attempt {}", job.url, resp.status(), attempt + 1);
            }
            Err(e) => {
                warn!("Webhook {} error: {e}, attempt {}", job.url, attempt + 1);
            }
        }
    }

    anyhow::bail!("Webhook {} failed after 3 attempts", job.url)
}

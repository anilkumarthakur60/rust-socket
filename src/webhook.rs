/// Async webhook delivery — bounded queue, exponential-backoff retry.
///
/// The queue is bounded (`webhook_queue_depth`, default 10 000).
/// When full, new jobs are DROPPED (counted in metrics) rather than
/// growing unboundedly and causing an OOM under a spike.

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
    rx: mpsc::Receiver<WebhookJob>,
    client: Client,
}

impl WebhookWorker {
    pub fn new(rx: mpsc::Receiver<WebhookJob>) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(20)
            .tcp_nodelay(true)
            .build()
            .expect("reqwest client");
        WebhookWorker { rx, client }
    }

    pub async fn run(mut self) {
        info!("Webhook worker started");
        while let Some(job) = self.rx.recv().await {
            if let Err(e) = deliver(&self.client, job).await {
                error!("Webhook delivery failed: {e}");
                metrics::WEBHOOK_DELIVERIES.with_label_values(&["failed"]).inc();
            }
        }
    }
}

// ── Delivery ──────────────────────────────────────────────────────────────────

#[derive(Serialize)]
struct Payload<'a> {
    time_ms: i64,
    events: &'a [WebhookEvent],
}

async fn deliver(client: &Client, job: WebhookJob) -> Result<()> {
    // Serialise once; share the string across retries via &str.
    let payload = Payload {
        time_ms: Utc::now().timestamp_millis(),
        events: &job.events,
    };
    let body = serde_json::to_string(&payload)?;
    let sig = hmac_sha256(&job.app_secret, &body);

    for attempt in 0u32..3 {
        if attempt > 0 {
            // Exponential backoff: 200 ms, 400 ms
            sleep(Duration::from_millis(200 * (1 << (attempt - 1)))).await;
        }

        match client
            .post(&job.url)
            .header("Content-Type", "application/json")
            .header("X-Pusher-Key", &job.app_key)
            .header("X-Pusher-Signature", &sig)
            .body(body.clone())
            .send()
            .await
        {
            Ok(r) if r.status().is_success() => {
                metrics::WEBHOOK_DELIVERIES.with_label_values(&["success"]).inc();
                return Ok(());
            }
            Ok(r) => warn!("Webhook {} → HTTP {}, attempt {}", job.url, r.status(), attempt + 1),
            Err(e) => warn!("Webhook {} error: {e}, attempt {}", job.url, attempt + 1),
        }
    }

    anyhow::bail!("Webhook {} failed after 3 attempts", job.url)
}

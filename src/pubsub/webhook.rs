use crate::{crypto::hmac_sha256, metrics};
use anyhow::Result;
use chrono::Utc;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{mpsc, Semaphore};
use tokio::time::{sleep, Duration};
use tracing::{error, info, warn};

// ── Public types ──────────────────────────────────────────────────────────────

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

/// Bounded-queue async webhook delivery worker with concurrent delivery.
///
/// Jobs are dispatched to individual Tokio tasks. A semaphore caps the number
/// of in-flight HTTP calls to `concurrency` (default 16) so we don't exhaust
/// the connection pool under a burst of events.
pub struct WebhookWorker {
    rx:          mpsc::Receiver<WebhookJob>,
    client:      Arc<Client>,
    concurrency: usize,
}

impl WebhookWorker {
    pub fn new(rx: mpsc::Receiver<WebhookJob>, concurrency: usize) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(20)
            .tcp_nodelay(true)
            .build()
            .expect("reqwest client");
        Self { rx, client: Arc::new(client), concurrency }
    }

    pub async fn run(mut self) {
        info!("Webhook worker started (concurrency={})", self.concurrency);
        let sem = Arc::new(Semaphore::new(self.concurrency));
        while let Some(job) = self.rx.recv().await {
            let permit = Arc::clone(&sem).acquire_owned().await.expect("semaphore closed");
            let client = Arc::clone(&self.client);
            tokio::spawn(async move {
                let _permit = permit;
                if let Err(e) = deliver(&client, job).await {
                    error!("Webhook delivery failed: {e}");
                    metrics::WEBHOOK_DELIVERIES.with_label_values(&["failed"]).inc();
                }
            });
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
    let body = serde_json::to_string(&Payload {
        time_ms: Utc::now().timestamp_millis(),
        events: &job.events,
    })?;
    let sig = hmac_sha256(&job.app_secret, &body);

    for attempt in 0u32..3 {
        if attempt > 0 {
            // Exponential backoff: 200 ms, 400 ms.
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
            Ok(r) => warn!("webhook {} → HTTP {}, attempt {}", job.url, r.status(), attempt + 1),
            Err(e) => warn!("webhook {} error: {e}, attempt {}", job.url, attempt + 1),
        }
    }

    anyhow::bail!("webhook {} failed after 3 attempts", job.url)
}

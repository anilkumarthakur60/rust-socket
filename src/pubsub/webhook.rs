use crate::{
    config::AppConfig,
    crypto::hmac_sha256,
    metrics,
    observability::{ErrorKind, Recorder},
};
use anyhow::Result;
use chrono::Utc;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::{mpsc, Semaphore};
use tokio::time::{sleep, Duration};
use tracing::{debug, error, info, warn};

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
    /// For `member_added` / `member_removed`, and `client_event` on presence
    /// channels.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
}

impl WebhookEvent {
    /// An event with just `name` and `channel` set.
    pub fn new(name: &str, channel: &str) -> Self {
        Self {
            name: name.to_string(),
            channel: channel.to_string(),
            event: None,
            data: None,
            socket_id: None,
            user_id: None,
        }
    }
}

#[derive(Debug)]
pub struct WebhookJob {
    pub url: String,
    pub app_key: String,
    pub app_secret: String,
    pub events: Vec<WebhookEvent>,
    /// Echoed into the error log when delivery ultimately fails. Optional
    /// because lifecycle webhooks (channel_occupied / channel_vacated) are
    /// sometimes fired before we can plumb the app id through.
    pub app_id: Option<String>,
    /// When the event happened (ms since epoch). Sent as `time_ms` so
    /// receivers can order webhooks even if delivery was queued or retried.
    pub time_ms: i64,
}

/// Queue `event` for every webhook of `app` that subscribes to its name.
///
/// Never blocks: if the queue is full the job is dropped and counted
/// (metric + the dashboard's Errors tab). No per-job log line, so a
/// saturated queue can't flood the logs.
pub fn dispatch(
    app: &AppConfig,
    tx: &mpsc::Sender<WebhookJob>,
    recorder: &Recorder,
    event: WebhookEvent,
    socket_id: Option<&str>,
) {
    let time_ms = Utc::now().timestamp_millis();
    for hook in app
        .webhooks
        .iter()
        .filter(|h| h.event_types.contains(&event.name))
    {
        // Per-hook signing secret wins; otherwise the app secret (Pusher
        // default), so a receiver's key can rotate without the app's.
        let job = WebhookJob {
            url: hook.url.clone(),
            app_key: app.key.clone(),
            app_secret: hook.secret.clone().unwrap_or_else(|| app.secret.clone()),
            events: vec![event.clone()],
            app_id: Some(app.id.clone()),
            time_ms,
        };
        if let Err(mpsc::error::TrySendError::Full(_)) = tx.try_send(job) {
            metrics::WEBHOOK_QUEUE_OVERFLOWS
                .with_label_values(&[&app.id])
                .inc();
            recorder.record_error(
                ErrorKind::WebhookOverflow,
                &app.id,
                format!("queue full, dropped {}", event.name),
                Some(&event.channel),
                socket_id,
            );
            debug!(
                "webhook queue full, dropped {} for {}/{}",
                event.name, app.id, event.channel
            );
        }
    }
}

// ── Worker ────────────────────────────────────────────────────────────────────

/// Bounded-queue async webhook delivery worker with concurrent delivery.
///
/// Jobs are dispatched to individual Tokio tasks. A semaphore caps the number
/// of in-flight HTTP calls to `concurrency` (default 16) so we don't exhaust
/// the connection pool under a burst of events.
pub struct WebhookWorker {
    rx: mpsc::Receiver<WebhookJob>,
    client: Arc<Client>,
    concurrency: usize,
    recorder: Arc<Recorder>,
}

impl WebhookWorker {
    pub fn new(
        rx: mpsc::Receiver<WebhookJob>,
        concurrency: usize,
        recorder: Arc<Recorder>,
    ) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .pool_max_idle_per_host(20)
            .tcp_nodelay(true)
            .build()
            .expect("reqwest client");
        Self {
            rx,
            client: Arc::new(client),
            concurrency,
            recorder,
        }
    }

    pub async fn run(mut self) {
        info!("Webhook worker started (concurrency={})", self.concurrency);
        let sem = Arc::new(Semaphore::new(self.concurrency));
        while let Some(job) = self.rx.recv().await {
            let permit = Arc::clone(&sem)
                .acquire_owned()
                .await
                .expect("semaphore closed");
            let client = Arc::clone(&self.client);
            let recorder = self.recorder.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let url = job.url.clone();
                let app_id = job.app_id.clone().unwrap_or_default();
                if let Err(e) = deliver(&client, job).await {
                    error!("Webhook delivery failed: {e}");
                    metrics::WEBHOOK_DELIVERIES
                        .with_label_values(&["failed"])
                        .inc();
                    recorder.record_error(
                        ErrorKind::WebhookFailed,
                        &app_id,
                        format!("{url}: {e}"),
                        None,
                        None,
                    );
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
        time_ms: job.time_ms,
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
                metrics::WEBHOOK_DELIVERIES
                    .with_label_values(&["success"])
                    .inc();
                return Ok(());
            }
            Ok(r) => warn!(
                "webhook {} → HTTP {}, attempt {}",
                job.url,
                r.status(),
                attempt + 1
            ),
            Err(e) => warn!("webhook {} error: {e}, attempt {}", job.url, attempt + 1),
        }
    }

    anyhow::bail!("webhook {} failed after 3 attempts", job.url)
}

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
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{mpsc, Semaphore};
use tokio::time::{sleep, Duration};
use tracing::{debug, info, warn};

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
    /// For `subscription_count`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subscription_count: Option<usize>,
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
            subscription_count: None,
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

/// Jobs a single destination may have waiting before new ones are dropped.
const DESTINATION_QUEUE: usize = 1024;

/// Pauses between delivery attempts: 4 attempts over about 20 seconds, so
/// webhooks sent while a receiver restarts (a deploy) aren't lost.
const RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(1),
    Duration::from_secs(5),
    Duration::from_secs(15),
];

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
    retry_delays: Arc<[Duration]>,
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
            retry_delays: RETRY_DELAYS.into(),
        }
    }

    /// Replace the pauses between delivery attempts (one per retry).
    pub fn with_retry_delays(mut self, delays: &[Duration]) -> Self {
        self.retry_delays = delays.into();
        self
    }

    /// Route jobs to a per-destination queue, so one slow or dead endpoint
    /// can only tie up its own workers.
    ///
    /// Each destination URL gets a bounded queue and `concurrency / 4` (at
    /// least 1) delivery workers; a shared semaphore still caps the requests
    /// in flight at `concurrency`. A job that finds its destination's queue
    /// full is dropped and counted as an overflow for its app. Destinations
    /// come from config, so their number is bounded.
    pub async fn run(mut self) {
        info!("Webhook worker started (concurrency={})", self.concurrency);
        let global = Arc::new(Semaphore::new(self.concurrency));
        let per_destination = (self.concurrency / 4).max(1);
        let mut destinations: HashMap<String, mpsc::Sender<WebhookJob>> = HashMap::new();
        while let Some(job) = self.rx.recv().await {
            let tx = destinations
                .entry(job.url.clone())
                .or_insert_with(|| self.spawn_destination(per_destination, global.clone()));
            if let Err(mpsc::error::TrySendError::Full(job)) = tx.try_send(job) {
                let app_id = job.app_id.unwrap_or_default();
                metrics::WEBHOOK_QUEUE_OVERFLOWS
                    .with_label_values(&[&app_id])
                    .inc();
                self.recorder.record_error(
                    ErrorKind::WebhookOverflow,
                    &app_id,
                    format!("{} is not keeping up; dropped a webhook", job.url),
                    None,
                    None,
                );
            }
        }
    }

    fn spawn_destination(
        &self,
        workers: usize,
        global: Arc<Semaphore>,
    ) -> mpsc::Sender<WebhookJob> {
        let (tx, rx) = mpsc::channel::<WebhookJob>(DESTINATION_QUEUE);
        let rx = Arc::new(tokio::sync::Mutex::new(rx));
        for _ in 0..workers {
            let (rx, global) = (rx.clone(), global.clone());
            let (client, recorder) = (self.client.clone(), self.recorder.clone());
            let delays = self.retry_delays.clone();
            tokio::spawn(async move {
                loop {
                    let job = rx.lock().await.recv().await;
                    let Some(job) = job else { break };
                    let url = job.url.clone();
                    let app_id = job.app_id.clone().unwrap_or_default();
                    if let Err(e) = deliver(&client, &global, &delays, job).await {
                        warn!("{e:#}");
                        metrics::WEBHOOK_DELIVERIES
                            .with_label_values(&["failed"])
                            .inc();
                        recorder.record_error(
                            ErrorKind::WebhookFailed,
                            &app_id,
                            format!("{url}: {e:#}"),
                            None,
                            None,
                        );
                    }
                }
            });
        }
        tx
    }
}

// ── Delivery ──────────────────────────────────────────────────────────────────

#[derive(Serialize)]
struct Payload<'a> {
    time_ms: i64,
    events: &'a [WebhookEvent],
}

/// POST `job` to its URL, retrying after each of `delays`. A delivery slot
/// (`global` permit) is held only while a request is in flight, not while
/// waiting to retry, so a failing endpoint can't starve the others. A 4xx
/// other than 408 / 429 is final: retrying it can't succeed.
async fn deliver(
    client: &Client,
    global: &Semaphore,
    delays: &[Duration],
    job: WebhookJob,
) -> Result<()> {
    let body = serde_json::to_string(&Payload {
        time_ms: job.time_ms,
        events: &job.events,
    })?;
    let sig = hmac_sha256(&job.app_secret, &body);
    let attempts = delays.len() + 1;

    for attempt in 1..=attempts {
        if attempt > 1 {
            sleep(delays[attempt - 2]).await;
        }
        let Ok(_slot) = global.acquire().await else {
            anyhow::bail!("webhook worker stopped before delivering to {}", job.url);
        };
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
            Ok(r) if r.status().is_client_error() && !matches!(r.status().as_u16(), 408 | 429) => {
                anyhow::bail!("webhook {} answered HTTP {}", job.url, r.status());
            }
            Ok(r) => debug!(
                "webhook {} answered HTTP {}, attempt {attempt}/{attempts}",
                job.url,
                r.status()
            ),
            Err(e) => debug!(
                "webhook {} failed: {e}, attempt {attempt}/{attempts}",
                job.url
            ),
        }
    }

    anyhow::bail!("webhook {} failed after {attempts} attempts", job.url)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{http::StatusCode, routing::post, Router};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::{net::TcpListener, time::timeout};

    /// A webhook receiver that answers the first `failures` requests with
    /// `status`, then 200. Accepted bodies arrive on the channel; the counter
    /// counts every request.
    async fn receiver(
        failures: usize,
        status: StatusCode,
    ) -> (String, Arc<AtomicUsize>, mpsc::UnboundedReceiver<String>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        let app = Router::new().route(
            "/hook",
            post(move |body: String| {
                let (tx, counter) = (tx.clone(), counter.clone());
                async move {
                    if counter.fetch_add(1, Ordering::SeqCst) < failures {
                        return status;
                    }
                    let _ = tx.send(body);
                    StatusCode::OK
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}/hook"), requests, rx)
    }

    fn job(url: &str) -> WebhookJob {
        WebhookJob {
            url: url.into(),
            app_key: "key".into(),
            app_secret: "secret".into(),
            events: vec![WebhookEvent::new("channel_occupied", "news")],
            app_id: Some("app".into()),
            time_ms: 0,
        }
    }

    fn start(concurrency: usize, delays: &[Duration]) -> mpsc::Sender<WebhookJob> {
        let (tx, rx) = mpsc::channel(16);
        let worker = WebhookWorker::new(rx, concurrency, Arc::new(Recorder::default()))
            .with_retry_delays(delays);
        tokio::spawn(worker.run());
        tx
    }

    #[tokio::test]
    async fn retries_until_the_receiver_recovers() {
        let (url, requests, mut delivered) = receiver(2, StatusCode::SERVICE_UNAVAILABLE).await;
        let tx = start(4, &[Duration::from_millis(20); 3]);
        tx.send(job(&url)).await.unwrap();
        timeout(Duration::from_secs(2), delivered.recv())
            .await
            .expect("never delivered");
        assert_eq!(requests.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn client_errors_are_not_retried() {
        let (url, requests, _) = receiver(usize::MAX, StatusCode::NOT_FOUND).await;
        let tx = start(4, &[Duration::from_millis(20); 3]);
        tx.send(job(&url)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn waiting_to_retry_does_not_hold_a_delivery_slot() {
        // One delivery slot in total. A failing receiver's job goes first;
        // while it waits to retry, another receiver's job must get through.
        let (failing, _, _) = receiver(usize::MAX, StatusCode::SERVICE_UNAVAILABLE).await;
        let (healthy, _, mut delivered) = receiver(0, StatusCode::OK).await;
        let tx = start(1, &[Duration::from_secs(2); 3]);
        tx.send(job(&failing)).await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        tx.send(job(&healthy)).await.unwrap();
        timeout(Duration::from_millis(500), delivered.recv())
            .await
            .expect("held up by the failing receiver's retries");
    }
}

//! Rolling throughput history at three resolutions.
//!
//! A 1 Hz background task reads cumulative `pusher_messages_published_total`
//! per app, computes the delta since the previous tick, and pushes that delta
//! into the **second** tier. Every 60 seconds the second tier rolls into the
//! **minute** tier (a 60-bucket sum). Every 60 minutes the minute tier rolls
//! into the **hour** tier (a 60-bucket sum, retained for 24 hours).
//!
//! Memory cost is tiny: at most ~ `(60 + 60 + 24) × apps × 16 bytes`. With
//! 100 apps that's ~230 KB.
//!
//! All buckets are `(timestamp_ms, app_id → count)` so the dashboard can
//! render labels without inferring them from index.

use crate::app::AppRegistry;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, VecDeque},
    str::FromStr,
    sync::{Arc, Mutex},
};

const SEC_BUCKETS: usize = 60;
const MIN_BUCKETS: usize = 60;
const HOUR_BUCKETS: usize = 24;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThroughputWindow {
    /// Last 60 × 1 second (1 minute, 1s resolution).
    Sec,
    /// Last 60 × 1 minute (1 hour, 1m resolution).
    Min,
    /// Last 24 × 1 hour (1 day, 1h resolution).
    Hour,
}

impl FromStr for ThroughputWindow {
    type Err = ();
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "1m" | "60s" | "sec" => Ok(Self::Sec),
            "1h" | "60m" | "min" => Ok(Self::Min),
            "24h" | "day" | "hour" => Ok(Self::Hour),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct Bucket {
    pub t_ms: i64,
    /// app_id → message count delta in this bucket
    pub apps: HashMap<String, u64>,
}

impl Bucket {
    fn empty(t_ms: i64) -> Self {
        Self {
            t_ms,
            apps: HashMap::new(),
        }
    }
    fn merge(&mut self, other: &Bucket) {
        for (k, v) in &other.apps {
            *self.apps.entry(k.clone()).or_insert(0) += v;
        }
    }
}

pub struct ThroughputHistory {
    sec: Mutex<VecDeque<Bucket>>,
    min: Mutex<VecDeque<Bucket>>,
    hour: Mutex<VecDeque<Bucket>>,
    /// Last cumulative count per app, used to compute the 1s delta.
    last: Mutex<HashMap<String, u64>>,
}

impl Default for ThroughputHistory {
    fn default() -> Self {
        Self::new()
    }
}

impl ThroughputHistory {
    pub fn new() -> Self {
        Self {
            sec: Mutex::new(VecDeque::with_capacity(SEC_BUCKETS)),
            min: Mutex::new(VecDeque::with_capacity(MIN_BUCKETS)),
            hour: Mutex::new(VecDeque::with_capacity(HOUR_BUCKETS)),
            last: Mutex::new(HashMap::new()),
        }
    }

    /// Spawn the 1Hz sampler. Returns immediately; the task lives for the
    /// lifetime of the runtime (cancellation isn't critical — the task is
    /// trivial and just doing reads).
    pub fn spawn_sampler(self: Arc<Self>, apps: Arc<AppRegistry>) {
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            // Discard the first tick so we don't record a zero-second window.
            tick.tick().await;
            loop {
                tick.tick().await;
                self.sample(&apps);
            }
        });
    }

    /// Read cumulative published counts, push a 1s bucket. Roll up minute
    /// and hour tiers when their windows close.
    fn sample(&self, apps: &AppRegistry) {
        let families = prometheus::gather();
        let mut current: HashMap<String, u64> = HashMap::new();

        // Walk all known apps so newly registered tenants get a row even if
        // they haven't published yet.
        for app in apps.all_apps() {
            current.insert(app.id.clone(), 0);
        }
        for f in &families {
            if f.get_name() != "pusher_messages_published_total" {
                continue;
            }
            for m in f.get_metric() {
                if let Some(label) = m.get_label().iter().find(|l| l.get_name() == "app_id") {
                    let app_id = label.get_value().to_string();
                    let v = m.get_counter().get_value() as u64;
                    *current.entry(app_id).or_insert(0) += v;
                }
            }
        }

        // Compute delta per app since previous tick.
        let mut bucket = Bucket::empty(Utc::now().timestamp_millis());
        if let Ok(mut last) = self.last.lock() {
            for (app, cur) in &current {
                let prev = last.get(app).copied().unwrap_or(0);
                let delta = cur.saturating_sub(prev);
                if delta > 0 {
                    bucket.apps.insert(app.clone(), delta);
                } else {
                    // Always include zero rows so the chart shows a flat line
                    // rather than gaps for idle apps.
                    bucket.apps.insert(app.clone(), 0);
                }
            }
            *last = current;
        }

        // Push into seconds tier, capping at SEC_BUCKETS.
        let promote_to_min = if let Ok(mut q) = self.sec.lock() {
            q.push_back(bucket);
            while q.len() > SEC_BUCKETS {
                q.pop_front();
            }
            // Promote when we've collected exactly SEC_BUCKETS entries and
            // the timestamps span ~60s. Use a counter modulo to keep this
            // deterministic without timestamp arithmetic.
            q.len() == SEC_BUCKETS
        } else {
            false
        };

        if promote_to_min && self.should_promote_min() {
            self.promote(Tier::Min);
        }
        if self.should_promote_hour() {
            self.promote(Tier::Hour);
        }
    }

    /// Promote when the minute tier last received an entry ≥ 60 s ago.
    fn should_promote_min(&self) -> bool {
        let now = Utc::now().timestamp_millis();
        let last = self
            .min
            .lock()
            .ok()
            .and_then(|q| q.back().map(|b| b.t_ms))
            .unwrap_or(0);
        now - last >= 60_000
    }

    fn should_promote_hour(&self) -> bool {
        let now = Utc::now().timestamp_millis();
        let last = self
            .hour
            .lock()
            .ok()
            .and_then(|q| q.back().map(|b| b.t_ms))
            .unwrap_or(0);
        now - last >= 3_600_000
            && self
                .min
                .lock()
                .ok()
                .map(|q| q.len() >= MIN_BUCKETS)
                .unwrap_or(false)
    }

    fn promote(&self, tier: Tier) {
        match tier {
            Tier::Min => {
                let summed = match self.sec.lock() {
                    Ok(q) => sum_buckets(q.iter()),
                    Err(_) => return,
                };
                if let Ok(mut q) = self.min.lock() {
                    q.push_back(summed);
                    while q.len() > MIN_BUCKETS {
                        q.pop_front();
                    }
                }
            }
            Tier::Hour => {
                let summed = match self.min.lock() {
                    Ok(q) => sum_buckets(q.iter()),
                    Err(_) => return,
                };
                if let Ok(mut q) = self.hour.lock() {
                    q.push_back(summed);
                    while q.len() > HOUR_BUCKETS {
                        q.pop_front();
                    }
                }
            }
        }
    }

    pub fn snapshot(&self, window: ThroughputWindow) -> Vec<Bucket> {
        let q = match window {
            ThroughputWindow::Sec => self.sec.lock(),
            ThroughputWindow::Min => self.min.lock(),
            ThroughputWindow::Hour => self.hour.lock(),
        };
        q.map(|q| q.iter().cloned().collect()).unwrap_or_default()
    }
}

enum Tier {
    Min,
    Hour,
}

fn sum_buckets<'a, I: Iterator<Item = &'a Bucket>>(iter: I) -> Bucket {
    let mut out = Bucket::empty(Utc::now().timestamp_millis());
    for b in iter {
        out.merge(b);
    }
    out
}

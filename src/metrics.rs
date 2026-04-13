/// Prometheus metrics exposed at GET /metrics.
///
/// All counters/gauges are lazily registered into the global default registry
/// so they work correctly whether or not the /metrics route is called.
use once_cell::sync::Lazy;
use prometheus::{self, Encoder, IntCounterVec, IntGaugeVec, TextEncoder};

// ── Gauges (current state) ────────────────────────────────────────────────────

pub static CONNECTIONS_ACTIVE: Lazy<IntGaugeVec> = Lazy::new(|| {
    prometheus::register_int_gauge_vec!(
        "pusher_connections_active",
        "Currently active WebSocket connections",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static CHANNELS_ACTIVE: Lazy<IntGaugeVec> = Lazy::new(|| {
    prometheus::register_int_gauge_vec!(
        "pusher_channels_active",
        "Currently active channels",
        &["app_id"]
    )
    .expect("metric registration")
});

// ── Counters (monotonically increasing) ───────────────────────────────────────

pub static CONNECTIONS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_connections_total",
        "Total WebSocket connections accepted",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static CONNECTIONS_REJECTED: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_connections_rejected_total",
        "WebSocket connections rejected due to per-app connection limit",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static MESSAGES_PUBLISHED: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_messages_published_total",
        "Messages published to channels (REST API or client events)",
        &["app_id", "channel_type"]
    )
    .expect("metric registration")
});

pub static MESSAGES_RECEIVED: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_messages_received_total",
        "Raw WebSocket messages received from clients",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static MESSAGES_DELIVERED: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_messages_delivered_total",
        "Messages delivered to WebSocket subscribers",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static MESSAGES_DROPPED: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_messages_dropped_total",
        "Messages dropped due to slow consumers or buffer overflow",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static SUBSCRIPTIONS_TOTAL: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_subscriptions_total",
        "Total channel subscription events",
        &["app_id", "channel_type"]
    )
    .expect("metric registration")
});

pub static AUTH_FAILURES: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_auth_failures_total",
        "Channel authentication failures",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static RATE_LIMIT_HITS: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_rate_limit_hits_total",
        "Inbound messages rejected by the rate limiter",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static WEBHOOK_DELIVERIES: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_webhook_deliveries_total",
        "Webhook delivery attempts",
        &["status"]
    )
    .expect("metric registration")
});

pub static WEBHOOK_QUEUE_OVERFLOWS: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_webhook_queue_overflows_total",
        "Webhook jobs dropped because the bounded queue was full",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static SLOW_CLIENT_DISCONNECTS: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_slow_client_disconnects_total",
        "Connections closed (4100) because the client fell a full channel buffer behind",
        &["app_id"]
    )
    .expect("metric registration")
});

pub static CONNECTIONS_SHED: Lazy<IntCounterVec> = Lazy::new(|| {
    prometheus::register_int_counter_vec!(
        "pusher_connections_shed_total",
        "Connections refused because a global capacity limit was reached",
        &["reason"]
    )
    .expect("metric registration")
});

// ── Render ────────────────────────────────────────────────────────────────────

/// Force lazy-static initialization so counters appear in /metrics even before
/// any traffic has arrived.
pub fn init() {
    Lazy::force(&CONNECTIONS_ACTIVE);
    Lazy::force(&CHANNELS_ACTIVE);
    Lazy::force(&CONNECTIONS_TOTAL);
    Lazy::force(&CONNECTIONS_REJECTED);
    Lazy::force(&MESSAGES_PUBLISHED);
    Lazy::force(&MESSAGES_RECEIVED);
    Lazy::force(&MESSAGES_DELIVERED);
    Lazy::force(&MESSAGES_DROPPED);
    Lazy::force(&SLOW_CLIENT_DISCONNECTS);
    Lazy::force(&SUBSCRIPTIONS_TOTAL);
    Lazy::force(&AUTH_FAILURES);
    Lazy::force(&RATE_LIMIT_HITS);
    Lazy::force(&WEBHOOK_DELIVERIES);
    Lazy::force(&WEBHOOK_QUEUE_OVERFLOWS);
    Lazy::force(&CONNECTIONS_SHED);
}

pub fn render() -> String {
    let encoder = TextEncoder::new();
    let families = prometheus::gather();
    let mut buf = Vec::new();
    encoder.encode(&families, &mut buf).unwrap_or_default();
    String::from_utf8(buf).unwrap_or_default()
}

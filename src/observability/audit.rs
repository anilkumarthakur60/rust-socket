//! Structured audit log.
//!
//! Every event of compliance interest (a connect, subscribe, publish,
//! disconnect, or admin-read) is emitted via `tracing::info!` with
//! `target = "audit"` and a stable set of structured fields. Operators tail
//! these into Loki / Datadog / CloudWatch by filtering on the target.
//!
//! The plain server log keeps using the default target so app-level INFO
//! noise doesn't drown out the audit stream.
//!
//! Filter example:
//!   RUST_LOG="info,audit=info"            # standard
//!   RUST_LOG="warn,audit=info"            # audit-only (quietest)
//!
//! grep example (pretty-format):
//!   journalctl -u pusher-server | grep 'target="audit"'
//!
//! Field contract (stable, additive):
//!   action     — connect | subscribe | unsubscribe | publish | disconnect
//!                | admin_read
//!   app_id     — always present
//!   socket_id  — for WS events
//!   channel    — for subscribe/unsubscribe/publish
//!   source     — for publish (rest | client)
//!   remote_ip  — for connect (when available)
//!   path       — for admin_read
//!   key        — token id when scoped tokens land; today: "admin" or
//!                viewer_<app_id> for viewer-key reads

/// One audit event. The macro is the only public API; the fields are explicit
/// so the structured-log consumer's schema is stable.
#[macro_export]
macro_rules! audit {
    ($action:expr, $($field:tt)*) => {
        ::tracing::info!(
            target: "audit",
            action = $action,
            $($field)*
        );
    };
}

//! Library entry point. Splits the package into a `lib` (modules used by both
//! the binary and the integration tests) and a thin `bin` (`main.rs`) so
//! `tests/` can spin up the router in-process.

pub mod app;
pub mod channel;
pub mod client_ip;
pub mod config;
pub mod connection;
pub mod crypto;
pub mod error;
pub mod metrics;
pub mod observability;
pub mod protocol;
pub mod pubsub;
pub mod rate_limiter;
pub mod router;
pub mod serve;
pub mod server;

//! In-process operational telemetry: ring buffers for recent events/errors,
//! a per-socket connection registry, periodic process resource sampling, and
//! rolling throughput history. Powers the Pulse-style analytics tabs in the
//! admin dashboard. None of this hits external storage — everything is bounded
//! in-memory with explicit caps.

pub mod audit;
mod connections;
mod process;
mod recorder;
mod throughput;

pub use connections::{ConnectionEntry, ConnectionRegistry, MAX_WATCHLIST};
pub use process::ProcessSampler;
pub use recorder::{ErrorKind, EventSource, Recorder};
pub use throughput::{ThroughputHistory, ThroughputWindow};

use governor::{
    clock::MonotonicClock,
    middleware::NoOpMiddleware,
    state::{InMemoryState, NotKeyed},
    Quota, RateLimiter,
};
use std::{num::NonZeroU32, time::Instant};

/// A per-connection GCRA rate limiter on the standard monotonic clock.
///
/// governor's default clock (`quanta`) calibrates the CPU's cycle counter
/// the first time a limiter is built, which stalled the first connection to
/// a fresh server by ~200 ms; it also depends on a stable TSC, which some
/// VMs lack. Reading `Instant` costs a few nanoseconds more and needs no
/// calibration.
pub type Limiter = RateLimiter<NotKeyed, InMemoryState, MonotonicClock, NoOpMiddleware<Instant>>;

/// Create a per-connection GCRA rate limiter allowing `per_second` messages.
pub fn new_limiter(per_second: u32) -> Limiter {
    let rate = NonZeroU32::new(per_second.max(1)).expect("rate > 0");
    RateLimiter::direct_with_clock(Quota::per_second(rate), &MonotonicClock)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allows_the_rate_then_refuses() {
        let limiter = new_limiter(3);
        assert!((0..3).all(|_| limiter.check().is_ok()));
        assert!(limiter.check().is_err());
    }
}

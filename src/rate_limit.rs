use governor::{DefaultDirectRateLimiter, Quota, RateLimiter};
use std::num::NonZeroU32;

pub type Limiter = DefaultDirectRateLimiter;

/// Create a per-connection GCRA rate limiter.
/// `per_second` is the sustained message rate allowed per connection.
pub fn new_limiter(per_second: u32) -> Limiter {
    let rate = NonZeroU32::new(per_second.max(1)).expect("rate > 0");
    RateLimiter::direct(Quota::per_second(rate))
}

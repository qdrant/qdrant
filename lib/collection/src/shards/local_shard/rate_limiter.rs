use common::rate_limiting::{RateLimitError, RateLimiter};
use parking_lot::Mutex;

/// Rate limiter that follows the limit in the strict mode config
///
/// The current limit is given on each use. Changing it doesn't need access to the shard, which can
/// be busy for a long time.
#[derive(Default)]
pub(super) struct StrictModeRateLimiter {
    /// The limiter, and the limit per minute it was created with
    limiter: Mutex<Option<(usize, RateLimiter)>>,
}

impl StrictModeRateLimiter {
    /// Consume `cost` tokens, starts with a full bucket if `limit_per_minute` changed
    pub fn try_consume(&self, limit_per_minute: usize, cost: usize) -> Result<(), RateLimitError> {
        let mut limiter = self.limiter.lock();
        let (_, limiter) = match &mut *limiter {
            Some(current) if current.0 == limit_per_minute => current,
            outdated => outdated.insert((
                limit_per_minute,
                RateLimiter::new_per_minute(limit_per_minute),
            )),
        };
        limiter.try_consume(cost as f64)
    }

    /// Check whether `cost` tokens are currently available without consuming them.
    pub fn check_available(
        &self,
        limit_per_minute: usize,
        cost: usize,
    ) -> Result<(), RateLimitError> {
        let mut limiter = self.limiter.lock();
        let (_, limiter) = match &mut *limiter {
            Some(current) if current.0 == limit_per_minute => current,
            outdated => outdated.insert((
                limit_per_minute,
                RateLimiter::new_per_minute(limit_per_minute),
            )),
        };
        limiter.check_available(cost as f64)
    }
}

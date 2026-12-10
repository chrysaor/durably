//! The error type a handler returns and the growing delay between retries,
//! shared by the modules of this crate, and the polling loop that drives the
//! deadline worker and the projection runner.

use std::time::Duration;

#[cfg(any(feature = "outbox", feature = "deadline", feature = "projection"))]
mod run;

#[cfg(any(feature = "outbox", feature = "deadline", feature = "projection"))]
pub use self::run::{Panicked, Panics};

#[cfg(any(feature = "deadline", feature = "projection"))]
pub use self::run::run_until;

/// The error a handler or a transport returns when it fails.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// A delay that doubles after each failed attempt, up to a ceiling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Backoff {
    /// The delay after the first failed attempt.
    pub first: Duration,
    /// The longest delay, whatever the number of attempts.
    pub max: Duration,
}

impl Backoff {
    /// The delay after failed attempt number `attempt`, counted from 1.
    pub fn delay(&self, attempt: u32) -> Duration {
        let doublings = attempt.saturating_sub(1).min(31);
        self.first
            .checked_mul(1 << doublings)
            .map_or(self.max, |delay| delay.min(self.max))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_delay_doubles_after_each_attempt_up_to_its_ceiling() {
        let backoff = Backoff {
            first: Duration::from_secs(10),
            max: Duration::from_secs(60),
        };

        let delays: Vec<u64> = (1..=5).map(|a| backoff.delay(a).as_secs()).collect();

        assert_eq!(delays, vec![10, 20, 40, 60, 60]);
        assert_eq!(backoff.delay(u32::MAX), Duration::from_secs(60));
    }
}

//! Pieces shared by `durably-outbox` and `durably-deadline`: the error type a
//! handler returns, the growing delay between retries, the polling loop that
//! drives a worker, and the count of the panics a worker outlived.
//!
//! Most applications do not use this crate directly.

#![warn(missing_docs)]

use std::any::Any;
use std::fmt::{self, Display};
use std::future::{Future, poll_fn};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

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

/// The number of panics that workers outlived. Every clone reads and adds to
/// the same number, so the process that runs a worker can keep a clone and
/// serve the number as a metric.
///
/// The number starts at 0 with the process and only grows.
#[derive(Clone, Debug, Default)]
pub struct Panics(Arc<AtomicU64>);

impl Panics {
    /// The panics outlived so far.
    pub fn count(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Awaits `future`. A panic inside it is counted, logged through
    /// `tracing` as an error and returned as [`Panicked`] instead of
    /// unwinding into the caller.
    ///
    /// The future is dropped where it panicked. What it shared with the rest
    /// of the process, such as a lock it held, is left as the panic left it.
    /// A process built with `panic = "abort"` ends at the panic, and nothing
    /// is caught.
    pub async fn caught<F: Future>(&self, future: F) -> Result<F::Output, Panicked> {
        let mut future = pin!(future);
        let outcome = poll_fn(|context| {
            match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(context))) {
                Ok(Poll::Pending) => Poll::Pending,
                Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
                Err(payload) => Poll::Ready(Err(Panicked::from_payload(payload.as_ref()))),
            }
        })
        .await;
        if let Err(panic) = &outcome {
            self.0.fetch_add(1, Ordering::Relaxed);
            tracing::error!(panic = panic.message(), "durably worker outlived a panic");
        }
        outcome
    }
}

/// The error that stands for a panic that [`Panics::caught`] caught. It is
/// displayed as `panicked: ` and the message of the panic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Panicked(String);

impl Panicked {
    /// The message of the panic, or a placeholder when the panic carried a
    /// value that is not a string.
    pub fn message(&self) -> &str {
        &self.0
    }

    fn from_payload(payload: &(dyn Any + Send)) -> Panicked {
        let message = payload
            .downcast_ref::<&str>()
            .map(|message| (*message).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "a panic without a message".to_owned());
        Panicked(message)
    }
}

impl Display for Panicked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "panicked: {}", self.0)
    }
}

impl std::error::Error for Panicked {}

/// Calls `step` until `shutdown` completes.
///
/// `step` processes at most one item and returns `Ok(Some(_))` when it did.
/// After `Ok(None)`, after an error, which is logged through `tracing`, or
/// after a panic, which is counted in `panics`, the loop waits
/// `poll_interval` before it calls `step` again. A step that has started
/// always finishes before the loop returns.
pub async fn run_until<T, E, F, Fut>(
    poll_interval: Duration,
    shutdown: impl Future<Output = ()>,
    panics: &Panics,
    mut step: F,
) where
    E: Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<Option<T>, E>>,
{
    tokio::pin!(shutdown);
    loop {
        let worked = match panics.caught(async { step().await }).await {
            Ok(Ok(outcome)) => outcome.is_some(),
            Ok(Err(error)) => {
                tracing::warn!(%error, "durably worker step failed");
                false
            }
            Err(_) => false,
        };
        let pause = if worked {
            Duration::ZERO
        } else {
            poll_interval
        };
        tokio::select! {
            biased;
            () = &mut shutdown => return,
            () = tokio::time::sleep(pause) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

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

    #[tokio::test(start_paused = true)]
    async fn the_loop_works_without_pause_while_there_is_work_and_stops_on_shutdown() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let counted = calls.clone();
        let mut stop = Some(stop);

        run_until(
            Duration::from_secs(3600),
            async {
                let _ = stopped.await;
            },
            &Panics::default(),
            move || {
                let n = counted.fetch_add(1, Ordering::SeqCst);
                if n == 2 {
                    let _ = stop.take().map(|s| s.send(()));
                }
                async move { Ok::<_, String>((n < 2).then_some(())) }
            },
        )
        .await;

        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn a_step_that_has_started_finishes_when_the_shutdown_comes_in_its_middle() {
        let finished = Arc::new(AtomicUsize::new(0));
        let counted = finished.clone();

        run_until(
            Duration::from_secs(3600),
            tokio::time::sleep(Duration::from_secs(1)),
            &Panics::default(),
            move || {
                let counted = counted.clone();
                async move {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    counted.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, String>(Some(()))
                }
            },
        )
        .await;

        assert_eq!(finished.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_step_that_panics_is_counted_and_called_again_after_the_poll_interval() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let counted = calls.clone();
        let mut stop = Some(stop);
        let panics = Panics::default();
        let began = tokio::time::Instant::now();

        run_until(
            Duration::from_secs(3600),
            async {
                let _ = stopped.await;
            },
            &panics,
            move || {
                let n = counted.fetch_add(1, Ordering::SeqCst);
                assert!(n != 0, "the step panicked before its future");
                if n == 3 {
                    let _ = stop.take().map(|s| s.send(()));
                }
                async move {
                    assert!(n != 1, "the step panicked in its future");
                    if n == 2 {
                        std::panic::panic_any(7);
                    }
                    Ok::<_, String>(Some(()))
                }
            },
        )
        .await;

        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(panics.count(), 3);
        assert_eq!(began.elapsed(), Duration::from_secs(3 * 3600));
    }

    #[tokio::test]
    async fn a_caught_panic_is_an_error_with_its_message_and_every_clone_counts_it() {
        let panics = Panics::default();
        let clone = panics.clone();

        let fine = panics.caught(async { 1 }).await;
        let literal: Result<(), _> = panics.caught(async { panic!("a literal") }).await;
        let formatted: Result<(), _> = panics.caught(async { panic!("number {}", 2) }).await;
        let other: Result<(), _> = panics.caught(async { std::panic::panic_any(3) }).await;

        assert_eq!(fine, Ok(1));
        assert_eq!(literal.unwrap_err().to_string(), "panicked: a literal");
        assert_eq!(formatted.unwrap_err().to_string(), "panicked: number 2");
        assert_eq!(
            other.unwrap_err().to_string(),
            "panicked: a panic without a message"
        );
        assert_eq!(clone.count(), 3);
    }
}

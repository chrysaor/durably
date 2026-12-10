#![doc = include_str!("../docs/relay.md")]
#![warn(missing_docs)]

use std::future::Future;
use std::time::Duration;

use sqlx::PgPool;

use crate::events::{Recorded, read_all};
use crate::projection::Seat;
pub use crate::projection::{Outcome, Part};
pub use crate::worker::{BoxError, Panicked, Panics};

/// Delivers events to something outside the database, such as a broker or
/// an endpoint of another service.
pub trait Relay: Send + Sync {
    /// Delivers the events of one read, in their order. It is given no
    /// connection: the runner holds none while this runs.
    ///
    /// Return `Ok` when the receiver has every event. Return
    /// [`Undelivered`] with the number of events, from the first, that the
    /// receiver has, and the runner moves the position past those and
    /// starts the next delivery at the first event after them.
    ///
    /// The same event can come again, with the same [`Recorded::id`]: after
    /// a process that stopped between the delivery and the move of the
    /// position, after a delivery that did not end in time, and from a
    /// runner that lost its lease while it delivered. Give the receiver the
    /// id of the event, so that it can tell.
    fn deliver(&self, events: &[Recorded]) -> impl Future<Output = Result<(), Undelivered>> + Send;
}

/// A delivery that did not reach every event of a read.
#[derive(Debug)]
pub struct Undelivered {
    /// How many events of the read, counted from the first, the receiver
    /// has.
    pub delivered: usize,
    /// Why the next event was not delivered.
    pub error: BoxError,
}

impl Undelivered {
    /// No event of the read was delivered.
    pub fn all(error: impl Into<BoxError>) -> Self {
        Undelivered {
            delivered: 0,
            error: error.into(),
        }
    }

    /// The first `delivered` events of the read were delivered and the
    /// next was not.
    pub fn after(delivered: usize, error: impl Into<BoxError>) -> Self {
        Undelivered {
            delivered,
            error: error.into(),
        }
    }
}

/// How a [`Runner`] holds its relay, reads and delivers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunnerConfig {
    /// How long the relay stays with a runner that stopped without a word.
    /// Each move of the position and each poll renews it. Keep it longer
    /// than `deliver_within`, or another runner takes the relay over while
    /// a delivery still runs and delivers the same events.
    pub lease: Duration,
    /// The wait before the next read when there was no event, when another
    /// runner holds the relay, and after a failure.
    pub poll_interval: Duration,
    /// The most events one read takes, and so one delivery.
    pub batch: u32,
    /// The time one delivery gets. A delivery that takes longer is dropped
    /// and counted as a failure of its first event.
    pub deliver_within: Duration,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        RunnerConfig {
            lease: Duration::from_secs(30),
            poll_interval: Duration::from_secs(1),
            batch: 100,
            deliver_within: Duration::from_secs(10),
        }
    }
}

/// Follows the events for one named relay and delivers them without a
/// connection of the pool.
///
/// It keeps its position and its lease where a projection keeps them, so
/// [`crate::projection::status`] and [`crate::projection::remove`] take the
/// name of a relay, and a relay must not share its name with a projection.
pub struct Runner<R> {
    seat: Seat,
    relay: R,
    config: RunnerConfig,
    panics: Panics,
    part: Option<Part>,
}

impl<R: Relay> Runner<R> {
    /// A runner of the relay `name` on `pool`.
    pub fn new(pool: PgPool, name: impl Into<String>, relay: R, config: RunnerConfig) -> Self {
        Runner {
            seat: Seat::new(pool, name, config.lease),
            relay,
            config,
            panics: Panics::default(),
            part: None,
        }
    }

    /// A runner of one part of the relay `name` on `pool`. It keeps its
    /// position under [`Part::name_of`], reads every event and delivers
    /// those of the streams its part holds.
    pub fn of_part(pool: PgPool, name: &str, part: Part, relay: R, config: RunnerConfig) -> Self {
        Runner {
            part: Some(part),
            ..Runner::new(pool, part.name_of(name), relay, config)
        }
    }

    /// The panics that [`Runner::run`] outlived. Take it before the runner
    /// moves into its task, and serve its count as a metric.
    pub fn panics(&self) -> Panics {
        self.panics.clone()
    }

    /// Takes or keeps the relay, reads one batch after its position,
    /// delivers it and moves the position past what was delivered. `None`
    /// when another runner holds the relay or there is no event to read. A
    /// panic of the relay unwinds into the caller.
    pub async fn run_once(&self) -> Result<Option<Outcome>, sqlx::Error> {
        self.step(false).await
    }

    /// Follows the events until `shutdown` completes, then gives the relay
    /// up so that another runner takes it at once.
    ///
    /// A relay that panics is counted in [`Runner::panics`] and treated as
    /// a relay that delivered nothing.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        crate::worker::run_until(
            self.config.poll_interval,
            shutdown,
            &self.panics,
            || async {
                self.step(true).await.map(|outcome| {
                    outcome.filter(|outcome| matches!(outcome, Outcome::Applied { .. }))
                })
            },
        )
        .await;
        if let Err(error) = self.release().await {
            tracing::warn!(relay = %self.seat.name, %error, "the relay was not given up and waits for its lease to end");
        }
    }

    /// Gives the relay up when this runner holds it.
    pub async fn release(&self) -> Result<(), sqlx::Error> {
        self.seat.release().await
    }

    async fn delivered(
        &self,
        taken: &[Recorded],
        outliving_panics: bool,
    ) -> Result<(), Undelivered> {
        let within = self.config.deliver_within;
        let delivery = tokio::time::timeout(within, self.relay.deliver(taken));
        let ended = if outliving_panics {
            match self.panics.caught(delivery).await {
                Ok(ended) => ended,
                Err(panicked) => return Err(Undelivered::all(panicked)),
            }
        } else {
            delivery.await
        };
        match ended {
            Ok(delivered) => delivered,
            Err(_) => Err(Undelivered::all(format!(
                "the delivery did not end within {} ms",
                within.as_millis()
            ))),
        }
    }

    async fn step(&self, outliving_panics: bool) -> Result<Option<Outcome>, sqlx::Error> {
        let Some(at) = self.seat.claim().await? else {
            return Ok(None);
        };
        let page = read_all(&self.seat.pool, at, self.config.batch).await?;
        let Some(last) = page.last() else {
            return Ok(None);
        };
        let taken: Vec<Recorded> = page
            .iter()
            .filter(|event| self.part.is_none_or(|part| part.holds(&event.stream)))
            .cloned()
            .collect();
        let refused = if taken.is_empty() {
            None
        } else {
            self.delivered(&taken, outliving_panics).await.err()
        };
        let reached = refused
            .as_ref()
            .map_or(taken.len(), |refused| refused.delivered.min(taken.len()));
        let to = match taken.get(reached) {
            None => last.position,
            Some(_) if reached == 0 => at,
            Some(_) => taken[reached - 1].position,
        };
        if to != at {
            let mut conn = self.seat.pool.acquire().await?;
            let events = u32::try_from(reached).unwrap_or(u32::MAX);
            if !self.seat.advance(&mut conn, at, to, events).await? {
                tracing::warn!(relay = %self.seat.name, "the relay was taken over while it delivered a read");
                return Ok(Some(Outcome::Fenced));
            }
        }
        if let (Some(refused), Some(event)) = (refused, taken.get(reached)) {
            tracing::warn!(relay = %self.seat.name, event = %event.id, error = %refused.error, "the relay stopped at an event that was not delivered");
            self.seat.stop(event, &refused.error.to_string()).await?;
            return Ok(Some(Outcome::Stopped { event: event.id }));
        }
        Ok(Some(Outcome::Applied {
            events: u32::try_from(reached).unwrap_or(u32::MAX),
            position: to,
        }))
    }
}

#![doc = include_str!("../docs/projection.md")]
#![warn(missing_docs)]

use std::future::Future;
use std::time::Duration;

use sqlx::{PgConnection, PgExecutor, PgPool, Row};
use uuid::Uuid;

use crate::events::{Position, Recorded, Stream, read_all};
pub use crate::worker::{BoxError, Panicked, Panics};

/// The SQL that creates the table of this module, oldest first. Apply each
/// once, in order, after the `MIGRATIONS` of [`crate::events`], with the
/// migration tool of the application, or take [`crate::migrations`] for the
/// SQL of every module the features turn on.
pub const MIGRATIONS: &[&str] = &[include_str!(
    "../migrations/projection/0001_create_outlast_projection.sql"
)];

/// Writes the rows of a read model from the events.
pub trait Projection: Send + Sync {
    /// Applies one event in `conn`, a transaction that also moves the
    /// position of the projection past the event when it commits. Write the
    /// rows of the read model on `conn`, so that the rows and the position
    /// are never apart. Return `Ok` for an event the read model has no use
    /// for.
    ///
    /// An error rolls the transaction back and stops the projection at this
    /// event: the runner counts the failure, records it, and tries the same
    /// event again after the poll interval. It never goes on to the next
    /// event. A handler that returns `Ok` after the database refused one of
    /// its statements stops the projection the same way, because the
    /// transaction can no longer commit.
    fn apply(
        &self,
        conn: &mut PgConnection,
        event: &Recorded,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;

    /// Applies the events of one read in `conn`, one transaction for all of
    /// them, when [`RunnerConfig::together`] is set. Unless you write it, it
    /// calls [`Projection::apply`] for each event in order.
    ///
    /// Write it when the work is cheaper for many events at once, such as
    /// one statement for all rows or one flush of a producer. An error
    /// rolls every event of the read back and stops the projection at the
    /// first of them.
    fn apply_all(
        &self,
        conn: &mut PgConnection,
        events: &[Recorded],
    ) -> impl Future<Output = Result<(), BoxError>> + Send {
        async move {
            for event in events {
                self.apply(conn, event).await?;
            }
            Ok(())
        }
    }
}

/// One of the parts a projection is split into. Every stream belongs to one
/// part, by a hash of its kind and id that never changes, so the events of
/// a stream reach one runner, in order, while the parts run at the same
/// time, in one process or in several.
///
/// The number of parts is part of the name of each part. A projection with
/// another number of parts is another projection and starts at the first
/// event: rebuild the read model for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Part {
    index: u32,
    of: u32,
}

impl Part {
    /// The parts of a projection split into `of`, none when `of` is 0. Run
    /// one [`Runner`] for each of them in every process.
    pub fn every(of: u32) -> Vec<Part> {
        (0..of).map(|index| Part { index, of }).collect()
    }

    /// The name under which the part of the projection `name` keeps its
    /// position, for [`status`] and [`remove`].
    pub fn name_of(&self, name: &str) -> String {
        format!("{name}/{}-of-{}", self.index, self.of)
    }

    /// Whether the events of `stream` belong to this part.
    pub fn holds(&self, stream: &Stream) -> bool {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in stream
            .kind
            .bytes()
            .chain(std::iter::once(0))
            .chain(stream.id.bytes())
        {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xff51_afd7_ed55_8ccd);
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        hash ^= hash >> 33;
        hash % u64::from(self.of) == u64::from(self.index)
    }
}

/// How a [`Runner`] holds its projection and reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RunnerConfig {
    /// How long the projection stays with a runner that stopped without a
    /// word. Each applied event and each poll renews it. It must be longer
    /// than the poll interval and than the slowest `apply`.
    pub lease: Duration,
    /// The wait before the next read when there was no event, when another
    /// runner holds the projection, and after a failure.
    pub poll_interval: Duration,
    /// The most events one read takes.
    pub batch: u32,
    /// Whether the events of one read are applied in one transaction, by
    /// [`Projection::apply_all`], in place of a transaction for each. It
    /// costs one commit for a read, and an event the handler refuses rolls
    /// back the events read with it.
    pub together: bool,
}

impl Default for RunnerConfig {
    fn default() -> Self {
        RunnerConfig {
            lease: Duration::from_secs(30),
            poll_interval: Duration::from_secs(1),
            batch: 100,
            together: false,
        }
    }
}

/// What [`Runner::run_once`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// It applied this many events, and the projection is at `position`.
    Applied {
        /// The events applied by this call.
        events: u32,
        /// The position of the last of them.
        position: Position,
    },
    /// The handler refused this event, or the database refused the
    /// transaction the handler wrote in. The projection stays before it.
    Stopped {
        /// The event the projection stopped at.
        event: Uuid,
    },
    /// Another runner took the projection over while this one applied an
    /// event. That event was rolled back here.
    Fenced,
}

impl Outcome {
    fn moved(&self) -> bool {
        matches!(self, Outcome::Applied { .. })
    }
}

/// Where a projection is and how it does.
#[derive(Clone, Debug, PartialEq)]
pub struct Status {
    /// The position of the last event it applied.
    pub position: Position,
    /// The events it applied since it was created.
    pub applied: u64,
    /// How many times its handler refused an event.
    pub failures: u64,
    /// The event it is stopped at, when its last attempt failed.
    pub failed_event: Option<Uuid>,
    /// The error of that attempt.
    pub last_error: Option<String>,
    /// For how long it has been stopped at that event.
    pub stopped_for: Option<Duration>,
    /// The events [`read_all`] would return after its position.
    pub lag_events: u64,
    /// The age of the oldest of those events, `None` when there is none.
    pub lag: Option<Duration>,
    /// Whether a runner holds it now.
    pub held: bool,
}

impl Status {
    /// Whether the projection has applied every event a reader can see.
    /// A rebuilt projection can serve once this is true.
    pub fn caught_up(&self) -> bool {
        self.lag_events == 0
    }
}

fn seconds(duration: Duration) -> f64 {
    duration.as_secs_f64()
}

fn count(stored: i64) -> u64 {
    u64::try_from(stored).unwrap_or(0)
}

fn age(stored: Option<f64>) -> Option<Duration> {
    stored.map(|seconds| Duration::from_secs_f64(seconds.max(0.0)))
}

/// The status of the projection `name`, `None` when no runner has started
/// it yet. Serve `lag_events`, `lag`, `applied` and `failures` as metrics,
/// and alert on `failed_event`.
pub async fn status<'c>(
    executor: impl PgExecutor<'c>,
    name: &str,
) -> Result<Option<Status>, sqlx::Error> {
    let row = sqlx::query(
        "SELECT p.transaction_id, p.position, p.applied, p.failures, p.failed_event, p.last_error, \
                extract(epoch FROM now() - p.failed_at)::float8 AS stopped_for, \
                p.lease_until IS NOT NULL AND p.lease_until > now() AS held, \
                behind.events AS lag_events, \
                extract(epoch FROM now() - behind.oldest)::float8 AS lag \
         FROM outlast_projection p \
         CROSS JOIN LATERAL (SELECT count(*) AS events, min(e.recorded_at) AS oldest \
                               FROM outlast_event e \
                              WHERE (e.transaction_id, e.position) > (p.transaction_id, p.position) \
                                AND e.transaction_id < pg_snapshot_xmin(pg_current_snapshot())::text::bigint) behind \
         WHERE p.name = $1",
    )
    .bind(name)
    .fetch_optional(executor)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(Status {
        position: Position::from_parts((row.try_get("transaction_id")?, row.try_get("position")?)),
        applied: count(row.try_get("applied")?),
        failures: count(row.try_get("failures")?),
        failed_event: row.try_get("failed_event")?,
        last_error: row.try_get("last_error")?,
        stopped_for: age(row.try_get("stopped_for")?),
        lag_events: count(row.try_get("lag_events")?),
        lag: age(row.try_get("lag")?),
        held: row.try_get("held")?,
    }))
}

/// Removes the position of the projection `name`, and answers whether there
/// was one. Call it for the old name after a rebuild took over, and drop the
/// tables of the old read model yourself. A runner of that name that still
/// runs starts again from the first event.
pub async fn remove<'c>(executor: impl PgExecutor<'c>, name: &str) -> Result<bool, sqlx::Error> {
    let removed = sqlx::query("DELETE FROM outlast_projection WHERE name = $1")
        .bind(name)
        .execute(executor)
        .await?;
    Ok(removed.rows_affected() == 1)
}

/// Follows the events for one named projection.
///
/// Any number of runners, in any number of processes, can share one name.
/// One of them holds the projection at a time, and another takes over when
/// it stops.
pub struct Runner<P> {
    seat: Seat,
    projection: P,
    config: RunnerConfig,
    panics: Panics,
    part: Option<Part>,
}

pub(crate) struct Seat {
    pub(crate) pool: PgPool,
    pub(crate) name: String,
    token: Uuid,
    lease: Duration,
}

impl Seat {
    pub(crate) fn new(pool: PgPool, name: impl Into<String>, lease: Duration) -> Self {
        Seat {
            pool,
            name: name.into(),
            token: Uuid::new_v4(),
            lease,
        }
    }

    pub(crate) async fn release(&self) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE outlast_projection SET lease_token = NULL, lease_until = NULL \
             WHERE name = $1 AND lease_token = $2",
        )
        .bind(&self.name)
        .bind(self.token)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub(crate) async fn claim(&self) -> Result<Option<Position>, sqlx::Error> {
        sqlx::query(
            "INSERT INTO outlast_projection (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
        )
        .bind(&self.name)
        .execute(&self.pool)
        .await?;
        let row = sqlx::query(
            "UPDATE outlast_projection \
                SET lease_token = $2, lease_until = now() + make_interval(secs => $3), updated_at = now() \
              WHERE name = $1 AND (lease_token = $2 OR lease_until IS NULL OR lease_until <= now()) \
          RETURNING transaction_id, position",
        )
        .bind(&self.name)
        .bind(self.token)
        .bind(seconds(self.lease))
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| {
            Ok(Position::from_parts((
                row.try_get("transaction_id")?,
                row.try_get("position")?,
            )))
        })
        .transpose()
    }

    pub(crate) async fn advance(
        &self,
        conn: &mut PgConnection,
        from: Position,
        to: Position,
        applied: u32,
    ) -> Result<bool, sqlx::Error> {
        let moved = sqlx::query(
            "UPDATE outlast_projection \
                SET transaction_id = $5, position = $6, applied = applied + $8, \
                    failed_event = NULL, last_error = NULL, failed_at = NULL, \
                    lease_until = now() + make_interval(secs => $7), updated_at = now() \
              WHERE name = $1 AND lease_token = $2 AND transaction_id = $3 AND position = $4",
        )
        .bind(&self.name)
        .bind(self.token)
        .bind(from.parts().0)
        .bind(from.parts().1)
        .bind(to.parts().0)
        .bind(to.parts().1)
        .bind(seconds(self.lease))
        .bind(i64::from(applied))
        .execute(conn)
        .await?;
        Ok(moved.rows_affected() == 1)
    }

    pub(crate) async fn stop(&self, event: &Recorded, error: &str) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE outlast_projection \
                SET failures = failures + 1, failed_event = $3, last_error = $4, \
                    failed_at = CASE WHEN failed_event = $3 THEN failed_at ELSE now() END, \
                    updated_at = now() \
              WHERE name = $1 AND lease_token = $2",
        )
        .bind(&self.name)
        .bind(self.token)
        .bind(event.id)
        .bind(error)
        .execute(&self.pool)
        .await?;
        Ok(())
    }
}

impl<P: Projection> Runner<P> {
    /// A runner of the projection `name` on `pool`.
    pub fn new(pool: PgPool, name: impl Into<String>, projection: P, config: RunnerConfig) -> Self {
        Runner {
            seat: Seat::new(pool, name, config.lease),
            projection,
            config,
            panics: Panics::default(),
            part: None,
        }
    }

    /// A runner of one part of the projection `name` on `pool`. It keeps
    /// its position under [`Part::name_of`], reads every event and applies
    /// those of the streams its part holds.
    pub fn of_part(
        pool: PgPool,
        name: &str,
        part: Part,
        projection: P,
        config: RunnerConfig,
    ) -> Self {
        Runner {
            part: Some(part),
            ..Runner::new(pool, part.name_of(name), projection, config)
        }
    }

    /// The panics that [`Runner::run`] outlived. Take it before the runner
    /// moves into its task, and serve its count as a metric.
    pub fn panics(&self) -> Panics {
        self.panics.clone()
    }

    /// Takes or keeps the projection, reads one batch after its position and
    /// applies it, each event in a transaction of its own. `None` when
    /// another runner holds the projection or there is no event to read. A
    /// panic of the handler unwinds into the caller.
    pub async fn run_once(&self) -> Result<Option<Outcome>, sqlx::Error> {
        self.step(false).await
    }

    /// Follows the events until `shutdown` completes, then gives the
    /// projection up so that another runner takes it at once.
    ///
    /// A handler that panics is counted in [`Runner::panics`] and treated as
    /// a handler that returned an error.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        crate::worker::run_until(
            self.config.poll_interval,
            shutdown,
            &self.panics,
            || async {
                self.step(true)
                    .await
                    .map(|outcome| outcome.filter(Outcome::moved))
            },
        )
        .await;
        if let Err(error) = self.release().await {
            tracing::warn!(projection = %self.seat.name, %error, "the projection was not given up and waits for its lease to end");
        }
    }

    /// Gives the projection up when this runner holds it.
    pub async fn release(&self) -> Result<(), sqlx::Error> {
        self.seat.release().await
    }

    async fn apply(
        &self,
        conn: &mut PgConnection,
        event: &Recorded,
        outliving_panics: bool,
    ) -> Result<(), BoxError> {
        if outliving_panics {
            self.panics
                .caught(self.projection.apply(conn, event))
                .await?
        } else {
            self.projection.apply(conn, event).await
        }
    }

    async fn unwritten(
        &self,
        event: &Recorded,
        error: sqlx::Error,
    ) -> Result<Option<Outcome>, sqlx::Error> {
        tracing::warn!(projection = %self.seat.name, event = %event.id, %error, "the projection stopped at an event whose transaction the database refused");
        match self.seat.stop(event, &error.to_string()).await {
            Ok(()) => Ok(Some(Outcome::Stopped { event: event.id })),
            Err(_) => Err(error),
        }
    }

    fn takes(&self, event: &Recorded) -> bool {
        self.part.is_none_or(|part| part.holds(&event.stream))
    }

    async fn step(&self, outliving_panics: bool) -> Result<Option<Outcome>, sqlx::Error> {
        let Some(at) = self.seat.claim().await? else {
            return Ok(None);
        };
        let page = read_all(&self.seat.pool, at, self.config.batch).await?;
        if self.config.together {
            self.all_at_once(at, &page, outliving_panics).await
        } else {
            self.one_by_one(at, &page, outliving_panics).await
        }
    }

    async fn all_at_once(
        &self,
        at: Position,
        page: &[Recorded],
        outliving_panics: bool,
    ) -> Result<Option<Outcome>, sqlx::Error> {
        let Some(last) = page.last() else {
            return Ok(None);
        };
        let taken: Vec<Recorded> = page
            .iter()
            .filter(|event| self.takes(event))
            .cloned()
            .collect();
        let events = u32::try_from(taken.len()).unwrap_or(u32::MAX);
        let mut tx = self.seat.pool.begin().await?;
        if let Some(first) = taken.first() {
            let applied = if outliving_panics {
                match self
                    .panics
                    .caught(self.projection.apply_all(&mut tx, &taken))
                    .await
                {
                    Ok(applied) => applied,
                    Err(panicked) => Err(panicked.into()),
                }
            } else {
                self.projection.apply_all(&mut tx, &taken).await
            };
            if let Err(error) = applied {
                tx.rollback().await?;
                tracing::warn!(projection = %self.seat.name, event = %first.id, %error, "the projection stopped at a read its handler refused");
                self.seat.stop(first, &error.to_string()).await?;
                return Ok(Some(Outcome::Stopped { event: first.id }));
            }
        }
        let stopped_at = taken.first().unwrap_or(last);
        let moved = match self.seat.advance(&mut tx, at, last.position, events).await {
            Ok(moved) => moved,
            Err(error) => {
                drop(tx);
                return self.unwritten(stopped_at, error).await;
            }
        };
        if !moved {
            tx.rollback().await?;
            tracing::warn!(projection = %self.seat.name, "the projection was taken over while it applied a read");
            return Ok(Some(Outcome::Fenced));
        }
        if let Err(error) = tx.commit().await {
            return self.unwritten(stopped_at, error).await;
        }
        Ok(Some(Outcome::Applied {
            events,
            position: last.position,
        }))
    }

    async fn one_by_one(
        &self,
        mut at: Position,
        page: &[Recorded],
        outliving_panics: bool,
    ) -> Result<Option<Outcome>, sqlx::Error> {
        let Some(last) = page.last() else {
            return Ok(None);
        };
        let mut applied = 0;
        for event in page.iter().filter(|event| self.takes(event)) {
            let mut tx = self.seat.pool.begin().await?;
            if let Err(error) = self.apply(&mut tx, event, outliving_panics).await {
                tx.rollback().await?;
                tracing::warn!(projection = %self.seat.name, event = %event.id, %error, "the projection stopped at an event its handler refused");
                self.seat.stop(event, &error.to_string()).await?;
                return Ok(Some(Outcome::Stopped { event: event.id }));
            }
            let moved = match self.seat.advance(&mut tx, at, event.position, 1).await {
                Ok(moved) => moved,
                Err(error) => {
                    drop(tx);
                    return self.unwritten(event, error).await;
                }
            };
            if !moved {
                tx.rollback().await?;
                tracing::warn!(projection = %self.seat.name, "the projection was taken over while it applied an event");
                return Ok(Some(Outcome::Fenced));
            }
            if let Err(error) = tx.commit().await {
                return self.unwritten(event, error).await;
            }
            at = event.position;
            applied += 1;
        }
        if at != last.position {
            let mut conn = self.seat.pool.acquire().await?;
            if !self.seat.advance(&mut conn, at, last.position, 0).await? {
                return Ok(Some(Outcome::Fenced));
            }
            at = last.position;
        }
        Ok(Some(Outcome::Applied {
            events: applied,
            position: at,
        }))
    }
}

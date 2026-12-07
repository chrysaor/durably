#![doc = include_str!("../docs/deadline.md")]
#![warn(missing_docs)]

use std::future::Future;
use std::time::Duration;

pub use crate::worker::{Backoff, BoxError, Panicked, Panics};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::types::Json;
use sqlx::{PgConnection, PgExecutor, PgPool};
use uuid::Uuid;

/// The SQL that creates the tables of this module, oldest first. Apply each
/// once, in order, with the migration tool of the application, or take
/// [`crate::migrations`] for the SQL of every module the features turn on.
/// The tables are created in the first schema of the connection's
/// `search_path`.
pub const MIGRATIONS: &[&str] = &[
    include_str!("../migrations/deadline/0001_create_durably_deadline.sql"),
    include_str!("../migrations/deadline/0002_durably_deadline_first_due_at.sql"),
];

/// The identifier of a scheduled deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct DeadlineId(pub Uuid);

/// Schedules a deadline of `kind` that is due `after` from now, by the
/// database clock.
///
/// Pass the caller's transaction as `executor` so that the deadline commits
/// or rolls back with the rest of the caller's work.
pub async fn schedule<'c, P>(
    executor: impl PgExecutor<'c>,
    kind: &str,
    payload: &P,
    after: Duration,
) -> Result<DeadlineId, sqlx::Error>
where
    P: Serialize + ?Sized,
{
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO durably_deadline (id, kind, payload, due_at, first_due_at) \
         VALUES ($1, $2, $3, now() + make_interval(secs => $4), now() + make_interval(secs => $4))",
    )
    .bind(id)
    .bind(kind)
    .bind(Json(payload))
    .bind(after.as_secs_f64())
    .execute(executor)
    .await?;
    Ok(DeadlineId(id))
}

/// Cancels a deadline, failed or not, and returns whether it still existed.
///
/// A deadline whose handler is running when the cancellation commits does
/// not complete: the handler's transaction is rolled back. A deadline that
/// completed first returns `false`.
pub async fn cancel<'c>(
    executor: impl PgExecutor<'c>,
    id: DeadlineId,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query("DELETE FROM durably_deadline WHERE id = $1")
        .bind(id.0)
        .execute(executor)
        .await?;
    Ok(result.rows_affected() == 1)
}

/// Makes a failed deadline due now with all its attempts, and returns
/// whether it was failed. A deadline that did not fail, or is gone, is left
/// as it is and returns `false`, so of two calls for one failed deadline
/// only the first returns `true`.
///
/// The deadline keeps its last error and the time it was first due. Pass
/// the caller's transaction as `executor` to commit the new run with a
/// record of who asked for it.
pub async fn run_again<'c>(
    executor: impl PgExecutor<'c>,
    id: DeadlineId,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "UPDATE durably_deadline \
         SET failed_at = NULL, attempts = 0, due_at = now(), \
             lease_token = NULL, lease_until = NULL \
         WHERE id = $1 AND failed_at IS NOT NULL",
    )
    .bind(id.0)
    .execute(executor)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// A deadline that used all its attempts and does not run again by itself.
#[derive(Clone, Debug, PartialEq)]
pub struct FailedDeadline {
    /// The deadline.
    pub id: DeadlineId,
    /// The kind it was scheduled with.
    pub kind: String,
    /// The payload it was scheduled with.
    pub payload: Value,
    /// The number of attempts made.
    pub attempts: u32,
    /// The error of the last attempt.
    pub last_error: Option<String>,
}

/// The deadlines that did not run when they were due.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Overdue {
    /// The number of deadlines that used all their attempts.
    pub failed: u64,
    /// The time since the oldest deadline that can still run was first due,
    /// by the clock of the database. `None` when none was due yet.
    pub oldest: Option<Duration>,
}

/// Counts the failed deadlines and measures how long ago the oldest deadline
/// that can still run was first due. A retry does not make a deadline
/// younger, so a deadline that keeps failing is overdue since the time it
/// was scheduled for.
pub async fn overdue<'c>(executor: impl PgExecutor<'c>) -> Result<Overdue, sqlx::Error> {
    let (failed, oldest): (i64, Option<f64>) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE failed_at IS NOT NULL), \
                extract(epoch FROM now() - min(LEAST(first_due_at, due_at)) \
                    FILTER (WHERE failed_at IS NULL \
                        AND LEAST(first_due_at, due_at) <= now()))::float8 \
         FROM durably_deadline",
    )
    .fetch_one(executor)
    .await?;
    Ok(Overdue {
        failed: failed.unsigned_abs(),
        oldest: oldest.map(|seconds| Duration::from_secs_f64(seconds.max(0.0))),
    })
}

/// Lists the deadlines that used all their attempts, oldest due first.
pub async fn failed<'c>(executor: impl PgExecutor<'c>) -> Result<Vec<FailedDeadline>, sqlx::Error> {
    let rows: Vec<(Uuid, String, Value, i32, Option<String>)> = sqlx::query_as(
        "SELECT id, kind, payload, attempts, last_error FROM durably_deadline \
         WHERE failed_at IS NOT NULL ORDER BY due_at",
    )
    .fetch_all(executor)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(id, kind, payload, attempts, last_error)| FailedDeadline {
            id: DeadlineId(id),
            kind,
            payload,
            attempts: attempts.unsigned_abs(),
            last_error,
        })
        .collect())
}

/// A deadline that was first due some time ago and is still in the table:
/// one that no worker took, one that waits for its next attempt, or one that
/// used all its attempts.
#[derive(Clone, Debug, PartialEq)]
pub struct LateDeadline {
    /// The deadline.
    pub id: DeadlineId,
    /// The kind it was scheduled with.
    pub kind: String,
    /// The payload it was scheduled with.
    pub payload: Value,
    /// The number of attempts made.
    pub attempts: u32,
    /// The error of the last attempt that failed.
    pub last_error: Option<String>,
    /// The time since it was first due, by the clock of the database.
    pub late: Duration,
    /// Whether it used all its attempts and will not run again.
    pub failed: bool,
}

type LateRow = (Uuid, String, Value, i32, Option<String>, f64, bool);

/// Lists the deadlines that were first due more than `longer_than` ago and
/// the failed ones of any age, the one that was due first at the head, at
/// most `limit` of them. A retry does not take a deadline off the list.
pub async fn late<'c>(
    executor: impl PgExecutor<'c>,
    longer_than: Duration,
    limit: u32,
) -> Result<Vec<LateDeadline>, sqlx::Error> {
    let rows: Vec<LateRow> = sqlx::query_as(
        "SELECT id, kind, payload, attempts, last_error, \
                extract(epoch FROM now() - LEAST(first_due_at, due_at))::float8, \
                failed_at IS NOT NULL \
         FROM durably_deadline \
         WHERE failed_at IS NOT NULL \
            OR LEAST(first_due_at, due_at) <= now() - make_interval(secs => $1) \
         ORDER BY LEAST(first_due_at, due_at), id LIMIT $2",
    )
    .bind(longer_than.as_secs_f64())
    .bind(i64::from(limit))
    .fetch_all(executor)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(id, kind, payload, attempts, last_error, late, failed)| LateDeadline {
                id: DeadlineId(id),
                kind,
                payload,
                attempts: attempts.unsigned_abs(),
                last_error,
                late: Duration::from_secs_f64(late.max(0.0)),
                failed,
            },
        )
        .collect())
}

/// A due deadline, as a handler receives it.
#[derive(Clone, Debug, PartialEq)]
pub struct Deadline {
    /// The deadline.
    pub id: DeadlineId,
    /// The kind it was scheduled with.
    pub kind: String,
    /// The payload it was scheduled with.
    pub payload: Value,
    /// This attempt, counted from 1 across every worker and restart.
    pub attempt: u32,
}

impl Deadline {
    /// Deserializes the payload.
    pub fn payload<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        T::deserialize(&self.payload)
    }
}

/// Runs due deadlines of the kinds it names.
pub trait DeadlineHandler: Send + Sync {
    /// The kinds this handler runs. A worker never takes a deadline of
    /// another kind, so a deadline scheduled by a newer version of the
    /// application waits for a worker that knows it.
    fn kinds(&self) -> Vec<String>;

    /// Runs one deadline in `conn`, a transaction that removes the deadline
    /// when it commits. An error rolls the transaction back and schedules
    /// another attempt. A handler that returns after its lease ended, once
    /// another worker took the deadline over, is rolled back too.
    ///
    /// Do not [`cancel`] the running deadline from its own handler. The
    /// worker would find the deadline gone, take the run for a cancellation
    /// by someone else, and roll it back.
    fn handle(
        &self,
        conn: &mut PgConnection,
        deadline: &Deadline,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// How a [`DeadlineWorker`] takes and retries deadlines.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkerConfig {
    /// How long a worker owns a deadline it took. After that another worker
    /// may take it, and the first worker's result is rejected.
    pub lease: Duration,
    /// How long [`DeadlineWorker::run`] waits when nothing is due.
    pub poll_interval: Duration,
    /// The number of attempts before a deadline is marked failed.
    pub max_attempts: u32,
    /// The delay before each retry.
    pub backoff: Backoff,
}

impl Default for WorkerConfig {
    fn default() -> Self {
        WorkerConfig {
            lease: Duration::from_secs(60),
            poll_interval: Duration::from_secs(1),
            max_attempts: 5,
            backoff: Backoff {
                first: Duration::from_secs(1),
                max: Duration::from_secs(300),
            },
        }
    }
}

/// What [`DeadlineWorker::run_once`] did with the deadline it took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The handler succeeded and the deadline is gone.
    Completed(DeadlineId),
    /// The handler failed and the deadline is due again after `retry_in`.
    Retrying {
        /// The deadline.
        id: DeadlineId,
        /// The attempt that failed.
        attempt: u32,
        /// The delay before the next attempt.
        retry_in: Duration,
    },
    /// The deadline used its last attempt and is marked failed.
    Failed(DeadlineId),
    /// The lease ended and another worker took the deadline, or it was
    /// cancelled, before this worker finished. Its work was rolled back.
    Fenced(DeadlineId),
    /// The handler returned [`Leave`]. Its work was rolled back, the attempt
    /// was given back, and the deadline is due again after `Backoff::first`.
    Left(DeadlineId),
}

/// The error a handler returns to leave a deadline to another worker, for
/// example because the deadline points at data that a newer version of the
/// application wrote and this version cannot read.
///
/// The worker rolls the handler's transaction back, gives the attempt back,
/// and makes the deadline due again after [`Backoff::first`], so that a
/// rolling deployment does not use up the attempts of a deadline.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Leave;

impl std::fmt::Display for Leave {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the handler left the deadline to another worker")
    }
}

impl std::error::Error for Leave {}

/// Takes due deadlines one at a time and runs them through a handler.
///
/// Any number of workers, in any number of processes, can share one table.
pub struct DeadlineWorker<H> {
    pool: PgPool,
    handler: H,
    kinds: Vec<String>,
    config: WorkerConfig,
    panics: Panics,
}

struct Claim {
    deadline: Deadline,
    lease_token: Uuid,
}

impl<H: DeadlineHandler> DeadlineWorker<H> {
    /// A worker that takes deadlines from `pool`.
    pub fn new(pool: PgPool, handler: H, config: WorkerConfig) -> Self {
        let kinds = handler.kinds();
        DeadlineWorker {
            pool,
            handler,
            kinds,
            config,
            panics: Panics::default(),
        }
    }

    /// The panics that [`DeadlineWorker::run`] outlived. Take it before the
    /// worker moves into its task, and serve its count as a metric.
    pub fn panics(&self) -> Panics {
        self.panics.clone()
    }

    /// Takes one due deadline, if there is one, and runs it. A panic of the
    /// handler unwinds into the caller, and the deadline waits for its lease
    /// to end.
    pub async fn run_once(&self) -> Result<Option<Outcome>, sqlx::Error> {
        self.step(false).await
    }

    async fn step(&self, outliving_panics: bool) -> Result<Option<Outcome>, sqlx::Error> {
        let Some(claim) = self.claim().await? else {
            return Ok(None);
        };
        let id = claim.deadline.id;
        if claim.deadline.attempt > self.config.max_attempts {
            return self
                .fail(&claim, "the lease of the last attempt ended")
                .await
                .map(Some);
        }
        let mut tx = self.pool.begin().await?;
        if let Err(error) = self
            .handle(&mut tx, &claim.deadline, outliving_panics)
            .await
        {
            tx.rollback().await?;
            if error.is::<Leave>() {
                return self.leave(&claim).await.map(Some);
            }
            tracing::warn!(deadline = %id.0, attempt = claim.deadline.attempt, %error, "deadline handler failed");
            return self
                .retry_or_fail(&claim, &error.to_string())
                .await
                .map(Some);
        }
        let done = sqlx::query("DELETE FROM durably_deadline WHERE id = $1 AND lease_token = $2")
            .bind(id.0)
            .bind(claim.lease_token)
            .execute(&mut *tx)
            .await?;
        if done.rows_affected() == 1 {
            tx.commit().await?;
            Ok(Some(Outcome::Completed(id)))
        } else {
            tx.rollback().await?;
            tracing::warn!(deadline = %id.0, "deadline was taken over or cancelled while it ran");
            Ok(Some(Outcome::Fenced(id)))
        }
    }

    /// Runs deadlines until `shutdown` completes.
    ///
    /// A handler that panics is counted in [`DeadlineWorker::panics`], its
    /// transaction is rolled back, and its deadline is retried as if the
    /// handler had returned an error. A panic anywhere else in a step is
    /// counted too, and the deadline it had taken waits for its lease to
    /// end. Either way the worker goes on.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        crate::worker::run_until(self.config.poll_interval, shutdown, &self.panics, || {
            self.step(true)
        })
        .await;
    }

    async fn handle(
        &self,
        conn: &mut PgConnection,
        deadline: &Deadline,
        outliving_panics: bool,
    ) -> Result<(), BoxError> {
        if outliving_panics {
            self.panics
                .caught(self.handler.handle(conn, deadline))
                .await?
        } else {
            self.handler.handle(conn, deadline).await
        }
    }

    async fn claim(&self) -> Result<Option<Claim>, sqlx::Error> {
        let lease_token = Uuid::new_v4();
        let row: Option<(Uuid, String, Value, i32)> = sqlx::query_as(
            "UPDATE durably_deadline d \
             SET lease_token = $1, lease_until = now() + make_interval(secs => $2), \
                 attempts = d.attempts + 1 \
             WHERE d.id = ( \
                 SELECT id FROM durably_deadline \
                 WHERE failed_at IS NULL AND due_at <= now() AND kind = ANY($3) \
                   AND (lease_until IS NULL OR lease_until <= now()) \
                 ORDER BY due_at LIMIT 1 FOR UPDATE SKIP LOCKED) \
             RETURNING d.id, d.kind, d.payload, d.attempts",
        )
        .bind(lease_token)
        .bind(self.config.lease.as_secs_f64())
        .bind(&self.kinds)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.map(|(id, kind, payload, attempts)| Claim {
            deadline: Deadline {
                id: DeadlineId(id),
                kind,
                payload,
                attempt: attempts.unsigned_abs(),
            },
            lease_token,
        }))
    }

    async fn retry_or_fail(&self, claim: &Claim, error: &str) -> Result<Outcome, sqlx::Error> {
        let attempt = claim.deadline.attempt;
        if attempt >= self.config.max_attempts {
            return self.fail(claim, error).await;
        }
        let retry_in = self.config.backoff.delay(attempt);
        let updated = sqlx::query(
            "UPDATE durably_deadline \
             SET due_at = now() + make_interval(secs => $3), last_error = $4, \
                 lease_token = NULL, lease_until = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(claim.deadline.id.0)
        .bind(claim.lease_token)
        .bind(retry_in.as_secs_f64())
        .bind(error)
        .execute(&self.pool)
        .await?;
        Ok(if updated.rows_affected() == 1 {
            Outcome::Retrying {
                id: claim.deadline.id,
                attempt,
                retry_in,
            }
        } else {
            Outcome::Fenced(claim.deadline.id)
        })
    }

    async fn leave(&self, claim: &Claim) -> Result<Outcome, sqlx::Error> {
        let updated = sqlx::query(
            "UPDATE durably_deadline \
             SET due_at = now() + make_interval(secs => $3), attempts = attempts - 1, \
                 lease_token = NULL, lease_until = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(claim.deadline.id.0)
        .bind(claim.lease_token)
        .bind(self.config.backoff.first.as_secs_f64())
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 1 {
            tracing::info!(deadline = %claim.deadline.id.0, kind = claim.deadline.kind, "deadline left to another worker");
            Ok(Outcome::Left(claim.deadline.id))
        } else {
            Ok(Outcome::Fenced(claim.deadline.id))
        }
    }

    async fn fail(&self, claim: &Claim, error: &str) -> Result<Outcome, sqlx::Error> {
        let updated = sqlx::query(
            "UPDATE durably_deadline \
             SET failed_at = now(), last_error = $3, attempts = LEAST(attempts, $4), \
                 lease_token = NULL, lease_until = NULL \
             WHERE id = $1 AND lease_token = $2",
        )
        .bind(claim.deadline.id.0)
        .bind(claim.lease_token)
        .bind(error)
        .bind(i32::try_from(self.config.max_attempts).unwrap_or(i32::MAX))
        .execute(&self.pool)
        .await?;
        if updated.rows_affected() == 1 {
            tracing::error!(deadline = %claim.deadline.id.0, attempts = claim.deadline.attempt, error, "deadline failed for good");
            Ok(Outcome::Failed(claim.deadline.id))
        } else {
            Ok(Outcome::Fenced(claim.deadline.id))
        }
    }
}

#![doc = include_str!("../docs/outbox.md")]
#![warn(missing_docs)]

use std::future::Future;
use std::pin::pin;
use std::time::Duration;

pub use crate::worker::{Backoff, BoxError, Panicked, Panics};
use futures_util::FutureExt;
use futures_util::stream::{FuturesUnordered, StreamExt};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::types::Json;
use sqlx::{PgExecutor, PgPool};
use uuid::Uuid;

/// The SQL that creates the tables of this module, oldest first. Apply each
/// once, in order, with the migration tool of the application, or take
/// [`crate::migrations`] for the SQL of every module the features turn on.
/// The tables are created in the first schema of the connection's
/// `search_path`.
pub const MIGRATIONS: &[&str] = &[
    include_str!("../migrations/outbox/0001_create_outlast_outbox.sql"),
    include_str!("../migrations/outbox/0002_outlast_outbox_published_at.sql"),
];

/// The places where a test can stop a [`Dispatcher`], compiled only with the
/// feature `failpoints`. Each is the name of a fail point of the
/// `fail-parallel` crate, looked up in the registry given to
/// [`Dispatcher::with_failpoints`].
#[cfg(feature = "failpoints")]
pub mod failpoints {
    pub use fail_parallel::FailPointRegistry;

    /// Before the dispatcher takes a message.
    pub const BEFORE_CLAIM: &str = "outbox-before-claim";
    /// The lease is committed and the transport is not called yet.
    pub const BEFORE_SEND: &str = "outbox-before-send";
    /// The transport sent the message and the message is still in the outbox.
    pub const AFTER_SEND: &str = "outbox-after-send";
    /// The delete of the sent message is committed.
    pub const AFTER_DELETE: &str = "outbox-after-delete";
    /// The transport failed and the retry is not stored yet.
    pub const BEFORE_RETRY: &str = "outbox-before-retry";
    /// The retry of the failed message is committed.
    pub const AFTER_RETRY: &str = "outbox-after-retry";

    /// Every fail point of this module, in the order a dispatcher passes them.
    pub const ALL: &[&str] = &[
        BEFORE_CLAIM,
        BEFORE_SEND,
        AFTER_SEND,
        AFTER_DELETE,
        BEFORE_RETRY,
        AFTER_RETRY,
    ];
}

#[cfg(feature = "failpoints")]
macro_rules! failpoint {
    ($dispatcher:expr, $name:ident) => {
        fail_parallel::fail_point!($dispatcher.failpoints.clone(), failpoints::$name)
    };
}

#[cfg(not(feature = "failpoints"))]
macro_rules! failpoint {
    ($dispatcher:expr, $name:ident) => {};
}

/// The messages that are not sent yet.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Waiting {
    /// The number of messages in the outbox.
    pub messages: u64,
    /// The time since the oldest of them was published, by the clock of the
    /// database. `None` when the outbox is empty.
    pub oldest: Option<Duration>,
}

/// Counts the messages that are not sent yet and measures how long the
/// oldest has waited. A retry does not make a message younger.
pub async fn waiting<'c>(executor: impl PgExecutor<'c>) -> Result<Waiting, sqlx::Error> {
    let (messages, oldest): (i64, Option<f64>) = sqlx::query_as(
        "SELECT count(*), extract(epoch FROM now() - min(published_at))::float8 \
         FROM outlast_outbox",
    )
    .fetch_one(executor)
    .await?;
    Ok(Waiting {
        messages: messages.unsigned_abs(),
        oldest: oldest.map(|seconds| Duration::from_secs_f64(seconds.max(0.0))),
    })
}

/// A message that was published some time ago and is not sent yet.
#[derive(Clone, Debug, PartialEq)]
pub struct LateMessage {
    /// The id that [`publish`] returned.
    pub id: Uuid,
    /// The key it was published for.
    pub key: String,
    /// The kind it was published with.
    pub kind: String,
    /// The payload it was published with.
    pub payload: Value,
    /// The number of sends that were tried.
    pub attempts: u32,
    /// The error of the last send that failed.
    pub last_error: Option<String>,
    /// The time since it was published, by the clock of the database.
    pub waited: Duration,
}

type LateRow = (Uuid, String, String, Value, i32, Option<String>, f64);

/// Lists the messages that were published more than `longer_than` ago and
/// are not sent yet, the oldest at the head, at most `limit` of them.
pub async fn late<'c>(
    executor: impl PgExecutor<'c>,
    longer_than: Duration,
    limit: u32,
) -> Result<Vec<LateMessage>, sqlx::Error> {
    let rows: Vec<LateRow> = sqlx::query_as(
        "SELECT message_id, key, kind, payload, attempts, last_error, \
                extract(epoch FROM now() - published_at)::float8 \
         FROM outlast_outbox \
         WHERE published_at <= now() - make_interval(secs => $1) \
         ORDER BY published_at, id LIMIT $2",
    )
    .bind(longer_than.as_secs_f64())
    .bind(i64::from(limit))
    .fetch_all(executor)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(id, key, kind, payload, attempts, last_error, waited)| LateMessage {
                id,
                key,
                kind,
                payload,
                attempts: attempts.unsigned_abs(),
                last_error,
                waited: Duration::from_secs_f64(waited.max(0.0)),
            },
        )
        .collect())
}

/// Deletes a message that is not sent yet, so that it is never sent and the
/// next message of its key can go, and returns whether it did.
///
/// A message that a dispatcher is sending is left as it is and returns
/// `false`, like a message that is gone: cancel it once its send failed or
/// its lease ended. Sends that failed before may have reached the receiver.
/// Pass the caller's transaction as `executor` to commit the cancellation
/// with a record of who asked for it.
pub async fn cancel<'c>(executor: impl PgExecutor<'c>, id: Uuid) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "DELETE FROM outlast_outbox \
         WHERE message_id = $1 AND (lease_until IS NULL OR lease_until <= now())",
    )
    .bind(id)
    .execute(executor)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// Stores a message of `kind` for `key` and returns its message id.
///
/// Pass the caller's transaction as `executor` so that the message commits
/// or rolls back with the rest of the caller's work. Publishing takes a
/// transaction-scoped lock on `key`, so two transactions publishing for the
/// same key commit one after the other, and the order of their messages is
/// the order of their commits.
pub async fn publish<'c, P>(
    executor: impl PgExecutor<'c>,
    key: &str,
    kind: &str,
    payload: &P,
) -> Result<Uuid, sqlx::Error>
where
    P: Serialize + ?Sized,
{
    let message_id = Uuid::new_v4();
    sqlx::query(
        "WITH key_lock AS (SELECT pg_advisory_xact_lock(hashtextextended('outlast_outbox:' || $1, 0))) \
         INSERT INTO outlast_outbox (message_id, key, kind, payload) \
         SELECT $2, $1, $3, $4 FROM key_lock",
    )
    .bind(key)
    .bind(message_id)
    .bind(kind)
    .bind(Json(payload))
    .execute(executor)
    .await?;
    Ok(message_id)
}

/// A stored message, as a transport receives it.
#[derive(Clone, Debug, PartialEq)]
pub struct Message {
    /// The id [`publish`] returned. A message delivered twice carries the
    /// same id both times, so a consumer can drop the repeat.
    pub id: Uuid,
    /// The key it was published for.
    pub key: String,
    /// The kind it was published with.
    pub kind: String,
    /// The payload it was published with.
    pub payload: Value,
    /// This attempt, counted from 1 across every dispatcher and restart.
    pub attempt: u32,
}

impl Message {
    /// Deserializes the payload.
    pub fn payload<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        T::deserialize(&self.payload)
    }
}

/// Sends messages of the kinds it names to the outside world.
pub trait Transport: Send + Sync {
    /// The kinds this transport sends. A dispatcher never takes a message of
    /// another kind, so a message published by a newer version of the
    /// application waits for a dispatcher that knows it, and so do the later
    /// messages of its key.
    fn kinds(&self) -> Vec<String>;

    /// Sends one message. An error schedules another attempt after a delay,
    /// and the later messages of its key wait for it.
    fn send(&self, message: &Message) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// How a [`Dispatcher`] takes and retries messages.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DispatcherConfig {
    /// How long a dispatcher owns a message it took. After that another
    /// dispatcher may take it, and the first dispatcher's result is rejected.
    pub lease: Duration,
    /// How long [`Dispatcher::run`] waits when nothing can be sent.
    pub poll_interval: Duration,
    /// The delay before each retry. A message is retried until it is sent.
    pub backoff: Backoff,
    /// How many messages [`Dispatcher::run`] sends at the same time, each of
    /// another key. 0 counts as 1.
    pub concurrency: usize,
}

impl Default for DispatcherConfig {
    fn default() -> Self {
        DispatcherConfig {
            lease: Duration::from_secs(60),
            poll_interval: Duration::from_millis(500),
            backoff: Backoff {
                first: Duration::from_secs(1),
                max: Duration::from_secs(60),
            },
            concurrency: 1,
        }
    }
}

/// Tells a [`Dispatcher`] that runs in this process to look for messages
/// now, without waiting for its poll interval. Every clone tells the same
/// dispatcher.
#[derive(Clone, Debug)]
pub struct Wake(std::sync::Arc<tokio::sync::Notify>);

impl Wake {
    /// Call it after the transaction that published has committed. Telling
    /// a dispatcher that is busy, or telling it twice, costs nothing.
    pub fn wake(&self) {
        self.0.notify_one();
    }
}

/// What [`Dispatcher::run_once`] did with the message it took.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The transport sent the message and it is gone from the outbox.
    Delivered(Uuid),
    /// The transport failed and the message is retried after `retry_in`.
    Retrying {
        /// The message.
        id: Uuid,
        /// The attempt that failed.
        attempt: u32,
        /// The delay before the next attempt.
        retry_in: Duration,
    },
    /// The lease ended and another dispatcher took the message before this
    /// one finished. The message may have been sent by both.
    Fenced(Uuid),
}

/// Takes the oldest message of a key, one at a time, and sends it.
///
/// Any number of dispatchers, in any number of processes, can share one
/// table. At most one message per key is in flight.
pub struct Dispatcher<T> {
    pool: PgPool,
    transport: T,
    kinds: Vec<String>,
    config: DispatcherConfig,
    panics: Panics,
    wake: Wake,
    #[cfg(feature = "failpoints")]
    failpoints: std::sync::Arc<failpoints::FailPointRegistry>,
}

struct Claim {
    row: i64,
    message: Message,
    lease_token: Uuid,
}

const BY_INDEX: &str = "SELECT set_config('enable_seqscan', 'off', true), \
                               set_config('enable_bitmapscan', 'off', true), \
                               set_config('enable_sort', 'off', true), \
                               set_config('enable_hashjoin', 'off', true), \
                               set_config('enable_mergejoin', 'off', true)";

async fn by_index(tx: &mut sqlx::PgTransaction<'_>) -> Result<(), sqlx::Error> {
    sqlx::query(BY_INDEX).execute(&mut **tx).await.map(|_| ())
}

struct Finished {
    row: i64,
    lease_token: Uuid,
    retry: Option<(f64, String)>,
}

impl<T: Transport> Dispatcher<T> {
    /// A dispatcher that takes messages from `pool`.
    pub fn new(pool: PgPool, transport: T, config: DispatcherConfig) -> Self {
        let kinds = transport.kinds();
        Dispatcher {
            pool,
            transport,
            kinds,
            config,
            panics: Panics::default(),
            wake: Wake(Default::default()),
            #[cfg(feature = "failpoints")]
            failpoints: Default::default(),
        }
    }

    /// The panics that [`Dispatcher::run`] outlived. Take it before the
    /// dispatcher moves into its task, and serve its count as a metric.
    pub fn panics(&self) -> Panics {
        self.panics.clone()
    }

    /// The handle that tells this dispatcher to look for messages now. Take
    /// it before the dispatcher moves into its task.
    pub fn wake(&self) -> Wake {
        self.wake.clone()
    }

    /// Stops this dispatcher where `registry` says, at the places that
    /// [`failpoints`] names.
    #[cfg(feature = "failpoints")]
    pub fn with_failpoints(
        mut self,
        registry: std::sync::Arc<failpoints::FailPointRegistry>,
    ) -> Self {
        self.failpoints = registry;
        self
    }

    /// Takes one message that can be sent, if there is one, and sends it. A
    /// panic of the transport unwinds into the caller, and the message waits
    /// for its lease to end.
    pub async fn run_once(&self) -> Result<Option<Outcome>, sqlx::Error> {
        self.step(false).await
    }

    async fn step(&self, outliving_panics: bool) -> Result<Option<Outcome>, sqlx::Error> {
        failpoint!(self, BEFORE_CLAIM);
        let mut tx = self.pool.begin().await?;
        by_index(&mut tx).await?;
        let claim = self.claim(&mut *tx, 1).await?.pop();
        tx.commit().await?;
        let Some(claim) = claim else {
            return Ok(None);
        };
        failpoint!(self, BEFORE_SEND);
        let id = claim.message.id;
        let outcome = match self.send(&claim.message, outliving_panics).await {
            Ok(()) => {
                failpoint!(self, AFTER_SEND);
                let deleted =
                    sqlx::query("DELETE FROM outlast_outbox WHERE id = $1 AND lease_token = $2")
                        .bind(claim.row)
                        .bind(claim.lease_token)
                        .execute(&self.pool)
                        .await?;
                failpoint!(self, AFTER_DELETE);
                (deleted.rows_affected() == 1).then_some(Outcome::Delivered(id))
            }
            Err(error) => {
                failpoint!(self, BEFORE_RETRY);
                let attempt = claim.message.attempt;
                tracing::warn!(message = %id, attempt, %error, "outbox transport failed");
                let retry_in = self.config.backoff.delay(attempt);
                let updated = sqlx::query(
                    "UPDATE outlast_outbox \
                     SET available_at = now() + make_interval(secs => $3), last_error = $4, \
                         lease_token = NULL, lease_until = NULL \
                     WHERE id = $1 AND lease_token = $2",
                )
                .bind(claim.row)
                .bind(claim.lease_token)
                .bind(retry_in.as_secs_f64())
                .bind(error.to_string())
                .execute(&self.pool)
                .await?;
                failpoint!(self, AFTER_RETRY);
                (updated.rows_affected() == 1).then_some(Outcome::Retrying {
                    id,
                    attempt,
                    retry_in,
                })
            }
        };
        Ok(Some(outcome.unwrap_or_else(|| {
            tracing::warn!(message = %id, "outbox message was taken over while it was sent");
            Outcome::Fenced(id)
        })))
    }

    /// Sends messages until `shutdown` completes, as many at the same time
    /// as [`DispatcherConfig::concurrency`] says and never two of one key.
    ///
    /// The messages that were sent are deleted, the ones that failed get
    /// their retry and the next ones are taken in one transaction, so a
    /// dispatcher that sends many messages writes far fewer transactions
    /// than messages. A message that was sent stays in the outbox until that
    /// transaction commits, and the next message of its key waits for it.
    ///
    /// A transport that panics is counted in [`Dispatcher::panics`], and its
    /// message is retried as if the send had returned an error. A panic
    /// anywhere else is counted too, and the messages it had taken wait for
    /// their lease to end. Either way the dispatcher goes on. A send that
    /// has started always finishes, and its result is stored, before `run`
    /// returns.
    pub async fn run(&self, shutdown: impl Future<Output = ()>) {
        let concurrency = self.config.concurrency.max(1);
        let mut shutdown = pin!(shutdown);
        let mut sending = FuturesUnordered::new();
        let mut finished: Vec<Finished> = Vec::new();
        let mut stopping = false;
        let mut waits = false;
        loop {
            if waits {
                tokio::select! {
                    biased;
                    () = &mut shutdown, if !stopping => stopping = true,
                    Some(done) = sending.next() => finished.extend(done),
                    () = self.wake.0.notified(), if !stopping => {}
                    () = tokio::time::sleep(self.config.poll_interval) => {}
                }
            }
            if !stopping && shutdown.as_mut().now_or_never().is_some() {
                stopping = true;
            }
            while let Some(Some(done)) = sending.next().now_or_never() {
                finished.extend(done);
            }
            let free = if stopping {
                0
            } else {
                concurrency - sending.len()
            };
            let mut meanwhile = Vec::new();
            let stored = {
                let mut storing = pin!(self.panics.caught(self.round(&finished, free)));
                loop {
                    tokio::select! {
                        stored = &mut storing => break stored,
                        Some(done) = sending.next() => meanwhile.extend(done),
                    }
                }
            };
            let taken = match stored {
                Ok(Ok(taken)) => {
                    finished.clear();
                    Some(taken)
                }
                Ok(Err(error)) => {
                    tracing::warn!(%error, "outlast worker step failed");
                    None
                }
                Err(_) => None,
            };
            finished.append(&mut meanwhile);
            if stopping && sending.is_empty() && (finished.is_empty() || taken.is_none()) {
                return;
            }
            waits = finished.is_empty() || taken.is_none();
            for claim in taken.into_iter().flatten() {
                sending.push(self.carry(claim));
            }
        }
    }

    async fn carry(&self, claim: Claim) -> Option<Finished> {
        let sent = self
            .panics
            .caught(async {
                failpoint!(self, BEFORE_SEND);
                let sent = self.send(&claim.message, true).await;
                if sent.is_ok() {
                    failpoint!(self, AFTER_SEND);
                } else {
                    failpoint!(self, BEFORE_RETRY);
                }
                sent
            })
            .await
            .ok()?;
        let retry = sent.err().map(|error| {
            let (id, attempt) = (claim.message.id, claim.message.attempt);
            tracing::warn!(message = %id, attempt, %error, "outbox transport failed");
            (
                self.config.backoff.delay(attempt).as_secs_f64(),
                error.to_string(),
            )
        });
        Some(Finished {
            row: claim.row,
            lease_token: claim.lease_token,
            retry,
        })
    }

    async fn round(&self, finished: &[Finished], free: usize) -> Result<Vec<Claim>, sqlx::Error> {
        if finished.is_empty() && free == 0 {
            return Ok(Vec::new());
        }
        failpoint!(self, BEFORE_CLAIM);
        let (failed, sent): (Vec<&Finished>, Vec<&Finished>) =
            finished.iter().partition(|done| done.retry.is_some());
        let mut tx = self.pool.begin().await?;
        by_index(&mut tx).await?;
        let mut stored = 0;
        if !sent.is_empty() {
            stored += sqlx::query(
                "DELETE FROM outlast_outbox o \
                 USING unnest($1::bigint[], $2::uuid[]) AS sent(id, lease_token) \
                 WHERE o.id = sent.id AND o.lease_token = sent.lease_token",
            )
            .bind(sent.iter().map(|done| done.row).collect::<Vec<_>>())
            .bind(sent.iter().map(|done| done.lease_token).collect::<Vec<_>>())
            .execute(&mut *tx)
            .await?
            .rows_affected();
        }
        if !failed.is_empty() {
            let (retry_in, errors): (Vec<f64>, Vec<&str>) = failed
                .iter()
                .filter_map(|done| done.retry.as_ref())
                .map(|(retry_in, error)| (*retry_in, error.as_str()))
                .unzip();
            stored += sqlx::query(
                "UPDATE outlast_outbox o \
                 SET available_at = now() + make_interval(secs => failed.retry_in), \
                     last_error = failed.error, lease_token = NULL, lease_until = NULL \
                 FROM unnest($1::bigint[], $2::uuid[], $3::float8[], $4::text[]) \
                      AS failed(id, lease_token, retry_in, error) \
                 WHERE o.id = failed.id AND o.lease_token = failed.lease_token",
            )
            .bind(failed.iter().map(|done| done.row).collect::<Vec<_>>())
            .bind(
                failed
                    .iter()
                    .map(|done| done.lease_token)
                    .collect::<Vec<_>>(),
            )
            .bind(retry_in)
            .bind(errors)
            .execute(&mut *tx)
            .await?
            .rows_affected();
        }
        let claims = if free == 0 {
            Vec::new()
        } else {
            self.claim(&mut *tx, free).await?
        };
        tx.commit().await?;
        if !sent.is_empty() {
            failpoint!(self, AFTER_DELETE);
        }
        if !failed.is_empty() {
            failpoint!(self, AFTER_RETRY);
        }
        let taken_over = finished.len() as u64 - stored;
        if taken_over > 0 {
            tracing::warn!(
                messages = taken_over,
                "outbox messages were taken over while they were sent"
            );
        }
        Ok(claims)
    }

    async fn send(&self, message: &Message, outliving_panics: bool) -> Result<(), BoxError> {
        if outliving_panics {
            self.panics.caught(self.transport.send(message)).await?
        } else {
            self.transport.send(message).await
        }
    }

    async fn claim(
        &self,
        executor: impl PgExecutor<'_>,
        at_most: usize,
    ) -> Result<Vec<Claim>, sqlx::Error> {
        let lease_token = Uuid::new_v4();
        let rows: Vec<(i64, Uuid, String, String, Value, i32)> = sqlx::query_as(
            "WITH head AS MATERIALIZED ( \
                 SELECT h.id FROM outlast_outbox h \
                 WHERE h.kind = ANY($3) AND h.available_at <= now() \
                   AND (h.lease_until IS NULL OR h.lease_until <= now()) \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM outlast_outbox e WHERE e.key = h.key AND e.id < h.id) \
                 ORDER BY h.id LIMIT $4 FOR UPDATE SKIP LOCKED) \
             UPDATE outlast_outbox o \
             SET lease_token = $1, lease_until = now() + make_interval(secs => $2), \
                 attempts = o.attempts + 1 \
             FROM head WHERE o.id = head.id \
             RETURNING o.id, o.message_id, o.key, o.kind, o.payload, o.attempts",
        )
        .bind(lease_token)
        .bind(self.config.lease.as_secs_f64())
        .bind(&self.kinds)
        .bind(i64::try_from(at_most).unwrap_or(i64::MAX))
        .fetch_all(executor)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(row, id, key, kind, payload, attempts)| Claim {
                row,
                message: Message {
                    id,
                    key,
                    kind,
                    payload,
                    attempt: attempts.unsigned_abs(),
                },
                lease_token,
            })
            .collect())
    }
}

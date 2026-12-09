#![doc = include_str!("../docs/saga.md")]
#![warn(missing_docs)]

use std::fmt;
use std::future::Future;
use std::time::Duration;

use crate::deadline::{Deadline, DeadlineHandler, DeadlineId, Leave};
use crate::inbox::Receipt;
pub use crate::worker::BoxError;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::types::Json;
use sqlx::{PgConnection, PgTransaction};
use uuid::Uuid;

/// The SQL that creates the table of this module, oldest first. Apply each
/// once, in order, with the migration tool of the application, after the
/// `MIGRATIONS` of [`outbox`](crate::outbox), [`inbox`](crate::inbox) and
/// [`deadline`](crate::deadline), or take [`crate::migrations`], which puts
/// them in that order.
/// The table is created in the first schema of the connection's
/// `search_path`.
pub const MIGRATIONS: &[&str] = &[
    include_str!("../migrations/saga/0001_create_outlast_saga.sql"),
    include_str!("../migrations/saga/0002_index_outlast_saga_ended_at.sql"),
];

/// The places where a test can stop a step of a saga, compiled only with the
/// feature `failpoints`. Each is the name of a fail point of the
/// `fail-parallel` crate, looked up in the registry that
/// [`Saga::failpoints`] returns. A step runs in the caller's transaction, so
/// every one of them is before the commit.
#[cfg(feature = "failpoints")]
pub mod failpoints {
    pub use fail_parallel::FailPointRegistry;

    /// The instance is locked and the step is decided, and nothing of it is
    /// written yet.
    pub const BEFORE_STEP: &str = "saga-before-step";
    /// [`Saga::perform`](super::Saga::perform) ran every effect of the step.
    pub const AFTER_EFFECTS: &str = "saga-after-effects";
    /// The commands of the step are in the outbox.
    pub const AFTER_COMMANDS: &str = "saga-after-commands";
    /// The deadline and the state are written, and the caller has not
    /// committed yet.
    pub const AFTER_STEP: &str = "saga-after-step";

    /// Every fail point of this module, in the order a step passes them.
    pub const ALL: &[&str] = &[BEFORE_STEP, AFTER_EFFECTS, AFTER_COMMANDS, AFTER_STEP];
}

#[cfg(feature = "failpoints")]
macro_rules! failpoint {
    ($saga:expr, $name:ident) => {
        fail_parallel::fail_point!($saga.failpoints(), failpoints::$name)
    };
}

#[cfg(not(feature = "failpoints"))]
macro_rules! failpoint {
    ($saga:expr, $name:ident) => {};
}

/// A saga: a state machine whose instances are stored in `outlast_saga`, one
/// row per instance, and moved one step at a time by [`deliver`] and by
/// [`Timeouts`].
///
/// `start`, `handle` and `timeout` decide. They read nothing and write
/// nothing, and return a [`Step`] that says what to do. The crate does it in
/// the transaction of the step: `perform` runs each effect, each command
/// goes to the outbox, the deadline is set or cancelled, and the state is
/// stored.
pub trait Saga: Send + Sync {
    /// The name of the saga, stored with each instance. Two versions of the
    /// application that run the same saga must use the same kind.
    const KIND: &'static str;

    /// The state of an instance, usually an enum with a variant per step. It
    /// is stored as `jsonb`. A state that this version cannot deserialize,
    /// such as a variant that a newer version added, leaves the instance
    /// untouched.
    type State: Serialize + DeserializeOwned + Send + Sync;

    /// What [`deliver`] hands to the saga, usually an enum with a variant per
    /// event or reply that the saga waits for.
    type Message: Sync;

    /// A change that the saga makes to the application's own tables, run by
    /// [`Saga::perform`] in the transaction of the step.
    type Effect: Send;

    /// The instance that `message` belongs to, such as the id of a request
    /// that every message of the saga carries.
    fn id(&self, message: &Self::Message) -> String;

    /// Starts an instance for a message whose instance does not exist, or
    /// returns `None` to drop the message.
    fn start(&self, message: &Self::Message) -> Option<Step<Self::State, Self::Effect>>;

    /// Moves a running instance on a message.
    fn handle(
        &self,
        state: Self::State,
        message: &Self::Message,
    ) -> Step<Self::State, Self::Effect>;

    /// Moves a running instance when its deadline is due.
    fn timeout(&self, state: Self::State) -> Step<Self::State, Self::Effect>;

    /// Runs one effect in `conn`, the transaction of the step. An error rolls
    /// the whole step back.
    fn perform(
        &self,
        conn: &mut PgConnection,
        effect: Self::Effect,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;

    /// The registry that says where a step of this saga stops, at the places
    /// that [`failpoints`] names. The default stops nowhere.
    #[cfg(feature = "failpoints")]
    fn failpoints(&self) -> std::sync::Arc<failpoints::FailPointRegistry> {
        std::sync::Arc::default()
    }
}

/// What a saga does in one step: the state it goes to, whether the instance
/// ends, the effects it performs, the commands it sends, and what happens to
/// its deadline.
///
/// An instance has at most one deadline. A step keeps it unless it calls
/// [`Step::deadline`] or [`Step::clear_deadline`], and the end of the
/// instance cancels it.
#[must_use]
pub struct Step<S, E> {
    state: S,
    ends: bool,
    effects: Vec<E>,
    commands: Vec<(String, Result<Value, serde_json::Error>)>,
    deadline: DeadlineChange,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DeadlineChange {
    Keep,
    Set(Duration),
    Clear,
}

impl<S, E> Step<S, E> {
    /// Goes to `state` and keeps waiting. Return the state you received to
    /// ignore a message.
    pub fn to(state: S) -> Self {
        Step {
            state,
            ends: false,
            effects: Vec::new(),
            commands: Vec::new(),
            deadline: DeadlineChange::Keep,
        }
    }

    /// Goes to `state` and ends the instance. Its deadline is cancelled, and
    /// any message that arrives later is dropped.
    pub fn end(state: S) -> Self {
        Step {
            ends: true,
            ..Step::to(state)
        }
    }

    /// Adds an effect, which [`Saga::perform`] runs in the step's
    /// transaction, in the order they were added.
    pub fn effect(mut self, effect: E) -> Self {
        self.effects.push(effect);
        self
    }

    /// Adds a command, stored in the outbox under the instance id as its key,
    /// so the commands of one instance are sent in order.
    pub fn send<P: Serialize + ?Sized>(mut self, kind: &str, payload: &P) -> Self {
        self.commands
            .push((kind.to_owned(), serde_json::to_value(payload)));
        self
    }

    /// Sets the deadline of the instance to `after` from now, by the database
    /// clock, and cancels the one it had.
    pub fn deadline(mut self, after: Duration) -> Self {
        self.deadline = DeadlineChange::Set(after);
        self
    }

    /// Cancels the deadline of the instance.
    pub fn clear_deadline(mut self) -> Self {
        self.deadline = DeadlineChange::Clear;
        self
    }
}

/// What [`deliver`] did with a message.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Delivery {
    /// The message started an instance.
    Started,
    /// A running instance took a step on the message.
    Handled,
    /// The instance already received this message id. Nothing changed.
    Duplicate,
    /// No instance exists and [`Saga::start`] returned `None`. The message
    /// is recorded as received and dropped.
    NotStarted,
    /// The instance has ended. The message is recorded as received and
    /// dropped.
    Ended,
}

/// Why a step failed. The caller rolls its transaction back, so the step
/// leaves nothing, and the message can be delivered again.
#[derive(Debug)]
pub enum Error {
    /// A query failed.
    Database(sqlx::Error),
    /// The stored state does not deserialize into [`Saga::State`], usually
    /// because a newer version of the application wrote it. Leave the
    /// message for a newer worker: do not acknowledge it.
    UnknownState {
        /// The kind of the instance.
        kind: &'static str,
        /// The id of the instance.
        id: String,
        /// Why the state did not deserialize.
        source: serde_json::Error,
    },
    /// The new state or a command does not serialize.
    Serialize(serde_json::Error),
    /// [`Saga::perform`] failed.
    Effect(BoxError),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Database(error) => write!(f, "saga database error: {error}"),
            Error::UnknownState { kind, id, source } => {
                write!(
                    f,
                    "saga {kind} {id} is in a state this version cannot read: {source}"
                )
            }
            Error::Serialize(error) => write!(f, "saga value cannot be serialized: {error}"),
            Error::Effect(error) => write!(f, "saga effect failed: {error}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Database(error) => Some(error),
            Error::UnknownState { source, .. } | Error::Serialize(source) => Some(source),
            Error::Effect(error) => Some(error.as_ref()),
        }
    }
}

impl From<sqlx::Error> for Error {
    fn from(error: sqlx::Error) -> Self {
        Error::Database(error)
    }
}

/// Delivers `message` to the instance it belongs to, as one step in `tx`,
/// the caller's transaction.
///
/// The step records `message_id` in the inbox of the saga, locks the
/// instance, and stores what the saga decided. It commits or rolls back with
/// the rest of `tx`. Two steps of one instance run one after the other: the
/// second waits for the first to commit and sees its state. A message id that
/// any instance of this kind of saga received before returns
/// [`Delivery::Duplicate`], so give each message its own id, not one id to
/// every instance it reaches.
///
/// On an error, roll `tx` back.
pub async fn deliver<S: Saga>(
    tx: &mut PgTransaction<'_>,
    saga: &S,
    message_id: Uuid,
    message: &S::Message,
) -> Result<Delivery, Error> {
    let conn: &mut PgConnection = tx;
    if crate::inbox::receive(&mut *conn, &scoped::<S>(), message_id).await?
        == Receipt::AlreadyProcessed
    {
        return Ok(Delivery::Duplicate);
    }
    let id = saga.id(message);
    loop {
        if let Some(instance) = lock(conn, S::KIND, &id).await? {
            if instance.ended {
                return Ok(Delivery::Ended);
            }
            let state = read::<S>(&id, instance.state)?;
            let step = saga.handle(state, message);
            apply(conn, saga, &id, instance.deadline, None, step).await?;
            return Ok(Delivery::Handled);
        }
        let Some(step) = saga.start(message) else {
            return Ok(Delivery::NotStarted);
        };
        if claim(conn, S::KIND, &id).await? {
            apply(conn, saga, &id, None, None, step).await?;
            return Ok(Delivery::Started);
        }
    }
}

/// Deletes the instances of `S` that ended more than `older_than` ago and
/// the messages its inbox received more than `older_than` ago, oldest first
/// and at most `limit` of each, and returns how many rows it deleted. Call
/// it again until it returns 0.
///
/// An instance that has not ended is kept however old it is, but its
/// messages are not: `older_than` must be longer than the longest time an
/// instance runs plus the time in which a message can still be delivered a
/// second time. After that, a repeat of a message finds neither its record
/// nor its instance, and [`deliver`] answers [`Delivery::NotStarted`]
/// unless the message is one that starts an instance.
///
/// Several callers can run at once: a call skips the rows another call is
/// deleting and does not wait for it.
pub async fn forget_ended<S: Saga>(
    conn: &mut PgConnection,
    older_than: Duration,
    limit: u32,
) -> Result<u64, Error> {
    let instances = sqlx::query(
        "DELETE FROM outlast_saga WHERE (kind, id) IN ( \
             SELECT kind, id FROM outlast_saga \
             WHERE kind = $1 AND ended_at < now() - make_interval(secs => $2) \
             ORDER BY ended_at LIMIT $3 FOR UPDATE SKIP LOCKED)",
    )
    .bind(S::KIND)
    .bind(older_than.as_secs_f64())
    .bind(i64::from(limit))
    .execute(&mut *conn)
    .await?
    .rows_affected();
    let messages = crate::inbox::forget(&mut *conn, &scoped::<S>(), older_than, limit).await?;
    Ok(instances + messages)
}

/// The [`DeadlineHandler`] that delivers the due deadlines of a saga to
/// their instances. Run it with a `DeadlineWorker`.
///
/// It takes only the deadlines of its saga. A step that ends the instance or
/// replaces its deadline cancels the deadline in the same transaction, so a
/// deadline that fires meanwhile is fenced by the `DeadlineWorker`: its run
/// returns `Outcome::Fenced` and changes nothing. An instance in a state
/// this version cannot read is left to another worker with [`Leave`], so its
/// deadline keeps its attempts.
pub struct Timeouts<S> {
    saga: S,
}

impl<S: Saga> Timeouts<S> {
    /// The handler of the deadlines of `saga`.
    pub fn new(saga: S) -> Self {
        Timeouts { saga }
    }
}

impl<S: Saga> DeadlineHandler for Timeouts<S> {
    fn kinds(&self) -> Vec<String> {
        vec![scoped::<S>()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        let id: String = deadline.payload()?;
        let Some(instance) = lock(conn, S::KIND, &id).await? else {
            return Ok(());
        };
        if instance.ended {
            return Ok(());
        }
        let Ok(state) = serde_json::from_value(instance.state) else {
            return Err(Box::new(Leave));
        };
        let step = self.saga.timeout(state);
        apply(
            conn,
            &self.saga,
            &id,
            instance.deadline,
            Some(deadline.id),
            step,
        )
        .await?;
        Ok(())
    }
}

const STORED_SCOPE: &str = "durably-saga";

fn scoped<S: Saga>() -> String {
    format!("{STORED_SCOPE}:{}", S::KIND)
}

struct Instance {
    state: Value,
    deadline: Option<DeadlineId>,
    ended: bool,
}

async fn lock(conn: &mut PgConnection, kind: &str, id: &str) -> Result<Option<Instance>, Error> {
    let row: Option<(Value, Option<Uuid>, bool)> = sqlx::query_as(
        "SELECT state, deadline_id, ended_at IS NOT NULL FROM outlast_saga \
         WHERE kind = $1 AND id = $2 FOR UPDATE",
    )
    .bind(kind)
    .bind(id)
    .fetch_optional(conn)
    .await?;
    Ok(row.map(|(state, deadline, ended)| Instance {
        state,
        deadline: deadline.map(DeadlineId),
        ended,
    }))
}

async fn claim(conn: &mut PgConnection, kind: &str, id: &str) -> Result<bool, Error> {
    let inserted = sqlx::query(
        "INSERT INTO outlast_saga (kind, id, state, version) VALUES ($1, $2, 'null', 0) \
         ON CONFLICT DO NOTHING",
    )
    .bind(kind)
    .bind(id)
    .execute(conn)
    .await?;
    Ok(inserted.rows_affected() == 1)
}

fn read<S: Saga>(id: &str, state: Value) -> Result<S::State, Error> {
    serde_json::from_value(state).map_err(|source| Error::UnknownState {
        kind: S::KIND,
        id: id.to_owned(),
        source,
    })
}

async fn apply<S: Saga>(
    conn: &mut PgConnection,
    saga: &S,
    id: &str,
    current: Option<DeadlineId>,
    firing: Option<DeadlineId>,
    step: Step<S::State, S::Effect>,
) -> Result<(), Error> {
    let state = serde_json::to_value(&step.state).map_err(Error::Serialize)?;
    failpoint!(saga, BEFORE_STEP);
    for effect in step.effects {
        saga.perform(&mut *conn, effect)
            .await
            .map_err(Error::Effect)?;
    }
    failpoint!(saga, AFTER_EFFECTS);
    for (kind, payload) in step.commands {
        let payload = payload.map_err(Error::Serialize)?;
        crate::outbox::publish(&mut *conn, id, &kind, &payload).await?;
    }
    failpoint!(saga, AFTER_COMMANDS);
    let pending = current.filter(|deadline| Some(*deadline) != firing);
    let change = if step.ends {
        DeadlineChange::Clear
    } else {
        step.deadline
    };
    if let (Some(pending), true) = (pending, change != DeadlineChange::Keep) {
        crate::deadline::cancel(&mut *conn, pending).await?;
    }
    let deadline = match change {
        DeadlineChange::Keep => pending,
        DeadlineChange::Clear => None,
        DeadlineChange::Set(after) => {
            Some(crate::deadline::schedule(&mut *conn, &scoped::<S>(), id, after).await?)
        }
    };
    sqlx::query(
        "UPDATE outlast_saga \
         SET state = $3, version = version + 1, deadline_id = $4, updated_at = now(), \
             ended_at = CASE WHEN $5 THEN now() END \
         WHERE kind = $1 AND id = $2",
    )
    .bind(S::KIND)
    .bind(id)
    .bind(Json(state))
    .bind(deadline.map(|deadline| deadline.0))
    .bind(step.ends)
    .execute(conn)
    .await?;
    failpoint!(saga, AFTER_STEP);
    Ok(())
}

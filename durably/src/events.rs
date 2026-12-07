#![doc = include_str!("../docs/events.md")]
#![warn(missing_docs)]

use std::collections::HashSet;
use std::fmt;

use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgConnection, PgExecutor, Row};
use time::OffsetDateTime;
use uuid::Uuid;

/// The SQL that creates the table of this module, oldest first. Apply each
/// once, in order, with the migration tool of the application, or take
/// [`crate::migrations`] for the SQL of every module the features turn on.
/// The table is created in the first schema of the connection's
/// `search_path`.
pub const MIGRATIONS: &[&str] = &[include_str!(
    "../migrations/events/0001_create_durably_event.sql"
)];

const PAGE: u32 = 500;

const ATTEMPTS: u32 = 16;

const READ_STREAM: &str = "SELECT position, transaction_id, stream_kind, stream_id, version, \
                                  event_id, event_type, payload, metadata, recorded_at \
                           FROM durably_event \
                           WHERE stream_kind = $1 AND stream_id = $2 AND version > $3 \
                           ORDER BY version LIMIT $4";

const READ_ALL: &str = "SELECT position, transaction_id, stream_kind, stream_id, version, \
                               event_id, event_type, payload, metadata, recorded_at \
                        FROM durably_event \
                        WHERE (transaction_id, position) > ($1, $2) \
                          AND transaction_id < pg_snapshot_xmin(pg_current_snapshot())::text::bigint \
                        ORDER BY transaction_id, position LIMIT $3";

/// The name of a stream: the events of one thing, in the order they
/// happened to it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Stream {
    /// What kind of thing the stream is about, such as `book`.
    pub kind: String,
    /// Which one of that kind.
    pub id: String,
}

impl Stream {
    /// The stream of the thing `id` of the kind `kind`.
    pub fn new(kind: impl Into<String>, id: impl Into<String>) -> Stream {
        Stream {
            kind: kind.into(),
            id: id.into(),
        }
    }
}

/// An event to append.
#[derive(Clone, Debug, PartialEq)]
pub struct NewEvent {
    /// The identity of the event. The store keeps one event for each id,
    /// so the same events appended again are stored once.
    pub id: Uuid,
    /// The name of what happened, such as `pages-read`.
    pub event_type: String,
    /// What happened.
    pub payload: Value,
    /// What is known about the event and is not part of it, such as who
    /// caused it. A JSON object.
    pub metadata: Value,
}

impl NewEvent {
    /// An event with a new random id, the payload `payload` as JSON and no
    /// metadata.
    pub fn new(
        event_type: impl Into<String>,
        payload: &impl Serialize,
    ) -> Result<NewEvent, serde_json::Error> {
        Ok(NewEvent {
            id: Uuid::new_v4(),
            event_type: event_type.into(),
            payload: serde_json::to_value(payload)?,
            metadata: Value::Object(serde_json::Map::new()),
        })
    }

    /// The same event with the id `id`. Derive it from what caused the
    /// event when the cause can arrive twice.
    pub fn with_id(mut self, id: Uuid) -> NewEvent {
        self.id = id;
        self
    }

    /// The same event with `metadata` as JSON.
    pub fn with_metadata(
        mut self,
        metadata: &impl Serialize,
    ) -> Result<NewEvent, serde_json::Error> {
        self.metadata = serde_json::to_value(metadata)?;
        Ok(self)
    }
}

/// An event the store holds.
#[derive(Clone, Debug, PartialEq)]
pub struct Recorded {
    /// Where the event is in the order of [`read_all`].
    pub position: Position,
    /// The stream the event belongs to.
    pub stream: Stream,
    /// Where the event is in its stream. The first event has version 1.
    pub version: u64,
    /// The identity of the event.
    pub id: Uuid,
    /// The name of what happened.
    pub event_type: String,
    /// What happened.
    pub payload: Value,
    /// What is known about the event and is not part of it.
    pub metadata: Value,
    /// When the transaction that appended the event began, by the database
    /// clock.
    pub recorded_at: OffsetDateTime,
}

impl Recorded {
    /// The payload as a `T`.
    pub fn payload_as<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        T::deserialize(&self.payload)
    }
}

/// A place in the order of [`read_all`]. Store the position of the last
/// event you handled, and read on from it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position {
    transaction: i64,
    sequence: i64,
}

impl Position {
    /// Before the first event.
    pub const START: Position = Position {
        transaction: 0,
        sequence: 0,
    };

    /// The two numbers that make this position, to store it.
    pub fn parts(self) -> (i64, i64) {
        (self.transaction, self.sequence)
    }

    /// The position that [`Position::parts`] gave these numbers for.
    pub fn from_parts(parts: (i64, i64)) -> Position {
        Position {
            transaction: parts.0,
            sequence: parts.1,
        }
    }
}

/// What an append expects of its stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expected {
    /// Nothing. The events go after whatever the stream holds.
    Any,
    /// The stream holds no event.
    NoStream,
    /// The last event of the stream has this version.
    Version(u64),
}

/// What an append did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Appended {
    /// The events are written in the caller's transaction.
    Written {
        /// The version of the last event of the stream after the append.
        version: u64,
    },
    /// The stream already holds every one of these events, by id. Nothing
    /// was written.
    Repeated {
        /// The version of the last of these events in the stream.
        version: u64,
    },
}

/// Why an append wrote nothing.
#[derive(Debug)]
pub enum AppendError {
    /// The stream is not where the append expected it. Read the stream
    /// again, decide again and append again.
    Conflict {
        /// What the append expected.
        expected: Expected,
        /// The version of the last event of the stream, 0 when it holds
        /// none.
        actual: u64,
    },
    /// The store holds an event with this id that is not part of a repeat
    /// of this append: it is in another stream, or only some of the events
    /// are stored, or the append names the id twice.
    EventIdReused(Uuid),
    /// The database failed.
    Database(sqlx::Error),
}

impl AppendError {
    /// Whether the same unit of work can succeed when it is run again:
    /// true for [`AppendError::Conflict`].
    pub fn should_retry(&self) -> bool {
        matches!(self, AppendError::Conflict { .. })
    }
}

impl fmt::Display for AppendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AppendError::Conflict { expected, actual } => write!(
                f,
                "the append expected {expected:?} and the stream is at version {actual}"
            ),
            AppendError::EventIdReused(id) => write!(f, "the store already holds the event {id}"),
            AppendError::Database(error) => write!(f, "the database failed: {error}"),
        }
    }
}

impl std::error::Error for AppendError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            AppendError::Database(error) => Some(error),
            _ => None,
        }
    }
}

impl From<sqlx::Error> for AppendError {
    fn from(error: sqlx::Error) -> AppendError {
        AppendError::Database(error)
    }
}

struct Head {
    own_transaction: i64,
    version: i64,
    transaction: i64,
    repeated: i64,
    repeated_version: i64,
    used: Option<Uuid>,
}

async fn head(conn: &mut PgConnection, stream: &Stream, ids: &[Uuid]) -> Result<Head, sqlx::Error> {
    let row = sqlx::query(
        "SELECT pg_current_xact_id()::text::bigint AS own_transaction, \
                COALESCE(last.version, 0) AS version, \
                COALESCE(last.transaction_id, 0) AS transaction, \
                (SELECT count(*) FROM durably_event \
                  WHERE event_id = ANY($3) AND stream_kind = $1 AND stream_id = $2) AS repeated, \
                (SELECT COALESCE(max(version), 0) FROM durably_event \
                  WHERE event_id = ANY($3) AND stream_kind = $1 AND stream_id = $2) AS repeated_version, \
                (SELECT event_id FROM durably_event WHERE event_id = ANY($3) LIMIT 1) AS used \
         FROM (SELECT 1) AS one \
         LEFT JOIN LATERAL (SELECT version, transaction_id FROM durably_event \
                             WHERE stream_kind = $1 AND stream_id = $2 \
                             ORDER BY version DESC LIMIT 1) AS last ON true",
    )
    .bind(&stream.kind)
    .bind(&stream.id)
    .bind(ids)
    .fetch_one(conn)
    .await?;
    Ok(Head {
        own_transaction: row.try_get("own_transaction")?,
        version: row.try_get("version")?,
        transaction: row.try_get("transaction")?,
        repeated: row.try_get("repeated")?,
        repeated_version: row.try_get("repeated_version")?,
        used: row.try_get("used")?,
    })
}

async fn insert(
    conn: &mut PgConnection,
    stream: &Stream,
    order: i64,
    after: i64,
    events: &[NewEvent],
) -> Result<u64, sqlx::Error> {
    let ids: Vec<Uuid> = events.iter().map(|event| event.id).collect();
    let types: Vec<&str> = events
        .iter()
        .map(|event| event.event_type.as_str())
        .collect();
    let payloads: Vec<&Value> = events.iter().map(|event| &event.payload).collect();
    let metadata: Vec<&Value> = events.iter().map(|event| &event.metadata).collect();
    let inserted = sqlx::query(
        "INSERT INTO durably_event \
             (stream_kind, stream_id, transaction_id, version, event_id, event_type, payload, metadata) \
         SELECT $1, $2, $3, $4 + e.ordinal, e.event_id, e.event_type, e.payload, e.metadata \
         FROM unnest($5::uuid[], $6::text[], $7::jsonb[], $8::jsonb[]) \
              WITH ORDINALITY AS e(event_id, event_type, payload, metadata, ordinal) \
         ORDER BY e.ordinal \
         ON CONFLICT DO NOTHING",
    )
    .bind(&stream.kind)
    .bind(&stream.id)
    .bind(order)
    .bind(after)
    .bind(ids)
    .bind(types)
    .bind(payloads)
    .bind(metadata)
    .execute(conn)
    .await?;
    Ok(inserted.rows_affected())
}

fn version(stored: i64) -> u64 {
    u64::try_from(stored).unwrap_or(0)
}

/// Appends `events` to `stream`, in order, on the caller's transaction, when
/// the stream is where `expected` says.
///
/// The events commit and roll back with the transaction. An error writes
/// nothing and leaves the transaction usable.
///
/// When another transaction is appending to the same stream and has not
/// finished, this call waits for it: its commit makes the answer
/// [`AppendError::Conflict`], or, with [`Expected::Any`], puts these events
/// after its events, and its rollback lets this append go on. An append
/// with [`Expected::Any`] that loses its place to other appends 16 times in
/// a row is an [`AppendError::Conflict`] too.
///
/// Call it inside a transaction. Without one, each statement of the append
/// commits on its own.
pub async fn append(
    conn: &mut PgConnection,
    stream: &Stream,
    expected: Expected,
    events: &[NewEvent],
) -> Result<Appended, AppendError> {
    let ids: Vec<Uuid> = events.iter().map(|event| event.id).collect();
    let mut distinct = HashSet::new();
    if let Some(twice) = ids.iter().find(|id| !distinct.insert(**id)) {
        return Err(AppendError::EventIdReused(*twice));
    }
    let mut attempt = 0;
    loop {
        attempt += 1;
        let head = head(conn, stream, &ids).await?;
        if !events.is_empty() && usize::try_from(head.repeated) == Ok(events.len()) {
            return Ok(Appended::Repeated {
                version: version(head.repeated_version),
            });
        }
        if let Some(used) = head.used {
            return Err(AppendError::EventIdReused(used));
        }
        let actual = version(head.version);
        let met = match expected {
            Expected::Any => true,
            Expected::NoStream => actual == 0,
            Expected::Version(wanted) => actual == wanted,
        };
        if !met {
            return Err(AppendError::Conflict { expected, actual });
        }
        let order = head.transaction.max(head.own_transaction);
        let Some((first, rest)) = events.split_first() else {
            return Ok(Appended::Written { version: actual });
        };
        if insert(
            conn,
            stream,
            order,
            head.version,
            std::slice::from_ref(first),
        )
        .await?
            == 0
        {
            if attempt == ATTEMPTS {
                return Err(AppendError::Conflict { expected, actual });
            }
            continue;
        }
        let written = insert(conn, stream, order, head.version + 1, rest).await?;
        if usize::try_from(written) != Ok(rest.len()) {
            return Err(AppendError::Database(sqlx::Error::Protocol(format!(
                "durably::events wrote {written} of the {} events that follow the first",
                rest.len()
            ))));
        }
        return Ok(Appended::Written {
            version: actual + events.len() as u64,
        });
    }
}

fn recorded(row: &PgRow) -> Result<Recorded, sqlx::Error> {
    Ok(Recorded {
        position: Position {
            transaction: row.try_get("transaction_id")?,
            sequence: row.try_get("position")?,
        },
        stream: Stream {
            kind: row.try_get("stream_kind")?,
            id: row.try_get("stream_id")?,
        },
        version: version(row.try_get("version")?),
        id: row.try_get("event_id")?,
        event_type: row.try_get("event_type")?,
        payload: row.try_get("payload")?,
        metadata: row.try_get("metadata")?,
        recorded_at: row.try_get("recorded_at")?,
    })
}

/// The events of `stream` with a version above `after_version`, in order,
/// at most `limit` of them. Pass 0 to read from the first event.
///
/// On the caller's transaction it also returns the events that transaction
/// appended.
pub async fn read_stream<'c>(
    executor: impl PgExecutor<'c>,
    stream: &Stream,
    after_version: u64,
    limit: u32,
) -> Result<Vec<Recorded>, sqlx::Error> {
    let rows = sqlx::query(READ_STREAM)
        .bind(&stream.kind)
        .bind(&stream.id)
        .bind(i64::try_from(after_version).unwrap_or(i64::MAX))
        .bind(i64::from(limit))
        .fetch_all(executor)
        .await?;
    rows.iter().map(recorded).collect()
}

/// The events of every stream after `after`, in one order that never
/// changes, at most `limit` of them. Pass [`Position::START`] to read from
/// the first event, then the position of the last event you handled.
///
/// A reader that follows this order sees every committed event once: no
/// event appears later at a position the reader already passed. The events
/// of one stream come in the order of their versions.
///
/// To keep that promise it returns only the events of transactions that
/// began before every transaction that is still open. An event of a
/// transaction older than the one that wrote the event before it in its
/// stream takes the place right after that event. A transaction that
/// stays open holds every reader back for as long as it is open, including
/// the caller's own transaction when it has written.
pub async fn read_all<'c>(
    executor: impl PgExecutor<'c>,
    after: Position,
    limit: u32,
) -> Result<Vec<Recorded>, sqlx::Error> {
    let rows = sqlx::query(READ_ALL)
        .bind(after.transaction)
        .bind(after.sequence)
        .bind(i64::from(limit))
        .fetch_all(executor)
        .await?;
    rows.iter().map(recorded).collect()
}

/// Folds every event of `stream` into `state` with `apply`, oldest first,
/// and returns the state with the version of the last event it holds, 0
/// when the stream has none. Append with [`Expected::Version`] of that
/// version, so a decision made on this state is written only while it still
/// holds.
pub async fn load<S>(
    conn: &mut PgConnection,
    stream: &Stream,
    state: S,
    mut apply: impl FnMut(S, &Recorded) -> S,
) -> Result<(S, u64), sqlx::Error> {
    let mut state = state;
    let mut at = 0;
    loop {
        let page = read_stream(&mut *conn, stream, at, PAGE).await?;
        let Some(last) = page.last() else {
            return Ok((state, at));
        };
        at = last.version;
        for event in &page {
            state = apply(state, event);
        }
    }
}

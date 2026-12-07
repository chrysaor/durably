#![doc = include_str!("../docs/inbox.md")]
#![warn(missing_docs)]

use std::time::Duration;

use sqlx::PgExecutor;
use uuid::Uuid;

/// The SQL that creates the tables of this module, oldest first. Apply each
/// once, in order, with the migration tool of the application, or take
/// [`crate::migrations`] for the SQL of every module the features turn on.
/// The tables are created in the first schema of the connection's
/// `search_path`.
pub const MIGRATIONS: &[&str] = &[
    include_str!("../migrations/inbox/0001_create_durably_inbox.sql"),
    include_str!("../migrations/inbox/0002_index_durably_inbox_received_at.sql"),
];

/// Whether a consumer saw a message before.
#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Receipt {
    /// No committed transaction recorded this message for this consumer.
    /// Handle it in the same transaction.
    First,
    /// A committed transaction already recorded it. Skip it.
    AlreadyProcessed,
}

/// Records that `consumer` receives `message_id`, on the caller's
/// transaction.
///
/// When another transaction recorded the same message and has not finished,
/// this call waits for it: its commit makes the answer
/// [`Receipt::AlreadyProcessed`], and its rollback makes it
/// [`Receipt::First`].
pub async fn receive<'c>(
    executor: impl PgExecutor<'c>,
    consumer: &str,
    message_id: Uuid,
) -> Result<Receipt, sqlx::Error> {
    let inserted = sqlx::query(
        "INSERT INTO durably_inbox (consumer, message_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
    )
    .bind(consumer)
    .bind(message_id)
    .execute(executor)
    .await?;
    Ok(if inserted.rows_affected() == 1 {
        Receipt::First
    } else {
        Receipt::AlreadyProcessed
    })
}

/// Deletes the messages `consumer` received more than `older_than` ago,
/// oldest first and at most `limit` of them, and returns how many it
/// deleted. Call it again until it returns 0.
///
/// A deleted message is [`Receipt::First`] when it arrives again, so
/// `older_than` must be longer than the time in which the sender or the
/// broker can still deliver a message a second time.
///
/// Several callers can run at once: a call skips the rows another call is
/// deleting and does not wait for it.
pub async fn forget<'c>(
    executor: impl PgExecutor<'c>,
    consumer: &str,
    older_than: Duration,
    limit: u32,
) -> Result<u64, sqlx::Error> {
    let deleted = sqlx::query(
        "DELETE FROM durably_inbox WHERE (consumer, message_id) IN ( \
             SELECT consumer, message_id FROM durably_inbox \
             WHERE consumer = $1 AND received_at < now() - make_interval(secs => $2) \
             ORDER BY received_at LIMIT $3 FOR UPDATE SKIP LOCKED)",
    )
    .bind(consumer)
    .bind(older_than.as_secs_f64())
    .bind(i64::from(limit))
    .execute(executor)
    .await?;
    Ok(deleted.rows_affected())
}

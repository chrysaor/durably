# durably-deadline

Deadlines stored in PostgreSQL. You schedule and cancel a deadline in your own transaction. Workers in any number of processes run each due deadline through your handler.

## What it guarantees

- A deadline that `schedule` stores exists when your transaction commits and never exists when it rolls back. `cancel` follows your transaction the same way.
- The database decides when a deadline is due. `schedule` stores `now() + after`, and workers compare it with the `now()` of the database, never with their own clock.
- One worker at a time holds a deadline. A worker takes it with `FOR UPDATE SKIP LOCKED` and holds it for `WorkerConfig::lease`.
- The handler runs in a transaction that also deletes the deadline, so its database writes and the end of the deadline commit together.
- When a worker dies or stalls past its lease, another worker takes the deadline over. If the first worker finishes later, its delete does not match the new lease token, and its transaction rolls back. `run_once` returns `Outcome::Fenced`.
- A deadline cancelled while its handler runs does not complete. The handler's transaction rolls back.
- A handler that returns an error is retried after a delay that starts at `Backoff::first` and doubles up to `Backoff::max`. The table counts the attempts, so the count holds across restarts. A worker that dies during an attempt uses that attempt.
- After `WorkerConfig::max_attempts`, the deadline is marked failed and does not run again by itself. `failed` lists it with its last error.
- `run_again` makes a failed deadline due at once with all its attempts, in your transaction, and returns whether the deadline was failed, so of two calls only the first changes it. The deadline keeps its last error and the time it was first due.
- `overdue` counts the failed deadlines and measures how long ago the oldest deadline that can still run was first due, by the clock of the database. A retry does not make a deadline younger, so the age shows a deadline that keeps failing.
- `late` lists the deadlines that were first due longer ago than an age and the failed ones of any age, the one due first at the head and no more than a limit, each with its attempts, its last error, the time since it was first due and whether it is failed.
- A worker takes only the kinds that its handler names. During a rolling deployment, an old worker leaves a deadline of a new kind for a new worker.
- A handler that meets data it cannot read, such as data that a newer version wrote, returns `Leave`. The worker rolls the handler back, gives the attempt back, and makes the deadline due again after `Backoff::first`, so a rolling deployment does not use up its attempts. `run_once` returns `Outcome::Left`.

## What it does not guarantee

- Calls outside the database can happen more than once. A handler runs again after a crash or after its lease ends, so make calls to other services idempotent.
- The lease is not extended while a handler runs. A handler must finish within `WorkerConfig::lease`.
- A deadline runs at its due time or later. `DeadlineWorker::run` checks every `WorkerConfig::poll_interval` when nothing is due.
- Deadlines run oldest due first, with no other order between them.
- Failed deadlines stay in the table until you run them again with `run_again` or delete them with `cancel`. The crate never does either by itself.
- A handler must not `cancel` the deadline it runs. The worker then finds the deadline gone, treats the run as cancelled by someone else, and rolls it back.

## Use it

Apply the SQL in `MIGRATIONS` once, in order, with your migration tool. The table `durably_deadline` is created in the first schema of the connection's `search_path`.

```rust,no_run
use std::future::Future;
use std::time::Duration;

use durably_deadline::{BoxError, Deadline, DeadlineHandler, DeadlineWorker, WorkerConfig};
use sqlx::{PgConnection, PgPool};

struct ExpireTopUp;

impl DeadlineHandler for ExpireTopUp {
    fn kinds(&self) -> Vec<String> {
        vec!["expire-top-up".to_owned()]
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        let top_up: i64 = deadline.payload()?;
        sqlx::query("UPDATE top_up SET status = 'expired' WHERE id = $1 AND status = 'pending'")
            .bind(top_up)
            .execute(conn)
            .await?;
        Ok(())
    }
}

async fn start_top_up(pool: &PgPool, top_up: i64) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("INSERT INTO top_up (id, status) VALUES ($1, 'pending')")
        .bind(top_up)
        .execute(&mut *tx)
        .await?;
    durably_deadline::schedule(&mut *tx, "expire-top-up", &top_up, Duration::from_secs(60)).await?;
    tx.commit().await
}

async fn run_worker(pool: PgPool, shutdown: impl Future<Output = ()>) {
    let worker = DeadlineWorker::new(pool, ExpireTopUp, WorkerConfig::default());
    worker.run(shutdown).await;
}
```

`run_once` takes and runs at most one deadline and returns its `Outcome`. Use it in tests to drive a worker one step at a time.

`run` outlives a panic. A handler that panics is rolled back and retried like one that returned an error, with `panicked: ` and the message of the panic as its error, and the attempt counts toward `max_attempts`. The worker goes on with the next deadline. `DeadlineWorker::panics` returns the count of the panics it outlived: take it before the worker moves into its task, and serve it as a metric. `run_once` catches nothing, so a panic there unwinds into the caller and the deadline waits for its lease.

## The table

| Column | Meaning |
| --- | --- |
| `id` | The `DeadlineId`. |
| `kind`, `payload` | What `schedule` received. |
| `due_at` | When the next attempt may start, by the database clock. |
| `first_due_at` | The time `schedule` set, which a retry does not move. `NULL` in a row written before the column existed, which then counts from `due_at`. |
| `attempts` | The attempts started so far. |
| `lease_token`, `lease_until` | The worker that holds the deadline, and until when. |
| `last_error` | The error of the last failed attempt. |
| `failed_at` | When the deadline used its last attempt. `NULL` while it can still run. |

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option. A contribution you submit for inclusion in this crate is licensed under both, without additional terms.

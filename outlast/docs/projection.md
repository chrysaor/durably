# Projection

A runner that follows `read_all` of the events module for a named projection: your handler writes the rows of a read model from each event, and the runner keeps the position.

## What it guarantees

- The position of a projection moves in the transaction in which your handler wrote its rows. An event is applied once, even when the process stops between two events or in the middle of one.
- Of any number of runners with one name, in any number of processes, one holds the projection at a time, by a lease in the database. When it stops, another takes over after the lease ends, or at once when the first one was shut down through `run`.
- A runner that lost its lease while it applied an event rolls that event back. The runner that took over applies it.
- The events reach the handler in the order of `read_all`, one at a time.
- A handler that returns an error or panics stops the projection at that event, and so does a transaction the database refuses, such as one in which a statement of the handler failed and the handler said nothing. The failure is counted and recorded with its error, the runner tries the same event again after the poll interval, and it never skips to the next event.
- `status` tells the position, the events applied, the failures, the event the projection is stopped at, and how far it is behind, in events and in time.

## What it does not guarantee

- It delivers an event to the handler at least once. The effect is exactly once only for what the handler writes on the connection it was given. A handler that writes to another database or calls another service must tolerate the same event twice.
- One runner applies the events of one projection or of one part of it, on one connection. It applies one event in one transaction unless you set `together`.
- The parts of a projection do not apply the events of different streams in the order of `read_all`. A read model whose row depends on the events of two streams must not be split.
- It does not rebuild a read model in place and does not migrate one. See below.
- A runner that took over does not interrupt a handler of the runner before it that is still at work. Where both write the same row, it waits for that transaction to end, which then rolls back. Set a statement timeout or a lock timeout on the connections when a handler can hang.
- A projection is behind the events by the time `read_all` holds back, the poll interval and the time its handler takes. A transaction that stays open in the database server holds it back.

## Use it

Apply the `MIGRATIONS` of the events module, then the `MIGRATIONS` of this module. Run one `Runner` for each projection in every process of the service.

```rust,no_run
use outlast::events::Recorded;
use outlast::projection::{BoxError, Projection, Runner, RunnerConfig};
use sqlx::PgConnection;

struct PagesOfEachBook;

impl Projection for PagesOfEachBook {
    async fn apply(&self, conn: &mut PgConnection, event: &Recorded) -> Result<(), BoxError> {
        if event.event_type != "pages-read" {
            return Ok(());
        }
        let pages = event.payload["pages"].as_i64().ok_or("pages-read without pages")?;
        sqlx::query(
            "INSERT INTO pages_of_book (book, pages) VALUES ($1, $2) \
             ON CONFLICT (book) DO UPDATE SET pages = pages_of_book.pages + excluded.pages",
        )
        .bind(&event.stream.id)
        .bind(pages)
        .execute(conn)
        .await?;
        Ok(())
    }
}

# async fn example(pool: sqlx::PgPool, shutdown: impl std::future::Future<Output = ()>) {
let runner = Runner::new(pool, "pages-of-each-book-v1", PagesOfEachBook, RunnerConfig::default());
runner.run(shutdown).await;
# }
```

## Apply the events of a read together

Set `RunnerConfig::together`, and the runner applies the events of one read, at most `batch`, in one transaction and moves the position once. It calls `Projection::apply_all`, which calls `apply` for each event unless you write it. Write it when the work is cheaper for many events at once.

An event the handler refuses rolls back every event of that read, and the projection stops at the first of them. `failed_event` then names the first event of the read, not the one that was refused. The error says which.

## Split a projection into parts

```rust,no_run
# use outlast::events::Recorded;
# use outlast::projection::{BoxError, Part, Projection, Runner, RunnerConfig};
# use sqlx::PgConnection;
# #[derive(Clone)]
# struct PagesOfEachBook;
# impl Projection for PagesOfEachBook {
#     async fn apply(&self, _: &mut PgConnection, _: &Recorded) -> Result<(), BoxError> { Ok(()) }
# }
# async fn example(pool: sqlx::PgPool) {
for part in Part::every(4) {
    let runner = Runner::of_part(
        pool.clone(),
        "pages-of-each-book-v1",
        part,
        PagesOfEachBook,
        RunnerConfig::default(),
    );
    tokio::spawn(async move { runner.run(std::future::pending()).await });
}
# }
```

Every stream belongs to one part, by a hash of its kind and id that never changes. The events of one stream reach one runner in order, and the parts run at the same time. Run a runner for every part in every process: a part is held by one of them, by its own lease, and another takes it over when that one stops.

Each part keeps its position under `Part::name_of`, such as `pages-of-each-book-v1/2-of-4`. Pass that name to `status` and `remove`. The number of parts is in the name, so a projection with another number of parts starts at the first event. Change it as you rebuild a read model.

Each part reads every event and applies its own. It moves past the events of the other parts in the transaction of the next event it applies, or in one statement at the end of the read.

## Rebuild a read model

A read model is never changed in place. Give the new shape new tables and a new name, such as `pages-of-each-book-v2`, and run its runner next to the old one. It starts at the first event while the old read model serves. When `status` of the new name answers `caught_up`, switch the queries to the new tables, stop the old runner, call `remove` for the old name and drop the old tables.

## Watch it

Serve these from `status` as metrics: `lag_events` and `lag`, `applied`, `failures`, and whether `failed_event` is set. Alert when `failed_event` stays set and when `lag` grows. `Runner::panics` counts the panics the runner outlived.

# outlast

outlast is a Rust library for the transactional outbox, the inbox, deadlines, sagas and an event store, on PostgreSQL. It is for services that run as several processes that can stop at any time. Every write that you start runs in your own transaction, so it commits or rolls back with your data. Workers in any number of processes take rows with `FOR UPDATE SKIP LOCKED` and a lease, and the database clock decides every time. It runs on `sqlx` and `tokio`, with no server of its own and no message broker.

## What it guarantees and what it does not

| Part | Guarantees | Does not guarantee |
| --- | --- | --- |
| `outbox` | A message exists when your transaction commits and never when it rolls back. `Transport::send` runs at least once for each message. The messages of one key are sent in the order of the commits that published them | Exactly once: a message can be sent again after a crash or after a lease ended. Order between keys. A limit on attempts: a message that never succeeds holds back its key until you `cancel` it. A dead letter table |
| `inbox` | The handling that commits happens once for each consumer and message id, while the record is kept | Any order. Records stay until you call `forget`, and a message is new again after that |
| `deadline` | A deadline is due by the database clock and never runs before. `DeadlineHandler::handle` runs at least once for each due deadline, and its writes on the connection it receives commit once | That a call outside the database runs once. An upper bound on how late a deadline runs. An order between deadlines. Retries for good: after `WorkerConfig::max_attempts` a deadline is marked failed and waits for you |
| `saga` | A step stores its state, its effects, its commands, its deadline and the inbox record of its message in one transaction. The steps of one instance run one after the other. A message id is applied once for each kind of saga | That a command is sent once: commands are sent at least once. A message for an instance in a state this version cannot read is not parked. Ended instances stay until you call `forget_ended` |
| `events` | An append commits with your transaction, at the version you expect. One event is stored for each event id. A reader that follows `read_all` sees each committed event once, in one order that never changes | `read_all` follows the order in which transactions began, not the order of their commits. A transaction that stays open holds every reader back. No snapshots and no subscriptions |
| `projection` | A named projection keeps its position in the transaction that wrote its rows, so an event is applied once. One runner holds a projection at a time, by a lease. An event the handler refuses stops the projection there and is counted | At least once to the handler. One runner, one event at a time. A read model is rebuilt under a new name, never in place |

Every part relies on one PostgreSQL database and on the transaction you pass. A lease is not extended, so a send or a handler must finish within it. The throughput is not measured.

[GUARANTEES.md](https://github.com/chrysaor/outlast/blob/main/outlast/GUARANTEES.md) says what each part guarantees and names the test that shows each guarantee. [LIMITS.md](https://github.com/chrysaor/outlast/blob/main/outlast/LIMITS.md) says where it stops.

## Install

```toml
[dependencies]
outlast = "0.4"
sqlx = { version = "0.9", default-features = false, features = ["postgres", "runtime-tokio"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

Every part is on by default. To take only some of them:

```toml
outlast = { version = "0.4", default-features = false, features = ["outbox", "inbox"] }
```

## Example

Publish a message in the transaction that changes your data, and run a dispatcher that hands each message to your `Transport`, such as a Kafka producer.

```rust
use std::future::Future;

use outlast::outbox::{self, BoxError, Dispatcher, DispatcherConfig, Message, Transport};
use sqlx::PgPool;

struct Stdout;

impl Transport for Stdout {
    fn kinds(&self) -> Vec<String> {
        vec!["wallet-charged".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        println!("{} {} {} {}", message.id, message.key, message.kind, message.payload);
        Ok(())
    }
}

async fn charge(pool: &PgPool, wallet: &str, amount: i64) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("UPDATE wallet SET balance = balance + $2 WHERE id = $1")
        .bind(wallet)
        .bind(amount)
        .execute(&mut *tx)
        .await?;
    outbox::publish(&mut *tx, wallet, "wallet-charged", &amount).await?;
    tx.commit().await
}

async fn run_dispatcher(pool: PgPool, shutdown: impl Future<Output = ()>) {
    let dispatcher = Dispatcher::new(pool, Stdout, DispatcherConfig::default());
    dispatcher.run(shutdown).await;
}
```

The message is sent at least once, so the receiver must drop a repeat by `Message::id`, for example with the `inbox` module.

## Migrations

outlast does not create its tables by itself. `outlast::migrations()` returns the SQL of every part that the features turn on, in the order it applies: outbox, inbox, deadline, saga, events, projection. Each part also has its own list, such as `outlast::outbox::MIGRATIONS`.

Apply each entry once, in order, with your migration tool. A later release adds new entries to the end of a part's list, so record an applied entry by its text, or by its part and its place in that part, not by its place in the whole list. On a new database, without a migration tool:

```rust
async fn create_tables(pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    for sql in outlast::migrations() {
        sqlx::raw_sql(sql).execute(pool).await?;
    }
    Ok(())
}
```

The table names are fixed: `outlast_outbox`, `outlast_inbox`, `outlast_deadline`, `outlast_saga` and `outlast_event`. To put them in another schema, set the `search_path` of the connections that migrate and use them.

## Features

| Feature | Module | What it does |
| --- | --- | --- |
| `outbox` | `outlast::outbox` | Stores messages in your transaction and sends them at least once, in commit order per key, through a `Transport` you write |
| `inbox` | `outlast::inbox` | Drops repeated messages, in the transaction that handles them |
| `deadline` | `outlast::deadline` | Stores deadlines in your transaction and runs each due one through a handler you write, with retries |
| `saga` | `outlast::saga` | Runs state machines whose steps each commit in one transaction with their effects, commands, deadline and inbox record. Turns on `outbox`, `inbox` and `deadline` |
| `events` | `outlast::events` | Appends events to streams in your transaction, at the version you expect, and reads every event in one order that never skips one |
| `projection` | `outlast::projection` | Follows every event for a named read model: the position commits with the rows, one runner at a time holds it by a lease, and `status` tells how far it is behind. Turns on `events` |
| `projection` | `outlast::relay` | Follows every event for a named relay and delivers each read to something outside the database, at least once, without a connection of the pool while it delivers |
| `failpoints` | | Stops a dispatcher or a saga step at a named place, for fault tests. Off by default. Brings the `fail-parallel` crate |

The default features are `outbox`, `inbox`, `deadline`, `saga`, `events` and `projection`.

## Requirements

- Rust 1.100 or newer.
- PostgreSQL. The tests run on PostgreSQL 18.7 and on no other version. The `events` module needs PostgreSQL 13 or newer.
- A `tokio` runtime and an `sqlx` `PgPool`.

## Run the example

[`examples/trip.rs`](https://github.com/chrysaor/outlast/blob/main/outlast/examples/trip.rs) is a saga with two steps and a compensation. It reserves a seat and charges a card, and releases the seat when the card is declined or does not answer in time. Docker must be running, because the example starts PostgreSQL with Testcontainers. From a checkout of the repository:

```
cargo run --example trip
```

It prints the states each trip went through:

```
lisbon for 300: reserving-seat, charging-card, booked
tokyo for 2000: reserving-seat, charging-card, releasing-seat, cancelled
```

## Coming from durably 0.1.0

This crate was named `durably` in 0.1.0. Its tables, indexes and constraints carried that name. Rename them once, before a process with `outlast` starts, and skip the lines of the modules you never applied:

```sql
ALTER TABLE durably_outbox RENAME TO outlast_outbox;
ALTER INDEX durably_outbox_key_order RENAME TO outlast_outbox_key_order;
ALTER TABLE durably_inbox RENAME TO outlast_inbox;
ALTER INDEX durably_inbox_received_at RENAME TO outlast_inbox_received_at;
ALTER TABLE durably_deadline RENAME TO outlast_deadline;
ALTER INDEX durably_deadline_due RENAME TO outlast_deadline_due;
ALTER TABLE durably_saga RENAME TO outlast_saga;
ALTER INDEX durably_saga_ended_at RENAME TO outlast_saga_ended_at;
ALTER TABLE durably_event RENAME TO outlast_event;
ALTER INDEX durably_event_transaction_position RENAME TO outlast_event_transaction_position;
ALTER TABLE outlast_event RENAME CONSTRAINT durably_event_event_id TO outlast_event_event_id;
ALTER TABLE outlast_event RENAME CONSTRAINT durably_event_stream_version TO outlast_event_stream_version;
```

A primary key or a sequence that PostgreSQL named after the old table keeps its name, which changes nothing. The rows need no change: a saga stores its deadlines and its inbox records under `durably-saga:<kind>`, the name 0.1.0 gave them, so that a deadline which waits and a message which was handled stay known. Use 0.2.1 or newer for a database of 0.1.0. 0.2.0 stored them under `outlast-saga:<kind>` and did not know the old ones. A process with `durably` 0.1.0 cannot run on the renamed tables. To run both for a while, add a view under each old name, `CREATE VIEW durably_outbox AS SELECT * FROM outlast_outbox`, and drop it when the last old process is gone. The tests of 0.1.0 pass on such views. `TRUNCATE` does not work through a view, and the crate never truncates. The migrations of 0.1.0 are the migrations of 0.2.0 with the new names, so mark them as applied in your migration tool, do not run them again.

## License

Licensed under either of the [Apache License, Version 2.0](https://github.com/chrysaor/outlast/blob/main/LICENSE-APACHE) or the [MIT license](https://github.com/chrysaor/outlast/blob/main/LICENSE-MIT), at your option. A contribution you submit for inclusion in outlast is licensed under both, without additional terms.

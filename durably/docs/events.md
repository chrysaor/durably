# durably-events

An append-only event store in PostgreSQL. You append events to a stream in your own transaction, at the version you expect the stream to be at, and you read every event of every stream in one order that never skips one.

It is a store and nothing more. It has no command bus, no handler registry and no aggregate trait. You read a stream, fold it into your state with a function, decide, and append.

## What it guarantees

- `append` writes the events on the connection you pass, so they commit and roll back with the rest of your transaction.
- Of two transactions that append to one stream at the same expected version, one commits its events and the other gets `AppendError::Conflict`. The second waits for the first, and is written when the first rolls back.
- An error writes nothing and leaves your transaction usable. A conflict is not a failed statement.
- The store keeps one event for each event id. The same events appended to their stream again answer `Appended::Repeated` and are stored once.
- `read_stream` returns the events of a stream in the order of their versions, 1, 2, 3 and so on without a gap.
- `read_all` returns the events of every stream in one order that never changes. A reader that stores the position of the last event it handled and reads on from it sees every committed event once. The events of one stream come in the order of their versions.
- An event is never changed and never deleted by this crate.

## What it does not guarantee

- The order of `read_all` is the order in which the transactions began, not the order in which they committed, and it is not the order of `recorded_at`. An event of a transaction that began before the one that wrote the event before it in its stream comes right after that event. Use it to follow the log, not to tell which of two streams changed first.
- `read_all` returns only the events of transactions that began before every transaction that is still open in the database server. A transaction that stays open, in any database of that server, holds every reader back until it ends. Keep transactions short, and set `idle_in_transaction_session_timeout`.
- It has no snapshots. `load` reads a stream from its first event.
- It does not hand events to consumers, and it keeps no position for a reader. You call `read_all` and store the position.
- It does not change the format of a stored event. A payload you wrote is the payload you read, so your code must read every format it ever wrote.

## Use it

Apply the SQL in `MIGRATIONS` once, in order, with your migration tool. The table `durably_event` is created in the first schema of the connection's `search_path`. It needs PostgreSQL 13 or newer.

```rust,no_run
use durably_events::{AppendError, Expected, NewEvent, Stream, append, load};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize)]
struct Borrowed {
    reader: String,
}

async fn borrow(pool: &PgPool, book: &str, reader: &str) -> Result<bool, AppendError> {
    let stream = Stream::new("book", book);
    loop {
        let mut tx = pool.begin().await?;
        let (on_loan, version) = load(&mut tx, &stream, false, |_, event| {
            event.event_type == "borrowed"
        })
        .await?;
        if on_loan {
            return Ok(false);
        }
        let event = NewEvent::new("borrowed", &Borrowed { reader: reader.to_owned() })
            .expect("the event is JSON");
        match append(&mut tx, &stream, Expected::Version(version), &[event]).await {
            Ok(_) => {
                tx.commit().await?;
                return Ok(true);
            }
            Err(error) if error.should_retry() => continue,
            Err(error) => return Err(error),
        }
    }
}
```

To follow every event, keep the position of the last one you handled:

```rust,no_run
use durably_events::{Position, read_all};
use sqlx::PgPool;

async fn follow(pool: &PgPool, mut after: Position) -> Result<Position, sqlx::Error> {
    for event in read_all(pool, after, 100).await? {
        println!("{} {} {}", event.stream.kind, event.stream.id, event.event_type);
        after = event.position;
    }
    Ok(after)
}
```

`Position::parts` gives the two numbers of a position to store, and `Position::from_parts` makes the position from them.

## The table

| Column | Meaning |
| --- | --- |
| `position` | A number that grows with every event. Second part of the order of `read_all`. |
| `transaction_id` | The number of the transaction that appended the event, or the number of the event before it in its stream when that is higher. First part of the order of `read_all`. |
| `stream_kind`, `stream_id` | The stream of the event. |
| `version` | The place of the event in its stream, from 1. |
| `event_id` | The identity of the event, unique in the table. |
| `event_type` | The name of what happened. |
| `payload` | What happened, as `jsonb`. |
| `metadata` | What is known about the event and is not part of it, as `jsonb`. |
| `recorded_at` | When the transaction that appended the event began, by the database clock. |

A logical copy of the table into another server, such as a dump and restore, keeps the values of `transaction_id` while the new server counts its transactions from the start. Before you append there, make sure its transaction counter is above the highest `transaction_id` of the table, or the new events come before the old ones in `read_all`.

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option. A contribution you submit for inclusion in this crate is licensed under both, without additional terms.

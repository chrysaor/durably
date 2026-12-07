# durably-inbox

Drops messages that a consumer already handled. You call `receive` in the transaction that handles a message, so the record of the message and your changes commit or roll back together.

## What it guarantees

- `receive` answers `Receipt::First` for a message id that no committed transaction recorded for the consumer, and `Receipt::AlreadyProcessed` otherwise.
- The record commits and rolls back with your transaction. A rollback leaves the message to be handled again.
- When two transactions receive the same message at the same time, the second waits for the first. It answers `Receipt::AlreadyProcessed` if the first commits and `Receipt::First` if the first rolls back. One handling commits.
- Each consumer name keeps its own records, so two consumers in one service can both handle the same message.

## What it does not guarantee

- Nothing deletes a record on its own. The table grows by one row for each message and consumer until you call `forget`, which deletes the records a consumer received before an age you choose. A message deleted this way is `Receipt::First` when it arrives again, so choose an age longer than the time in which the sender or the broker can still repeat it.
- It does not order messages. It only drops repeats.

## Use it

Apply the SQL in `MIGRATIONS` once, in order, with your migration tool. The table `durably_inbox` is created in the first schema of the connection's `search_path`.

```rust,no_run
use durably_inbox::{Receipt, receive};
use sqlx::PgPool;
use uuid::Uuid;

async fn on_wallet_charged(pool: &PgPool, message_id: Uuid, amount: i64) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    if receive(&mut *tx, "ledger", message_id).await? == Receipt::AlreadyProcessed {
        return tx.commit().await;
    }
    sqlx::query("INSERT INTO ledger_entry (message_id, amount) VALUES ($1, $2)")
        .bind(message_id)
        .bind(amount)
        .execute(&mut *tx)
        .await?;
    tx.commit().await
}
```

## The table

| Column | Meaning |
| --- | --- |
| `consumer` | The consumer name that `receive` received. |
| `message_id` | The message id that `receive` received. |
| `received_at` | When the record was written, by the database clock. |

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option. A contribution you submit for inclusion in this crate is licensed under both, without additional terms.

# Outbox

A transactional outbox in PostgreSQL. You publish a message in the transaction that changes your data. Dispatchers in any number of processes hand each message to your `Transport`, such as a Kafka producer.

## What it guarantees

- A message that `publish` stores exists when your transaction commits and never exists when it rolls back.
- Each message is sent at least once. A dispatcher deletes a message only after the transport returns `Ok`.
- Messages of one key are sent in the order of the commits that published them. `publish` takes a transaction-scoped lock on the key, so two transactions that publish for the same key commit one after the other.
- At most one message per key is in flight. A dispatcher takes only the oldest message of a key, so a message that fails holds back the later messages of its key. Messages of other keys keep going.
- `run` sends several messages at once, `DispatcherConfig::concurrency` of them, and still one of a key at a time.
- One dispatcher at a time holds a message. A dispatcher takes it with `FOR UPDATE SKIP LOCKED` and holds it for `DispatcherConfig::lease`.
- When a dispatcher dies or stalls past its lease, another dispatcher takes the message over. If the first dispatcher finishes later, its delete does not match the new lease token. `run_once` returns `Outcome::Fenced`.
- A message that fails is retried after a delay that starts at `Backoff::first` and doubles up to `Backoff::max`. It is retried until it is sent.
- A dispatcher takes only the kinds that its transport names. During a rolling deployment, an old dispatcher leaves a message of a new kind, and the later messages of its key, for a new dispatcher.
- Every message carries the id that `publish` returned, the same on every attempt. Consumers use it to drop repeats, for example with the `inbox` module.
- `waiting` counts the messages that are not sent yet and measures how long the oldest has waited since it was published, by the clock of the database. A retry does not make a message younger, so the age shows a message that never gets through.
- `late` lists the messages that were published longer ago than an age and are not sent yet, the oldest at the head and no more than a limit, each with its attempts, its last error and the time since it was published.
- `cancel` deletes a message that is not sent yet, in your transaction, so it is never sent and the next message of its key goes. It returns `false` and changes nothing for a message that is gone and for one a dispatcher is sending right now.

## What it does not guarantee

- A message can be sent more than once: after a crash between the send and the delete, or after a lease ends.
- Order holds only while each send finishes within its lease. A dispatcher whose send outlives its lease can deliver a message after the dispatcher that took it over has sent later messages of the key.
- A message that never succeeds blocks its key until you `cancel` it. The outbox has no limit on attempts and no dead-letter table, and a cancelled message is gone: keep your own record of it. `last_error` and `attempts` in the table show the cause.
- A cancelled message may have reached the receiver in a send that failed before.
- Two transactions that publish for the same two keys in opposite orders can deadlock, as with any two row locks. PostgreSQL aborts one of them.

## Use it

Apply the SQL in `MIGRATIONS` once, in order, with your migration tool. [`crate::migrations`] holds the `MIGRATIONS` of every module that the features turn on, in the order they apply. The table `outlast_outbox` is created in the first schema of the connection's `search_path`.

```rust,no_run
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

On a new database, without a migration tool, the tables can be created like this:

```rust,no_run
async fn create_tables(pool: &sqlx::PgPool) -> Result<(), sqlx::Error> {
    for sql in outlast::migrations() {
        sqlx::raw_sql(sql).execute(pool).await?;
    }
    Ok(())
}
```

`run` sends as many messages at the same time as `DispatcherConfig::concurrency` says, each of another key, on the task that called it. It deletes the messages it sent, stores the retries of the ones that failed and takes the next ones in one transaction, so a dispatcher that sends many messages commits far less often than once for each. One dispatcher with a `concurrency` of 16 does the work of 16 dispatchers with fewer commits.

A dispatcher that finds nothing asks again after `DispatcherConfig::poll_interval`. To send a message without that wait, take `Dispatcher::wake` before the dispatcher moves into its task and call `Wake::wake` after the transaction that published has committed. It reaches the dispatcher of this process only.

`run_once` takes and sends at most one message and returns its `Outcome`. Use it in tests to drive a dispatcher one step at a time.

`run` outlives a panic. A transport that panics is retried like one that returned an error, with `panicked: ` and the message of the panic as its error, and the dispatcher goes on with the other keys. `Dispatcher::panics` returns the count of the panics it outlived: take it before the dispatcher moves into its task, and serve it as a metric. `run_once` catches nothing, so a panic there unwinds into the caller and the message waits for its lease.

## Fail points

With the feature `failpoints` a dispatcher stops where a test tells it to, so the test names the place where the process dies. The feature brings the `fail-parallel` crate and is off by default: without it outlast holds no fail point and does not depend on `fail-parallel`. Give a registry to `Dispatcher::with_failpoints` and set a name of `outlast::outbox::failpoints` to `panic` in it. `tests/outbox_failpoints.rs` stops a dispatcher at each of them and checks that the message is still sent by the next dispatcher, at most twice.

| Name | Where the dispatcher is |
| --- | --- |
| `outbox-before-claim` | Before it takes a message. |
| `outbox-before-send` | The lease is committed and the transport is not called yet. |
| `outbox-after-send` | The transport sent the message and the message is still in the outbox. |
| `outbox-after-delete` | The delete of the sent message is committed. |
| `outbox-before-retry` | The transport failed and the retry is not stored yet. |
| `outbox-after-retry` | The retry of the failed message is committed. |

## The table

| Column | Meaning |
| --- | --- |
| `id` | The order of messages within a key. |
| `message_id` | The id that `publish` returned. |
| `key`, `kind`, `payload` | What `publish` received. |
| `available_at` | When the next attempt may start, by the database clock. |
| `attempts` | The attempts started so far. |
| `lease_token`, `lease_until` | The dispatcher that holds the message, and until when. |
| `last_error` | The error of the last failed attempt. |
| `published_at` | When `publish` stored the message, which a retry does not move. |

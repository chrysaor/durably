# durably-saga

Sagas stored in PostgreSQL, for services that run as several processes that can stop at any time. You write a saga as a state machine: an enum for its state, and functions from a state and a message to the next state and what to do. Each step runs in one transaction of yours, together with the outbox messages it sends, the deadline it sets or cancels, and the inbox record of the message.

It builds on `durably-outbox`, `durably-inbox` and `durably-deadline`, and has no server and no broker of its own.

## How it works

- Each instance is one row of `durably_saga`, found by the saga's `KIND` and an id that `Saga::id` reads from each message, such as a request id that every message of the saga carries. There is no association table: a reply carries the id of its instance.
- `deliver` runs one step in your transaction. It records the message id in `durably_inbox`, locks the row with `SELECT ... FOR UPDATE`, calls `start` or `handle`, runs the effects through `Saga::perform`, stores the commands in `durably_outbox` under the instance id, sets or cancels the deadline, and writes the new state.
- `Timeouts` is the `DeadlineHandler` of a saga. A `DeadlineWorker` that runs it delivers each due deadline to its instance as a step, with `Saga::timeout`.
- An instance has at most one deadline. Its id is stored in the row, so a deadline that the instance replaced, or that fires after the end, does nothing.

## What it guarantees

- A step commits or rolls back as one: the state, the effects, the commands, the deadline and the inbox record. A worker that dies before the commit leaves nothing, and the message can be delivered again.
- Two steps of one instance run one after the other, whichever worker or process runs them. The second waits for the row lock and sees the state the first committed. This holds for two messages, for a message and a deadline, and for two messages that both start the instance, which start it once.
- A message id that an instance of the same kind of saga received before returns `Delivery::Duplicate` and changes nothing, also when the repeat arrives while the first is being handled, and after a restart. The record is kept for the kind, not for the instance, so one id that reaches two instances of a kind starts or moves only the first.
- A deadline survives restarts, since it is a row of `durably_deadline`. When it fires while a message moves the instance on, one of them takes its step first and the other sees the result. A deadline that the step replaced or cancelled does nothing, and its run returns `Outcome::Fenced`. A deadline that reaches an instance that already ended does nothing either: `Saga::timeout` is not called and no effect runs.
- The database clock decides when a deadline is due.
- A worker takes only the deadlines of the sagas it runs. During a rolling deployment, an old worker leaves the instances and deadlines of a saga it does not know.
- An instance whose state does not deserialize, such as a state that a newer version wrote, is left untouched. `deliver` returns `Error::UnknownState`, so the caller rolls back and does not acknowledge the message. Its deadline is given back to the other workers with `Leave`, without using an attempt.

## What it decides for you

- A message for an instance that does not exist, which `start` does not start, is recorded as received and dropped, and `deliver` returns `Delivery::NotStarted`. A reply cannot come before the command that asks for it, and that command is stored by the step that starts the instance.
- A message for an instance that has ended is recorded as received and dropped, and `deliver` returns `Delivery::Ended`. This includes a message that would start it, so a repeated request does not start the saga again.
- A step keeps the deadline of the instance unless it sets another one or clears it. The end of the instance cancels it.
- The commands of an instance are stored under its id as the outbox key, so they are sent in the order of the steps.

## What it does not guarantee

- Commands are sent at least once. Make their receivers idempotent, for example with `durably-inbox`.
- A message whose instance is in an unknown state is not parked. The caller must not acknowledge it, and the message waits in its broker for a newer worker.
- Nothing deletes an ended instance or an inbox record on its own. `forget_ended` deletes the instances of a saga that ended before an age you choose and the inbox records older than it. Choose an age longer than the longest time an instance runs plus the time in which a message can still be repeated, because a message that starts an instance starts it again once both are gone.
- `deliver` takes row locks. If your transaction locks rows before it calls `deliver`, and another step of the same instance locks the same rows, the two transactions can deadlock, as with any two row locks. PostgreSQL then aborts one of them.

## Use it

Apply the `MIGRATIONS` of `durably-outbox`, `durably-inbox`, `durably-deadline` and this crate once, in that order, with your migration tool.

```rust,no_run
use std::time::Duration;

use durably_deadline::{DeadlineWorker, WorkerConfig};
use durably_saga::{BoxError, Saga, Step, Timeouts, deliver};
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

#[derive(Serialize, Deserialize)]
enum TopUp {
    WaitingForBank { amount: i64 },
    Done,
    Failed,
}

enum Reply {
    Requested { id: String, amount: i64 },
    Charged { id: String },
    Refused { id: String },
}

enum Effect {
    Credit { id: String, amount: i64 },
    Fail { id: String },
}

struct TopUpSaga;

impl Saga for TopUpSaga {
    const KIND: &'static str = "top-up";
    type State = TopUp;
    type Message = Reply;
    type Effect = Effect;

    fn id(&self, reply: &Reply) -> String {
        match reply {
            Reply::Requested { id, .. } | Reply::Charged { id } | Reply::Refused { id } => id.clone(),
        }
    }

    fn start(&self, reply: &Reply) -> Option<Step<TopUp, Effect>> {
        let Reply::Requested { id, amount } = reply else {
            return None;
        };
        Some(
            Step::to(TopUp::WaitingForBank { amount: *amount })
                .send("charge", &(id, amount))
                .deadline(Duration::from_secs(60)),
        )
    }

    fn handle(&self, state: TopUp, reply: &Reply) -> Step<TopUp, Effect> {
        match (state, reply) {
            (TopUp::WaitingForBank { amount }, Reply::Charged { id }) => {
                Step::end(TopUp::Done).effect(Effect::Credit { id: id.clone(), amount })
            }
            (TopUp::WaitingForBank { .. }, Reply::Refused { id }) => {
                Step::end(TopUp::Failed).effect(Effect::Fail { id: id.clone() })
            }
            (state, _) => Step::to(state),
        }
    }

    fn timeout(&self, state: TopUp) -> Step<TopUp, Effect> {
        match state {
            TopUp::WaitingForBank { .. } => Step::end(TopUp::Failed),
            state => Step::to(state),
        }
    }

    async fn perform(&self, conn: &mut PgConnection, effect: Effect) -> Result<(), BoxError> {
        match effect {
            Effect::Credit { id, amount } => {
                sqlx::query("UPDATE top_up SET status = 'done', credited = $2 WHERE id = $1")
                    .bind(id)
                    .bind(amount)
                    .execute(conn)
                    .await?;
            }
            Effect::Fail { id } => {
                sqlx::query("UPDATE top_up SET status = 'failed' WHERE id = $1")
                    .bind(id)
                    .execute(conn)
                    .await?;
            }
        }
        Ok(())
    }
}

async fn on_reply(pool: &PgPool, message_id: Uuid, reply: Reply) -> Result<(), BoxError> {
    let mut tx = pool.begin().await?;
    deliver(&mut tx, &TopUpSaga, message_id, &reply).await?;
    tx.commit().await?;
    Ok(())
}

async fn run_deadlines(pool: PgPool) {
    let worker = DeadlineWorker::new(pool, Timeouts::new(TopUpSaga), WorkerConfig::default());
    worker.run(std::future::pending()).await;
}
```

[`examples/trip.rs`](examples/trip.rs) is a saga with two steps and a compensation that runs: `cargo run --locked -p durably-saga --example trip` from `backend/`, with Docker running. `cargo test` runs it as a test.

Messages reach `deliver` from wherever they arrive:

- From a broker, such as a Kafka consumer: deliver each message in its own transaction, with the id that the sender stored with it, such as the id that `durably_outbox::publish` returned, and acknowledge it after the commit. On an error, roll back and do not acknowledge it.
- From the same service: call `deliver` in the transaction that produces the message, such as the one that stores a request, so the request and the start of its saga commit together.
- From deadlines: run a `DeadlineWorker` with `Timeouts` in each process.

## Fail points

With the feature `failpoints` a step stops where a test tells it to, so the test names the place where the process dies. The feature brings the `fail-parallel` crate and is off by default: without it the crate holds no fail point and does not depend on `fail-parallel`. Return a registry from `Saga::failpoints` and set a name of `durably_saga::failpoints` to `panic` in it. A step runs in the caller's transaction, so each of them is before the commit. `tests/failpoints.rs` stops a step that a message and a deadline started at each of them and checks that it left nothing and that the next delivery applies it once.

| Name | Where the step is |
| --- | --- |
| `saga-before-step` | The instance is locked and the step is decided, and nothing of it is written yet. |
| `saga-after-effects` | `perform` ran every effect of the step. |
| `saga-after-commands` | The commands of the step are in the outbox. |
| `saga-after-step` | The deadline and the state are written, and the caller has not committed yet. |

## The table

| Column | Meaning |
| --- | --- |
| `kind`, `id` | The saga's `KIND` and the instance id. |
| `state` | The state, as `jsonb`. A Rust enum carries its data in its variant, so the state and its data are one value. |
| `version` | The number of steps the instance has taken. |
| `deadline_id` | The id of its pending deadline in `durably_deadline`, or `NULL`. |
| `started_at`, `updated_at` | When the instance started and took its last step, by the database clock. |
| `ended_at` | When it ended. `NULL` while it runs. |

An instance that waits with no deadline, or whose deadline failed, waits until a message arrives. This query lists them:

```sql
SELECT s.kind, s.id, s.state, s.updated_at, d.last_error
FROM durably_saga s
LEFT JOIN durably_deadline d ON d.id = s.deadline_id
WHERE s.ended_at IS NULL AND (s.deadline_id IS NULL OR d.failed_at IS NOT NULL)
ORDER BY s.updated_at;
```

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option. A contribution you submit for inclusion in this crate is licensed under both, without additional terms.

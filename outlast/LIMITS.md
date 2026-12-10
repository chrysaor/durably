# The limits of outlast

This page says what outlast does not guarantee and where it stops. What they guarantee, with the test for each guarantee, is in [GUARANTEES.md](GUARANTEES.md).

Each limit is read from the source or shown by a test. [What no test covers](#what-no-test-covers) lists the limits that only the source shows.

## A message that never succeeds holds back its key

The outbox retries a message until it is sent. It has no limit on attempts.

- A dispatcher takes only the oldest message of a key. While that message fails, the later messages of its key wait, and the other keys keep going. `tests/outbox.rs`: `a_failing_message_is_retried_with_growing_delays_and_holds_back_the_rest_of_its_key`.
- A message that can never be sent, such as one its receiver always refuses, blocks its key until someone calls `cancel`, which deletes it unless a dispatcher is sending it. outlast never calls it by itself: the application decides who may drop a message, what else finishes its work, and records it. A send that failed before may have reached the receiver.
- A message whose send panics every time is such a message. Inside `Dispatcher::run` it is retried like one that fails, so it blocks its key and no other.
- You see it through `outlast::outbox::waiting`, whose age does not go back when the message is retried, and through `outlast::outbox::late`, which lists it with `attempts` and `last_error`.

## No dead letter

No module moves work it gave up on to another table.

- The outbox never gives up, see above.
- The deadline worker gives up after `WorkerConfig::max_attempts`. The deadline stays in `outlast_deadline` with `failed_at` set and does not run by itself. `failed` and `late` list these deadlines, `run_again` makes one due at once with all its attempts, and `cancel` deletes one. Nothing calls `run_again` for you: the application decides who may, and records it. With `max_attempts` at `u32::MAX` a deadline is never marked failed and is retried for good, and `overdue` and `late` then show the deadline that keeps failing, since the time it was first due.
- A saga does not park a message. A message for an instance in a state this version cannot read fails with `Error::UnknownState`, and the caller must not acknowledge it, so it waits in the broker it came from.
- An instance of a saga that waits with no deadline, or whose deadline failed, waits until a message arrives. Nothing ends it.

## Work can happen more than once

- `Transport::send` runs twice when a dispatcher dies between the send and the delete, and when a send outlives its lease. `tests/outbox_failpoints.rs` shows two sends at the fail point `outbox-after-send`.
- `DeadlineHandler::handle` runs again after an error, a crash or a lease that ended. Only its writes on the connection it receives are undone.
- A command of a saga is a message of the outbox, so its receiver gets it at least once.
- A message that `forget` or `forget_ended` deleted the record of is a first message when it arrives again. A message that starts a saga starts it again once the instance and the record are both gone.

[GUARANTEES.md](GUARANTEES.md#what-your-code-must-make-idempotent) says what makes each of these safe.

## Work can be dropped

- `deliver` keeps the record of a message id for the kind of saga, not for the instance. A message id that reaches a second instance of the same kind is `Delivery::Duplicate` there and changes nothing, so a sender that gives one id to a message for several instances moves only the first. `tests/saga.rs`: `a_message_id_is_one_message_for_every_instance_of_a_kind`.

## Order

- The outbox keeps the order within a key and no order between keys.
- The order within a key holds only while each send finishes within its lease. A dispatcher whose send outlives its lease can deliver its message after the dispatcher that took the message over has sent later messages of the key.
- A deadline worker takes the deadline that has been due the longest, but several workers finish in any order, and a deadline that is tried again runs after younger ones. Do not rely on an order between deadlines.
- The inbox orders nothing.
- `read_all` of the events module follows the order in which the transactions began, not the order of their commits and not the order of `recorded_at`. It does not tell which of two streams changed first.

## No upper bound on a delay

- At least once means that a message is tried until it is sent, not that it is sent soon. A retry waits `Backoff::first`, doubled after each failed attempt, up to `Backoff::max`.
- A worker with nothing to do asks the database again after its poll interval, 500 milliseconds for a dispatcher and 1 second for a deadline worker when you change nothing. Nothing wakes a deadline worker when a row is written. A dispatcher is woken by its `Wake`, which the code that published calls after its commit, and only in the process that holds that dispatcher: a dispatcher of another process finds the message at its next poll.
- A deadline runs at its due time or later, never before. How much later depends on the poll interval, on the number of workers and on the deadlines before it.
- A row whose worker died waits until its lease ends, 60 seconds when you change nothing.
- A step of a worker that fails, such as a query against a database that is down, is tried again after the poll interval, without a growing delay.
- `read_all` returns nothing of a transaction that began after one that is still open. A transaction that stays open, in any database of the server, holds every reader back until it ends.

## Leases and clocks

- A lease is not extended. A send or a handler must finish within `DispatcherConfig::lease` or `WorkerConfig::lease`.
- A worker is not stopped when its lease ends. A process that was paused and wakes after its lease goes on with what it was doing: the send still reaches the receiver, and the handler still makes its calls to other services. Only its writes to the database are rejected, by the lease token.
- Every time comes from the clock of the database. When that clock is set back, for example after a failover to a server whose clock is behind, a lease and a due time last longer by that amount. When it is set forward, a lease ends early and another worker takes the row while the first still works.
- `now()` is the time the transaction began. A deadline that you schedule late in a long transaction is due earlier than `after` from that moment, and a record of the inbox is as old as the beginning of the transaction that wrote it.

## The worker loop

- A deadline worker takes one row at a time. `DeadlineWorker::run` does the next handler only when the one before returned. To do more at once, run more workers. `Dispatcher::run` sends as many messages at once as `DispatcherConfig::concurrency` says, 1 when you change nothing, all on the task that called it.
- `run` does not stop a step in the middle. A send or a handler that hangs keeps its worker from doing anything else and from seeing the shutdown.
- `run` outlives a panic only in a process that unwinds. A process built with `panic = "abort"` ends at the first panic, and its rows wait for their leases and for another process.
- `run` catches a panic of a transport or a handler and retries the row. It does not repair what the panic left behind: a lock that the transport or the handler holds in its own fields stays poisoned, and a value it changed halfway stays that way, for the next send or run.
- A panic in a step outside the transport or the handler is counted and the worker goes on, but the row the step had taken keeps its lease, 60 seconds when you change nothing, and no error is written into it.
- `run_once` catches nothing. A panic of a transport or a handler unwinds into its caller, and the row waits for its lease.
- The count of panics lives in the process. It starts at 0 with each process and is lost when the process ends, so read it as a rate.
- `run` returns only when its shutdown future completes. If the task that runs it is cancelled or its runtime stops, nothing in outlast says so: watch the task.

## One database

- outlast writes into the database of the transaction you pass. A change in another database, a message broker or another service is not part of that transaction.
- Every worker of a table reads the same table, so the workers of all your processes share one PostgreSQL server for it. outlast does not split a table over servers.
- The table names are fixed. outlast takes no prefix and no schema name: set the `search_path` of the connections.
- A copy of `outlast_event` into another server keeps its transaction numbers. Before you append there, the transaction counter of the new server must be above the highest of them, see [The table of the events docs](docs/events.md#the-table).

## Locks

- A runner that took a projection over does not interrupt a handler of the runner before it that is still at work. Where both write the same row it waits for that transaction to end.
- A handler of a projection that never succeeds stops its projection for good. Nothing skips the event. Fix the handler, or rebuild under a new name with a handler that takes the event.
- `publish` takes a transaction-scoped advisory lock on a hash of `outlast_outbox:` and the key. Two transactions that publish for the same two keys in opposite orders can deadlock, and PostgreSQL aborts one of them. Two keys with the same hash wait for each other without need. The lock shares the 64-bit advisory lock space of the database with the advisory locks of your own code.
- `deliver` locks the row of its instance. A transaction that locks rows before it calls `deliver`, while another step of the instance locks the same rows after it, can deadlock.
- A handler must not `cancel` the deadline it runs. The worker then finds the deadline gone and rolls the run back.

## Growth

- `outlast_inbox` grows by one row for each message and consumer, and `outlast_saga` by one row for each instance, until you call `forget` and `forget_ended`.
- `outlast_projection` keeps one row for each name until you call `remove`. The rows of a read model are yours to drop.
- `outlast_event` only grows. The events module has no snapshots, and `load` reads a stream from its first event.
- A failed deadline stays until you delete it.

## Throughput

- A projection, or one part of it, is applied by one runner on one connection, one event in one transaction unless `RunnerConfig::together` is set. Parts run at the same time, and each of them reads every event to find its own.
- The number of parts is fixed in the name of each part. A projection with another number of parts starts at the first event.
- The events of two streams in two parts are not applied in the order of `read_all`. Only the events of one stream are.
The throughput of outlast is not measured. No load test has run against it.

What the source says before any measurement:

- `Dispatcher::run_once` takes one row and commits twice for the message it delivers, once to take it and once to delete it. `Dispatcher::run` deletes what it sent, stores the retries and takes the next messages in one transaction, so the more it sends at once the fewer commits a message costs, and one commit for each message is the most. A message that was sent stays in the outbox until that transaction commits. A dispatcher that dies before it has sent the message again after the lease.
- A deadline worker commits twice for each deadline, once to take it and once for the handler with the delete.
- A step of a saga is one transaction of yours that writes the inbox record, the row of the instance, a row of the outbox for each command and the deadline.
- A worker with nothing to do sends one query for each poll interval.

## What no test covers

These limits and assumptions are read from the source. No test shows them.

- The clock of the database is never moved in a test, forward or back.
- The tests run every transaction at `READ COMMITTED`, and on PostgreSQL 18.7 and no other version. No test runs against a replica or through a failover.
- No test shows the order of a key breaking when a send outlives its lease. The test of a late dispatcher sends one message twice.
- No test deadlocks two publishers or two steps.
- No test builds with `panic = "abort"`.
- No test panics a transport or a handler that holds a lock of its own, or panics in the middle of a statement on the connection of a handler.
- No test panics a step of `DeadlineWorker::run` outside its handler. `tests/outbox_failpoints.rs` does it for a dispatcher, and `src/worker/run.rs` for the loop both share.
- No test checks the order in which deadlines run, or a handler that cancels its own deadline.
- No test measures a delay under load.

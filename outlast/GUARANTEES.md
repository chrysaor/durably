# What outlast guarantees

This page says what each module of outlast guarantees, what it relies on to do so, and what your code must provide. Every guarantee names the test that shows it. What outlast does not guarantee is in [LIMITS.md](LIMITS.md).

The paths of the tests are relative to the `outlast` directory of the repository. [Versions](#versions) names what the tests run on, and [The fault tests](#the-fault-tests) the commands that run them.

## At a glance

| Module | How often your code runs | Order | What a crash leaves |
| --- | --- | --- | --- |
| `outbox` | `Transport::send` runs at least once for each message, and more than once after a crash or a lease that ended | The messages of one key in the order of the commits that published them. No order between keys | The message, until a send returned `Ok` and the delete committed |
| `inbox` | The handling that commits happens once for each consumer and message id, while the record is kept | None. It only drops repeats | The record, if your transaction committed |
| `deadline` | `DeadlineHandler::handle` runs at least once for each due deadline. Its writes on the connection it receives commit once | None that you can rely on | The deadline, until a handler succeeded and its transaction committed |
| `saga` | The writes of a step commit once for each message id. Its commands are sent at least once | The steps of one instance run one after the other, and its commands are sent in the order of the steps | The state of the last step that committed, with its commands and its deadline |
| `events` | An event is stored once for each event id | The events of one stream by version. `read_all` has one order that never changes | Every event of a transaction that committed |
| `projection` | `Projection::apply` runs at least once for each event. Its writes on the connection it receives commit once, with the position | The order of `read_all`, one event at a time | The rows and the position of the last event whose transaction committed |

## What every module relies on

- **One PostgreSQL database and your transaction.** Every write that you start runs on the executor that you pass. A guarantee that says "commits together" holds only when you pass your transaction, and only for tables in that database.
- **The default isolation level.** The tests run every transaction at `READ COMMITTED`. The calls that wait for another transaction and then answer by its outcome, `receive`, `deliver` and `append`, rely on reading what that transaction committed.
- **The clock of the database.** Every due time, retry time, lease and age is written with `now()` and compared with `now()` in SQL. No module reads the clock of the process, so workers whose clocks disagree still agree on what is due and which lease has ended. `now()` is the time the transaction began, so a deadline scheduled late in a long transaction counts from the beginning of that transaction.
- **Row locks and `FOR UPDATE SKIP LOCKED`.** A worker takes a row in one statement, and two workers never take the same row at the same time.
- **A lease and its token.** A worker that takes a row writes a random token and `now() + lease` into it. Another worker takes the row when `now()` is past that time, and writes its own token. A worker is not told that its lease ended. It learns it when it writes its result: the write names the token, and matches no row when the token changed.

## What a lease assumes about clocks

- The worker finishes within the lease. Nothing extends a lease while a send or a handler runs.
- The clock of the database moves forward at an even rate. The lease is one database time compared with a later one, so the clock of a worker plays no part.
- A lease protects the row and nothing else. What a worker did outside the database before it learned that its lease ended has happened: a message was sent, a service was called.

`tests/deadline.rs`: `a_deadline_is_due_by_the_database_clock` shows that a due time is the `now()` of the database plus the delay. No test moves the clock of the database, see [LIMITS.md](LIMITS.md#leases-and-clocks).

## What your code must make idempotent

| Your code | Why it can run more than once | What makes it safe |
| --- | --- | --- |
| `Transport::send` | A dispatcher that dies after the send and before the delete leaves the message, a dispatcher whose lease ended sends next to the one that took the message over, and a send that panicked is tried again | The receiver drops a repeat by `Message::id`, which is the same on every attempt, for example with the `inbox` module |
| `DeadlineHandler::handle` | It runs again after an error, after a panic, after a crash and after a lease that ended | Its writes on the connection it receives roll back with every run that does not complete. Make every call outside the database idempotent |
| `Saga::perform` | The step runs again when its transaction rolled back, and a deadline that lost against a message runs its step and is rolled back | Write only through the connection it receives. A call outside the database from `perform` is not undone |
| `Saga::start`, `Saga::handle`, `Saga::timeout` | They run on every attempt of a step | They decide and do nothing else: no read, no write, no call |
| The message id you give `receive` and `deliver` | A repeat is found only by its id, and `deliver` keeps one record for each kind of saga, not for each instance | Use the id the sender stored with the message, such as the one `outlast::outbox::publish` returned. A new id for each arrival makes every repeat a first message. One id given to two instances of a kind reaches only the first |
| The id of a `NewEvent` | The cause of an event can arrive twice | Derive the id from the cause with `NewEvent::with_id`. The store keeps one event for each id |

## Outbox

| Guarantee | Relies on | Test |
| --- | --- | --- |
| A message exists when the transaction that published it commits, and never when it rolls back | Your transaction | `tests/outbox.rs`: `publishing_commits_and_rolls_back_with_the_callers_transaction` |
| A message is sent at least once. A dispatcher that dies at any of the six fail points loses no message, and the message is sent at most twice | The delete runs only after `send` returned `Ok`, and the lease lets another dispatcher take the message | `tests/outbox_failpoints.rs`: `a_message_whose_dispatcher_dies_at_any_point_of_a_send_is_never_lost_and_is_sent_at_most_twice`, `a_message_whose_dispatcher_dies_around_storing_a_retry_is_never_lost_and_is_sent_once`. `tests/outbox.rs`: `a_message_whose_dispatcher_died_while_sending_it_is_sent_by_another_after_the_lease` |
| The messages of one key are sent in the order of the commits that published them | `publish` takes `pg_advisory_xact_lock` on the key, and a dispatcher takes only the oldest message of a key | `tests/outbox.rs`: `messages_of_one_key_from_concurrent_transactions_are_sent_in_commit_order` |
| Dispatchers that race for the same messages send each one once, in order within a key | `FOR UPDATE SKIP LOCKED` and the lease | `tests/outbox.rs`: `dispatchers_racing_for_the_same_messages_send_each_once_and_in_order_per_key` |
| A message that fails is tried again after a delay that doubles up to a ceiling. It holds back the later messages of its key, and the other keys keep going | `available_at`, by the database clock | `tests/outbox.rs`: `a_failing_message_is_retried_with_growing_delays_and_holds_back_the_rest_of_its_key`. `src/worker.rs`: `the_delay_doubles_after_each_attempt_up_to_its_ceiling` |
| A dispatcher that finishes after another took its message over changes nothing in the table and answers `Outcome::Fenced`. Both have sent the message | The lease token | `tests/outbox.rs`: `a_dispatcher_that_finishes_after_its_lease_was_taken_over_is_rejected` |
| A message carries the id that `publish` returned on every attempt, and the attempts are counted from 1 | `message_id` and `attempts` in the row | `tests/outbox.rs`: `a_message_carries_the_id_it_was_published_with_on_every_attempt` |
| A dispatcher leaves a message of a kind it does not know, and the later messages of its key, to a dispatcher that knows it | `Transport::kinds` | `tests/outbox.rs`: `a_dispatcher_leaves_unknown_kinds_and_the_rest_of_their_key_to_a_newer_dispatcher` |
| `waiting` counts the messages that are not sent and measures the age of the oldest since it was published. A retry does not make it younger | `published_at`, by the database clock | `tests/outbox.rs`: `a_message_that_keeps_failing_waits_since_it_was_published_however_often_it_is_retried` |
| `late` lists the messages published longer ago than an age that are not sent yet, the oldest at the head and no more than a limit, each with its attempts, its last error and the time since it was published | `published_at`, by the database clock | `tests/outbox.rs`: `late_lists_the_messages_published_longer_ago_than_an_age_oldest_first_and_no_more_than_the_limit` |
| `cancel` deletes a message that is not sent yet, in the caller's transaction, so it is never sent and the next message of its key goes. It returns `false` and changes nothing for a message that is gone and for one a dispatcher is sending | The lease in the row | `tests/outbox.rs`: `a_cancelled_message_is_never_sent_and_the_rest_of_its_key_goes_on`, `a_message_that_a_dispatcher_is_sending_is_not_cancelled` |
| `Dispatcher::run` sends what is published until its shutdown future completes | The loop of `run` | `tests/outbox.rs`: `a_running_dispatcher_sends_what_is_published_until_it_is_shut_down` |
| `Dispatcher::run` sends as many messages at once as `DispatcherConfig::concurrency` says and never two of one key, also next to other dispatchers | A claim takes only the oldest message of each key, with `FOR UPDATE SKIP LOCKED` | `tests/outbox.rs`: `a_running_dispatcher_sends_as_many_messages_at_once_as_its_concurrency_and_one_of_a_key`, `running_dispatchers_that_share_an_outbox_send_each_message_once_and_in_order_per_key` |
| `Dispatcher::run` writes fewer transactions than it sends messages | The deletes, the retries and the next claim share one transaction | `tests/outbox.rs`: `a_running_dispatcher_writes_in_fewer_transactions_than_it_sends_messages` |
| A message that fails among others is retried and holds back only its key | The retry is stored with the lease token of its claim | `tests/outbox.rs`: `a_message_that_fails_among_others_is_retried_and_holds_back_only_its_key` |
| A dispatcher that is shut down finishes the sends it started, stores their results and takes no more | The loop of `run` | `tests/outbox.rs`: `a_dispatcher_that_is_shut_down_finishes_the_sends_it_started_and_deletes_them` |
| A dispatcher reads no row of the outbox without an index, also when the table was analyzed while it was empty and grew afterwards | The transaction of the dispatcher turns off the plans that read the whole table | `tests/outbox.rs`: `a_dispatcher_that_started_on_an_empty_outbox_does_not_read_all_of_one_that_grew` |
| A dispatcher that never runs out of messages still shuts down | The loop of `run` | `tests/outbox.rs`: `a_dispatcher_that_never_runs_out_of_messages_still_shuts_down` |
| A dispatcher whose `Wake` is called looks for messages at once | `tokio::sync::Notify` | `tests/outbox.rs`: `a_dispatcher_that_is_woken_looks_for_messages_without_waiting_for_its_poll_interval` |
| A transport that panics inside `Dispatcher::run` does not end the dispatcher. The panic is counted in `Dispatcher::panics`, and the message is retried like one whose send failed: its lease is given back with the next write of the dispatcher, the attempt counts, the delay grows and `last_error` says `panicked: ` with the message of the panic. The later messages of its key wait for it, and the other keys keep going | `Panics::caught` around `Transport::send`, and unwinding | `tests/outbox.rs`: `a_transport_that_panics_is_retried_like_one_that_failed_and_the_dispatcher_goes_on` |
| A panic anywhere else in `Dispatcher::run` is counted too and does not end the dispatcher. The messages it had taken keep their lease and wait for it to end | `Panics::caught` around the send and around the write | `tests/outbox_failpoints.rs`: `a_running_dispatcher_that_panics_outside_its_transport_goes_on_and_the_message_waits_for_its_lease` |

## Inbox

| Guarantee | Relies on | Test |
| --- | --- | --- |
| The first `receive` of a message id by a consumer answers `Receipt::First`, a later one `Receipt::AlreadyProcessed`, and each consumer name keeps its own records | The primary key `(consumer, message_id)` | `tests/inbox.rs`: `a_message_received_a_second_time_is_already_processed` |
| The record rolls back with the handling of its message, so the message is handled again | Your transaction | `tests/inbox.rs`: `a_receipt_rolls_back_with_the_handling_of_its_message` |
| A repeat that arrives while the first is handled waits for it. It is `AlreadyProcessed` when the first commits and `First` when the first rolls back, so one handling commits | `INSERT ... ON CONFLICT DO NOTHING` waits for the transaction that holds the same key | `tests/inbox.rs`: `a_repeat_that_arrives_while_the_first_is_handled_is_already_processed_once_it_commits`, `a_repeat_that_arrives_while_the_first_is_handled_takes_over_when_the_first_rolls_back` |
| `forget` deletes what a consumer received before an age, oldest first, at most `limit` rows, and leaves the other consumers alone. Two calls at once do not wait for each other | `received_at`, by the database clock, and `FOR UPDATE SKIP LOCKED` | `tests/inbox.rs`: `forget_deletes_what_the_consumer_received_before_the_age_and_keeps_the_rest`, `forget_deletes_the_oldest_first_and_no_more_than_the_limit`, `a_forget_does_not_wait_for_the_rows_another_forget_is_deleting` |
| A message whose record was forgotten is `Receipt::First` when it arrives again | Nothing: this is the price of `forget` | `tests/inbox.rs`: `a_forgotten_message_is_the_first_again` |

## Deadlines

| Guarantee | Relies on | Test |
| --- | --- | --- |
| `schedule` and `cancel` commit and roll back with your transaction | Your transaction | `tests/deadline.rs`: `scheduling_and_cancelling_commit_and_roll_back_with_the_callers_transaction`, `a_cancelled_deadline_never_runs` |
| A deadline is due by the clock of the database, and does not run before | `now()` in SQL | `tests/deadline.rs`: `a_deadline_is_due_by_the_database_clock` |
| Workers that race for the same due deadlines run each one once | `FOR UPDATE SKIP LOCKED` and the lease | `tests/deadline.rs`: `workers_racing_for_the_same_due_deadlines_run_each_one_once` |
| A deadline runs after every process restarted, and a deadline whose worker died while it ran is taken over when the lease ends | The row and its lease | `tests/deadline.rs`: `a_deadline_runs_after_every_process_restarted`, `a_deadline_whose_worker_died_while_running_it_is_taken_over_after_the_lease` |
| A worker that finishes after another took its deadline over is rolled back, with every write of its handler on the connection it received. It answers `Outcome::Fenced` | The handler and the delete of the deadline share one transaction, and the delete names the lease token | `tests/deadline.rs`: `a_worker_that_finishes_after_its_lease_was_taken_over_is_rejected_and_rolled_back` |
| A deadline cancelled while its handler runs leaves no effect of that handler | The same transaction and token | `tests/deadline.rs`: `a_deadline_cancelled_while_its_handler_runs_leaves_no_effect` |
| A handler that fails is tried again after a delay that doubles up to a ceiling. The attempts are counted in the row, across restarts. After `WorkerConfig::max_attempts` the deadline is marked failed, does not run again by itself, and `failed` lists it with its last error | `attempts`, `due_at` and `failed_at` in the row | `tests/deadline.rs`: `a_failing_deadline_is_retried_with_growing_delays_across_restarts_until_it_is_failed` |
| A worker that dies during an attempt uses that attempt. A deadline whose last attempt died is marked failed without running again | The attempt is counted when the deadline is taken | `tests/deadline.rs`: `a_deadline_whose_last_attempt_died_is_failed_without_running_again` |
| A worker leaves a deadline of a kind it does not know to a worker that knows it | `DeadlineHandler::kinds` | `tests/deadline.rs`: `a_worker_leaves_deadlines_of_unknown_kinds_to_a_newer_worker` |
| A handler that returns `Leave` is rolled back, gets its attempt back, and the deadline is due again after `Backoff::first` | The `Leave` error | `tests/deadline.rs`: `a_deadline_its_handler_leaves_waits_for_another_worker_without_using_an_attempt` |
| A handler that panics inside `DeadlineWorker::run` does not end the worker. The panic is counted in `DeadlineWorker::panics`, the transaction of the handler is rolled back, and the deadline is retried like one whose handler failed: its lease is given back at once, the attempt counts toward `max_attempts`, the delay grows and `last_error` says `panicked: ` with the message of the panic. The worker runs the next deadline meanwhile | `Panics::caught` around `DeadlineHandler::handle`, and unwinding | `tests/deadline.rs`: `a_handler_that_panics_is_retried_like_one_that_failed_and_the_worker_goes_on` |
| `overdue` counts the failed deadlines and measures how long ago the oldest deadline that can still run was first due. A retry does not make it younger. A row written before `first_due_at` existed counts from `due_at` | `failed_at`, `first_due_at` and `due_at`, by the database clock | `tests/deadline.rs`: `overdue_counts_the_failed_deadlines_and_measures_the_oldest_that_is_due`, `a_deadline_that_keeps_failing_is_overdue_since_it_was_first_due_however_often_it_is_retried`, `a_deadline_written_before_its_first_due_time_was_kept_is_overdue_since_its_due_time` |
| `run_again` makes a failed deadline due at once with all its attempts, in the caller's transaction, and returns whether the deadline was failed. A deadline that did not fail or is gone is left as it is, so of two calls only the first changes it. `late` lists a failed deadline whatever its age | `failed_at`, `attempts` and `due_at` in the row | `tests/deadline.rs`: `a_failed_deadline_that_is_run_again_is_due_at_once_with_all_its_attempts` |
| `late` lists the deadlines first due longer ago than an age, the one due first at the head and no more than a limit, each with its attempts, its last error, the time since it was first due and whether it is failed | The same columns | `tests/deadline.rs`: `late_lists_the_deadlines_first_due_longer_ago_than_an_age_oldest_first_and_no_more_than_the_limit` |

## Sagas

| Guarantee | Relies on | Test |
| --- | --- | --- |
| A step stores its state, its effects, its commands, its deadline and the record of its message in one transaction | Your transaction, which `deliver` writes everything on | `tests/saga.rs`: `a_message_that_starts_a_saga_stores_its_state_effect_command_and_deadline_together` |
| A worker that dies before the commit leaves nothing, at any of the four fail points of a step, and the next delivery of the message applies the step once | The same transaction | `tests/saga_failpoints.rs`: `a_step_whose_worker_dies_at_any_point_leaves_nothing_and_the_redelivery_applies_it_once`. `tests/saga.rs`: `a_worker_that_dies_before_its_commit_leaves_nothing_and_the_redelivery_applies_from_the_start` |
| A deadline whose worker dies at any fail point of its step ends the saga once, at the next worker | The lease of the deadline | `tests/saga_failpoints.rs`: `a_deadline_whose_worker_dies_at_any_point_of_its_step_ends_the_saga_once_at_the_next_worker` |
| Two messages for one instance at two workers at once apply one after the other, and two messages that both start an instance start it once | `SELECT ... FOR UPDATE` on the row of the instance, and its primary key | `tests/saga.rs`: `two_messages_for_one_saga_at_two_workers_at_once_apply_one_after_the_other`, `two_messages_that_start_one_saga_at_once_start_it_once` |
| A message id that a saga of this kind received before answers `Delivery::Duplicate` and changes nothing: delivered twice, while the first is handled, after a restart, and for another instance of the same kind. Another kind of saga keeps its own records | The inbox, with one consumer name for each `Saga::KIND` | `tests/saga.rs`: `a_message_delivered_twice_is_applied_once`, `a_repeat_that_arrives_while_the_first_is_handled_is_a_duplicate_once_the_first_commits`, `a_message_redelivered_after_its_step_committed_is_a_duplicate_after_a_restart`, `one_message_for_two_kinds_of_saga_is_applied_by_each_once`, `a_message_id_is_one_message_for_every_instance_of_a_kind` |
| An instance has at most one deadline. A step that sets another cancels the one before, and the end cancels the last | The step cancels and schedules in its transaction | `tests/saga.rs`: `a_step_that_sets_another_deadline_cancels_the_one_before_and_the_end_cancels_the_last` |
| A deadline reaches its instance after every process restarted | The row in `outlast_deadline` | `tests/saga.rs`: `a_deadline_reaches_its_saga_after_every_process_restarted` |
| When a deadline and a message meet, one takes its step first and the other sees the result. A deadline that fires while a message ends the instance is fenced and changes nothing, and one that reaches an ended instance runs no `timeout` and no effect | The row lock of the instance, its `ended_at`, and the lease token of the deadline | `tests/saga.rs`: `a_message_that_arrives_while_the_deadline_runs_finds_the_saga_ended_by_it`, `a_deadline_that_fires_while_a_message_ends_the_saga_is_fenced_and_changes_nothing`, `a_deadline_that_reaches_an_instance_after_it_ended_performs_nothing` |
| A message for an instance that never started, or that has ended, is recorded and dropped, also one that would start it | The row of the ended instance is kept | `tests/saga.rs`: `a_message_for_a_saga_that_never_started_is_dropped`, `a_message_for_an_ended_saga_is_dropped_even_one_that_would_start_it` |
| An instance in a state this version cannot read is left untouched, and its deadline keeps its attempts. A worker leaves the instances and deadlines of a saga it does not know | `Error::UnknownState`, `Leave`, and the kind of the deadline | `tests/saga.rs`: `an_old_worker_leaves_a_saga_in_a_state_it_cannot_read_to_a_newer_worker`, `an_old_worker_leaves_sagas_and_deadlines_of_a_kind_it_does_not_know` |
| `forget_ended` deletes the instances that ended before an age with the records of their messages, and keeps an instance that still runs however old it is | `ended_at`, by the database clock | `tests/saga.rs`: `forget_ended_deletes_the_instances_that_ended_before_the_age_with_their_messages`, `forget_ended_keeps_an_instance_that_still_runs_however_old_it_is`, `a_message_for_a_forgotten_instance_that_cannot_start_one_changes_nothing` |
| A saga with two steps compensates the first when the second is refused or does not answer in time | Everything above | `examples/trip.rs`: `a_charged_card_books_the_trip_and_a_declined_card_releases_the_seat`. `tests/saga_booking.rs`: `an_order_whose_payment_is_declined_releases_its_stock_and_is_cancelled`, `an_order_whose_payment_never_answers_releases_its_stock_at_the_deadline` |

## Events

| Guarantee | Relies on | Test |
| --- | --- | --- |
| An append commits and rolls back with your transaction | Your transaction | `tests/events.rs`: `an_append_rolls_back_with_the_transaction_of_the_caller` |
| An append at a version the stream is not at is a conflict and writes nothing, and the transaction stays usable | The version is checked before the insert, so no statement fails | `tests/events.rs`: `an_append_at_a_version_the_stream_is_not_at_is_a_conflict_and_writes_nothing`, `a_conflict_leaves_the_transaction_of_the_caller_usable` |
| Of two appends at the same version at the same time one commits. The other waits, gets a conflict when the first commits, and is written when the first rolls back | The unique constraint on the stream and the version | `tests/events.rs`: `of_two_appends_at_the_same_version_at_the_same_time_one_commits`, `an_append_that_waited_for_one_that_rolled_back_is_written` |
| The same events appended again are a repeat and are stored once. An event id that another append used is refused | The unique constraint on the event id | `tests/events.rs`: `the_same_events_appended_again_are_a_repeat_and_are_stored_once`, `an_event_id_that_another_append_used_is_refused` |
| `read_stream` returns the events of a stream in the order they were appended | The version, from 1 without a gap | `tests/events.rs`: `events_are_read_back_in_the_order_they_were_appended`, `an_append_without_an_expectation_goes_after_whatever_is_there` |
| A reader that follows `read_all` in pages sees each committed event once and each stream in order. It does not pass a transaction that is still open | `pg_snapshot_xmin(pg_current_snapshot())` and the transaction number stored with each event | `tests/events.rs`: `reading_everything_in_pages_sees_each_event_once_and_each_stream_in_order`, `reading_everything_does_not_pass_a_transaction_that_is_still_open`, `the_events_of_a_transaction_are_read_together_in_the_order_the_transactions_began`, `an_append_from_a_transaction_older_than_the_last_event_of_the_stream_goes_after_it` |
| `load` folds a state from the events of its stream and answers the version to append at | `read_stream` | `tests/events.rs`: `a_state_is_folded_from_the_events_of_its_stream` |
| An event keeps its id, its metadata and the time of the database | The row | `tests/events.rs`: `an_event_keeps_its_id_its_metadata_and_the_time_of_the_database` |

## Projection

| Guarantee | Relies on | Test |
| --- | --- | --- |
| Every event is applied once, in the order of `read_all`, and the position moves with the rows | The position is updated in the transaction of the handler | `tests/projection.rs`: `every_event_is_applied_once_in_batches_and_the_position_follows` |
| A runner that starts after another stopped goes on from the stored position | The row of the projection | `tests/projection.rs`: `a_runner_that_starts_after_another_stopped_goes_on_from_its_position_and_applies_no_event_twice` |
| Two runners do not run one projection together, and the second takes over when the first gives it up | The lease token and its end, by the database clock | `tests/projection.rs`: `a_second_runner_does_nothing_while_the_first_holds_the_projection_and_takes_over_when_it_is_given_up` |
| A runner whose lease ended in the middle of an event is rolled back, and the runner that took over applies the event once | The update of the position names the lease token | `tests/projection.rs`: `a_runner_whose_lease_ended_in_the_middle_of_an_event_is_rolled_back_and_the_one_that_took_over_applies_it_once`, `the_runner_that_took_over_waits_for_the_rows_a_late_handler_still_holds_and_the_event_is_applied_once` |
| An event the handler refuses stops the projection at that event. The failure is counted and recorded, and nothing after it is applied until the handler takes it | The position does not move without a commit of the handler | `tests/projection.rs`: `an_event_the_handler_refuses_stops_the_projection_there_is_counted_and_is_applied_when_the_handler_takes_it` |
| A projection under a new name is built from the first event into the same rows while the old one serves, and `status` tells when it has caught up | Each name has its own position | `tests/projection.rs`: `a_projection_under_a_new_name_is_rebuilt_from_the_first_event_into_the_same_rows_while_the_old_one_serves` |
| `run` follows new events, outlives a panic of the handler, which counts as a failure, and gives the projection up on shutdown | The worker loop | `tests/projection.rs`: `a_running_runner_follows_new_events_outlives_a_panic_of_its_handler_and_gives_the_projection_up_on_shutdown` |
| With `RunnerConfig::together` the events of one read are applied in one transaction and the position moves once | One transaction for the handler and the position | `tests/projection.rs`: `the_events_of_one_read_are_applied_in_one_transaction_when_the_runner_takes_them_together` |
| An event refused in a read taken together rolls the read back, and the projection stops at the first event of that read | The same transaction | `tests/projection.rs`: `an_event_refused_in_a_read_taken_together_rolls_the_read_back_and_stops_at_its_first_event` |
| Every stream belongs to one part of a projection, and its part never changes | A hash of the kind and the id of the stream, FNV-1a with a final mix, that the test pins | `tests/projection.rs`: `every_stream_belongs_to_one_part_and_the_part_of_a_stream_never_changes` |
| The parts of a projection apply each event once between them, and the events of a stream in order | Each part reads `read_all` and has its own position | `tests/projection.rs`: `the_parts_of_a_projection_apply_each_event_once_between_them_and_the_events_of_a_stream_in_order` |
| A part whose runner stopped is taken over by another runner, which goes on from its position | The lease of the part | `tests/projection.rs`: `a_part_whose_runner_stopped_is_taken_over_by_another_runner_which_goes_on_from_its_position` |
| A part passes the events of other parts without a transaction for each | The position moves past them in the transaction of the next event it applies, or in one statement at the end of the read | `tests/projection.rs`: `a_part_passes_the_events_of_other_parts_without_a_transaction_for_each` |

## The worker loop

| Guarantee | Relies on | Test |
| --- | --- | --- |
| The delay of `Backoff` doubles after each attempt up to its ceiling | Nothing | `src/worker.rs`: `the_delay_doubles_after_each_attempt_up_to_its_ceiling` |
| The worker loop calls the step again without a pause while there is work, and returns when the shutdown future completes | `tokio` | `src/worker/run.rs`: `the_loop_works_without_pause_while_there_is_work_and_stops_on_shutdown` |
| A step that has started finishes when the shutdown comes in its middle | The loop looks at the shutdown only between two steps | `src/worker/run.rs`: `a_step_that_has_started_finishes_when_the_shutdown_comes_in_its_middle` |
| A step of the worker loop that panics, while it is made or while it runs, is counted, and the loop calls the step again after the poll interval | `Panics::caught`, and unwinding | `src/worker/run.rs`: `a_step_that_panics_is_counted_and_called_again_after_the_poll_interval` |
| `Panics::caught` returns a panic as the error `Panicked` with the message of the panic, and every clone of a `Panics` reads the same count | `std::panic::catch_unwind` around each poll of the future | `src/worker/run.rs`: `a_caught_panic_is_an_error_with_its_message_and_every_clone_counts_it` |

## How long rows are kept

| Table | A row goes when | Until then |
| --- | --- | --- |
| `outlast_outbox` | A send returned `Ok`. The dispatcher deletes it | It stays, however often it failed |
| `outlast_deadline` | Its handler completed, or you called `cancel` | It stays. A failed deadline stays until you `cancel` it |
| `outlast_inbox` | You call `forget` with an age | It stays. Nothing deletes a record on its own |
| `outlast_saga` | You call `forget_ended` with an age, and the instance has ended | It stays. An instance that has not ended is never deleted |
| `outlast_event` | Never | outlast never changes and never deletes an event |

The age you give `forget` and `forget_ended` must be longer than the time in which a message can still be repeated, and for a saga longer than its longest run plus that time.

## Where what did not get through is seen

No module drops work without a trace, and no module has a metric of its own. Each leaves a row and gives you a call to read it, which you serve as a metric. The panics a worker outlived are the one number that is kept in the process and not in a row.

| What stopped | What is left | How you read it |
| --- | --- | --- |
| A message that is not sent | Its row in `outlast_outbox`, with `attempts` and `last_error` | `outlast::outbox::waiting`: the count and the age of the oldest. `outlast::outbox::late` lists them. A `WARN` for each failed send |
| A deadline that used its attempts | Its row in `outlast_deadline`, with `failed_at` and `last_error` | `outlast::deadline::failed` lists them, `overdue` counts them. An `ERROR` when it fails for good |
| A deadline that is late, because no worker ran it or because it keeps failing | Its row, with `first_due_at` in the past, `attempts` and `last_error` | `outlast::deadline::overdue`: how long ago the oldest that can still run was first due. `outlast::deadline::late` lists them |
| An instance that waits and has no deadline, or whose deadline failed | Its row in `outlast_saga`, with `ended_at` empty | The query in [The table of the saga docs](docs/saga.md#the-table) |
| An instance in a state this version cannot read | Its row, untouched | `deliver` returns `Error::UnknownState` to your consumer |
| A worker step that failed, such as a query against a database that is down | Nothing changed | A `WARN` from the worker loop, and the step runs again after the poll interval |
| A transport, a handler or a step that panicked inside `run` | The row, with `attempts` and, for a transport or a handler, `last_error` that begins with `panicked: ` | `Dispatcher::panics` and `DeadlineWorker::panics`: the count since the process started. An `ERROR` for each panic |

Serve these as metrics and alert when a count or an age grows. Give a person the two `late` lists, so they can run a failed deadline again with `outlast::deadline::run_again` or drop a message with `outlast::outbox::cancel`. Neither call records who made it or why: record that in your application. `WorkerConfig::max_attempts` decides when a deadline fails. It is 5 when you change nothing.

## The fault tests

The tests that name where a process dies are the evidence for "at least once" and "one transaction". With the feature `failpoints` a dispatcher or a step stops at a named place, the test lets another process go on, and checks what is left. The names of the fail points are in the docs of [the outbox](docs/outbox.md#fail-points) and [the sagas](docs/saga.md#fail-points).

| Test file | What dies | What it checks |
| --- | --- | --- |
| `tests/outbox_failpoints.rs` | A dispatcher, before it takes a message, before and after the send, after the delete, and before and after it stores a retry | The message is never lost, and it is sent at most twice |
| `tests/saga_failpoints.rs` | The worker of a step that a message or a deadline started, before the step, after its effects, after its commands and after the step, each before the commit | The step left nothing, and the next delivery applies it once |

Docker must be running, because each test starts PostgreSQL with Testcontainers. From the root of the repository:

```
cargo test --locked -p outlast --features failpoints --test outbox_failpoints
cargo test --locked -p outlast --features failpoints --test saga_failpoints
```

`cargo test --workspace --all-features` runs them with every other test of the workspace.

## Versions

| What | Version | Where it is set |
| --- | --- | --- |
| Rust, the minimum | 1.100 | `rust-version` in the workspace `Cargo.toml` |
| Rust, the tests | 1.100.0 | `rust-toolchain.toml` |
| sqlx | 0.9.1, with the `postgres` and `runtime-tokio` features | `Cargo.toml` and `Cargo.lock` |
| tokio | 1.54.1 | `Cargo.lock` |
| PostgreSQL | 18.7, the image `postgres:18.7-alpine3.24` | `outlast-testkit/src/lib.rs` |
| fail-parallel, only with the feature `failpoints` | 0.6.0 | `Cargo.lock` |

The tests run on no other version of PostgreSQL. The `events` module calls `pg_current_xact_id` and `pg_current_snapshot`, which PostgreSQL has from version 13.

# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.0] - 2026-12-11

### Added

- `outlast::relay`, with the feature `projection`: a `Runner` that follows `read_all` for a named relay and gives each read to your `Relay`, which delivers it to something outside the database. The runner reads, gives its connection back, delivers without one, and takes a connection again to move the position, on the condition that it still holds the lease and the position is where it read from. A `Relay` that delivered a part of a read says how many events with `Undelivered::after`, and a delivery that does not end within `RunnerConfig::deliver_within` is dropped. It delivers at least once: a handler of a projection that waited for a broker held a connection of the pool for as long as the broker took to answer.

## [0.4.0] - 2026-12-10

### Added

- `projection::Part` and `Runner::of_part`: a projection split into parts, each with a position and a lease of its own. Every stream belongs to one part by a hash of its kind and id, so the events of a stream reach one runner in order while the parts run at the same time, in one process or in several. A part passes the events of the other parts without a transaction for each.
- `RunnerConfig::together` and `Projection::apply_all`: the events of one read are applied in one transaction, one commit for a read in place of one for each event. An event the handler refuses rolls the read back and stops the projection at the first event of that read.

### Changed

- `RunnerConfig` has the field `together`, false in `RunnerConfig::default()`. Code that names every field of the struct adds it.

## [0.3.0] - 2026-12-10

### Changed

- `outbox::Dispatcher::run` sends several messages at the same time, as many as the new field `DispatcherConfig::concurrency` says and never two of one key. It deletes what it sent, stores the retries and takes the next messages in one transaction. It took one message, sent it and deleted it, with two commits for each. A message that was sent now stays in the outbox until that transaction commits, and a send that fails gives its lease back there, not in a statement of its own. `run_once` is as it was.
- `DispatcherConfig` has the field `concurrency`, 1 in `DispatcherConfig::default()`. Code that names every field of the struct adds it.
- The feature `outbox` brings `futures-util`.

### Fixed

- A dispatcher takes, deletes and retries messages through the indexes of `outlast_outbox` whatever the statistics of the table say. When PostgreSQL had analyzed the table while it was empty, the claim read the whole table, sorted it and took one message, so every claim cost more the longer the outbox was, and an outbox that had fallen behind did not catch up. The statements of a dispatcher now run in a transaction that turns off sequential scans, bitmap scans, sorts, hash joins and merge joins for itself.
- `Dispatcher::run` sees its shutdown also while it never runs out of messages.

### Added

- `outbox::Wake`, from `Dispatcher::wake`: call `wake` after a commit that published, and the dispatcher of this process looks for messages without waiting for its poll interval.

## [0.2.1] - 2026-12-09

### Fixed

- A saga stores its deadlines and its inbox records under `durably-saga:<kind>` again, the name 0.1.0 gave them. 0.2.0 renamed that stored name with the crate, so a saga on a database of 0.1.0 did not run a deadline that waited and took a message again that it had handled. A database that 0.2.0 wrote for a saga renames them back: `UPDATE outlast_deadline SET kind = replace(kind, 'outlast-saga:', 'durably-saga:') WHERE kind LIKE 'outlast-saga:%'` and the same for `consumer` of `outlast_inbox`.

## [0.2.0] - 2026-12-09

### Changed

- The crate is named `outlast`. It was `durably` in 0.1.0, one letter away from another crate on crates.io. The package, the library, the test kit `outlast-testkit` and every table, index and constraint the migrations create take the new name: `outlast_outbox`, `outlast_inbox`, `outlast_deadline`, `outlast_saga`, `outlast_event` and `outlast_projection`. A database that holds the tables of `durably` 0.1.0 renames them before it runs this version, see "Coming from durably 0.1.0" in the README.

### Added

- `outlast::projection`: a `Runner` follows `read_all` for a named projection. The position moves in the transaction in which your `Projection` wrote its rows, one runner at a time holds a projection by a lease, an event the handler refuses stops the projection and is counted, and `status` tells the position, the failures and the lag. A read model is rebuilt under a new name. It adds the table `outlast_projection`.

## [0.1.0] - 2026-12-08

### Added

- The `durably` crate, with one module behind a feature of the same name for each part. Every part is on by default.
- `durably::outbox`: publish a message in your transaction, and send it at least once through a `Transport` you write, in commit order per key. `waiting`, `late` and `cancel` show and drop messages that do not get through.
- `durably::inbox`: drop a repeated message in the transaction that handles it, and `forget` old records.
- `durably::deadline`: schedule and cancel a deadline in your transaction, and run each due one through a `DeadlineHandler` with retries. `overdue`, `failed`, `late` and `run_again` show and restart deadlines that do not get through.
- `durably::saga`: state machines whose steps each commit in one transaction with their effects, commands, deadline and inbox record. `forget_ended` deletes ended instances.
- `durably::events`: append events to a stream at an expected version, read a stream, fold it with `load`, and follow every event with `read_all`.
- `durably::migrations()`, the SQL of every module that the features turn on, in the order it applies, and `MIGRATIONS` in each module.
- The `failpoints` feature, which stops a dispatcher or a saga step at a named place for fault tests.
- The example `trip`, a saga with two steps and a compensation.
- `GUARANTEES.md` and `LIMITS.md`, which say what durably guarantees, with the test for each guarantee, and where it stops.

[Unreleased]: https://github.com/chrysaor/outlast/compare/v0.5.0...HEAD
[0.5.0]: https://github.com/chrysaor/outlast/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/chrysaor/outlast/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/chrysaor/outlast/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/chrysaor/outlast/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/chrysaor/outlast/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/chrysaor/outlast/releases/tag/v0.1.0

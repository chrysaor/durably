# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

[Unreleased]: https://github.com/chrysaor/durably/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/chrysaor/durably/releases/tag/v0.1.0

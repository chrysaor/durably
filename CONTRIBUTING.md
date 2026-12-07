# Contributing

## Run the tests

The integration tests and the example start PostgreSQL 18.7 in a container with Testcontainers, so Docker must be running.

```
cargo test --workspace --all-features --all-targets
cargo test --workspace --all-features --doc
```

`make verify` runs every check: formatting, clippy with every warning an error, the tests, the documentation tests, `cargo doc` with warnings as errors, cargo-deny, the check that text files are ASCII, actionlint, gitleaks and a build on the minimum Rust version. `make verify STEPS="fmt clippy"` runs a subset, and `make` alone lists the steps.

The fault tests stop a process at a named place. They need the `failpoints` feature:

```
cargo test -p durably --features failpoints --test outbox_failpoints --test saga_failpoints
```

## Rules for code

- No comments in code. Names and tests carry the meaning. Public items have doc comments, because the crate warns on missing docs.
- Every guarantee in `durably/GUARANTEES.md` names the test that shows it. A change to a guarantee changes the test and the page together. A new limit goes into `durably/LIMITS.md`.
- A migration that was released never changes. A change to a table is a new entry at the end of the `MIGRATIONS` of its module.
- Write code, docs and commit messages in English, in ASCII.
- Add a line to Unreleased in `CHANGELOG.md` for a change that a user notices.

## License

A contribution you submit for inclusion in durably is licensed under both the Apache License, Version 2.0 and the MIT license, without additional terms.

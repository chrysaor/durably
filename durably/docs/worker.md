# durably-core

The pieces that `durably-outbox` and `durably-deadline` share. Most applications do not depend on it directly.

- `BoxError`: the error a handler or a transport returns.
- `Backoff`: a delay that starts at `first` and doubles after each failed attempt, up to `max`.
- `run_until`: the loop behind `DeadlineWorker::run` and `Dispatcher::run`. It calls a step until a shutdown future completes, waits a poll interval when the step found no work, failed or panicked, and logs a failed step through `tracing`. A step that has started always finishes.
- `Panics`: the count of the panics a worker outlived. `Panics::caught` awaits a future and returns a panic inside it as the error `Panicked`, counted and logged as an `ERROR`. Every clone reads the same count, so the process that runs a worker serves it as a metric.

## What it does not guarantee

`run_until` does not stop a step in the middle. A step that hangs keeps the loop from seeing the shutdown.

A panic is caught only in a process that unwinds. With `panic = "abort"` the process ends. What a future shared with the rest of the process when it panicked, such as a lock, stays as the panic left it.

## License

Licensed under either of the [Apache License, Version 2.0](LICENSE-APACHE) or the [MIT license](LICENSE-MIT), at your option. A contribution you submit for inclusion in this crate is licensed under both, without additional terms.

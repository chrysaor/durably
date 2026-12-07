# The worker loop

The pieces that the outbox dispatcher and the deadline worker share. Most applications use them only through `outbox` and `deadline`.

- `BoxError`: the error a handler or a transport returns.
- `Backoff`: a delay that starts at `first` and doubles after each failed attempt, up to `max`.
- The worker loop behind `Dispatcher::run` and `DeadlineWorker::run`. It calls a step until a shutdown future completes, waits a poll interval when the step found no work, failed or panicked, and logs a failed step through `tracing`. A step that has started always finishes.
- `Panics`: the count of the panics a worker outlived. `Panics::caught` awaits a future and returns a panic inside it as an error, counted and logged as an `ERROR`. Every clone reads the same count, so the process that runs a worker serves it as a metric.

## What it does not guarantee

The loop does not stop a step in the middle. A step that hangs keeps the loop from seeing the shutdown.

A panic is caught only in a process that unwinds. With `panic = "abort"` the process ends. What a future shared with the rest of the process when it panicked, such as a lock, stays as the panic left it.

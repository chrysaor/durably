# Relay

A runner that follows `read_all` of the events module for a named relay: your handler delivers each read of events to something outside the database, a broker or an endpoint of another service, and the runner keeps the position.

It is what a projection is not. A projection writes rows in the database of the events, so its handler gets the transaction in which the position moves. A delivery to the outside cannot be part of that transaction, and a handler that waits for the network inside it holds a connection of the pool for as long as the receiver takes to answer. A relay reads, gives the connection back, delivers without one, and takes a connection again only to move the position.

## What it guarantees

- An event is delivered at least once. The position moves only past events your handler said the receiver has, and only when the runner still holds the lease and the position is where it read from.
- No connection of the pool is held while your handler runs.
- Of any number of runners with one name, in any number of processes, one holds the relay at a time, by a lease in the database. When it stops, another takes over after the lease ends, or at once when the first one was shut down through `run`.
- One holder of the lease delivers the events in the order of `read_all`, so the events of one stream in their order.
- A handler that delivered a part of a read says how many events, and the next delivery starts at the first event after them.
- A handler that returns an error, panics or does not end within `deliver_within` stops the relay at the first event that was not delivered. The failure is counted and recorded with its error, the runner tries again after the poll interval, and it never skips an event.
- `projection::status` tells the position, the events delivered, the failures, the event the relay is stopped at, and how far it is behind.

## What it does not guarantee

- It does not deliver an event once. The same event comes again, with the same id, after a process that stopped between a delivery and the move of the position, after a delivery that was dropped at `deliver_within` while the receiver had a part of it, and when a part of a read failed after later events of it were sent at the same time. The receiver must tell an event it has by its id.
- A runner whose lease ended while it delivered has delivered. The runner that took over delivers the same events again, and when the first one is slow enough the receiver gets an older event of a stream after a newer one. The lease in the database refuses the move of the position of the first runner. It does not take a delivery back. Keep `lease` longer than `deliver_within`, and give the receiver the position or the version of the event when the order matters to it.
- The parts of a relay do not deliver the events of different streams in the order of `read_all`.
- A relay is behind the events by the time `read_all` holds back, the poll interval and the time its deliveries take. A receiver that is down holds it at one event, and every later event of its part waits.

## Use it

Apply the `MIGRATIONS` of the events module, then the `MIGRATIONS` of the projection module, where the position and the lease of a relay are kept. A relay and a projection must not share a name. Run one `Runner` for each relay in every process of the service.

```rust,no_run
use outlast::events::Recorded;
use outlast::relay::{Relay, Runner, RunnerConfig, Undelivered};

struct ToTheWarehouse;

async fn post(_event: &Recorded) -> Result<(), std::io::Error> {
    Ok(())
}

impl Relay for ToTheWarehouse {
    async fn deliver(&self, events: &[Recorded]) -> Result<(), Undelivered> {
        for (delivered, event) in events.iter().enumerate() {
            post(event)
                .await
                .map_err(|error| Undelivered::after(delivered, error))?;
        }
        Ok(())
    }
}

# async fn example(pool: sqlx::PgPool) {
let runner = Runner::new(pool, "to-the-warehouse", ToTheWarehouse, RunnerConfig::default());
runner.run(std::future::pending()).await;
# }
```

A relay that sends the events of one read at the same time, such as a producer that is flushed once, returns `Undelivered::all` when one of them failed, unless it knows that every event before the first failure arrived.

## Parts

`Runner::of_part` with `projection::Part::every(n)` splits a relay as it splits a projection: every stream belongs to one part, each part has a position and a lease of its own, and the parts deliver at the same time.

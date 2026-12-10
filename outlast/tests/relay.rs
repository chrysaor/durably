use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use outlast::events::{Expected, NewEvent, Position, Recorded, Stream, append, read_all};
use outlast::projection::status;
use outlast::relay::{Outcome, Part, Relay, Runner, RunnerConfig, Undelivered};
use outlast_testkit::{Postgres, eventually, within};
use serde::Serialize;
use sqlx::PgPool;
use tokio::sync::Notify;
use uuid::Uuid;

#[derive(Serialize)]
struct PagesRead {
    pages: i64,
}

async fn database() -> Postgres {
    let migrations: Vec<&'static str> = outlast::events::MIGRATIONS
        .iter()
        .chain(outlast::projection::MIGRATIONS)
        .copied()
        .collect();
    Postgres::start(&migrations).await
}

async fn read(pool: &PgPool, book: &str, pages: i64) {
    let mut tx = pool.begin().await.unwrap();
    append(
        &mut tx,
        &Stream::new("book", book),
        Expected::Any,
        &[NewEvent::new("pages-read", &PagesRead { pages }).unwrap()],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn recorded(pool: &PgPool) -> Vec<Recorded> {
    eventually("the events show to a reader", || async {
        let events = read_all(pool, Position::START, 100).await.unwrap();
        (!events.is_empty()).then_some(events)
    })
    .await
}

#[derive(Clone, Default)]
struct Receiver {
    got: Arc<Mutex<Vec<Uuid>>>,
    takes_at_most: Arc<Mutex<Option<usize>>>,
    entered: Arc<Notify>,
    waits: Arc<Mutex<Option<Arc<Notify>>>>,
    never_answers: Arc<AtomicBool>,
    deliveries: Arc<AtomicUsize>,
}

impl Receiver {
    fn got(&self) -> Vec<Uuid> {
        self.got.lock().unwrap().clone()
    }
}

impl Relay for Receiver {
    async fn deliver(&self, events: &[Recorded]) -> Result<(), Undelivered> {
        self.deliveries.fetch_add(1, Ordering::Relaxed);
        let limit = *self.takes_at_most.lock().unwrap();
        let taken = limit.map_or(events.len(), |limit| limit.min(events.len()));
        self.got
            .lock()
            .unwrap()
            .extend(events[..taken].iter().map(|event| event.id));
        self.entered.notify_one();
        let waits = self.waits.lock().unwrap().clone();
        if let Some(waits) = waits {
            waits.notified().await;
        }
        if self.never_answers.load(Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
        if taken < events.len() {
            return Err(Undelivered::after(taken, "the receiver is down"));
        }
        Ok(())
    }
}

fn config(lease: Duration) -> RunnerConfig {
    RunnerConfig {
        lease,
        poll_interval: Duration::from_millis(20),
        batch: 10,
        deliver_within: Duration::from_secs(30),
    }
}

fn runner(pool: &PgPool, receiver: &Receiver, lease: Duration) -> Runner<Receiver> {
    Runner::new(
        pool.clone(),
        "to-the-shelf",
        receiver.clone(),
        config(lease),
    )
}

fn in_use(pool: &PgPool) -> usize {
    pool.size() as usize - pool.num_idle()
}

async fn all_delivered(runner: &Runner<Receiver>, pool: &PgPool, events: u64) {
    eventually("the relay delivered every event", || async {
        runner.run_once().await.unwrap();
        let status = status(pool, "to-the-shelf").await.unwrap()?;
        (status.applied == events && status.lag_events == 0).then_some(())
    })
    .await;
}

#[tokio::test]
async fn a_relay_delivers_every_event_in_the_order_they_are_read() {
    let db = database().await;
    let pool = db.pool().await;
    for (book, pages) in [("dune", 10), ("emma", 20), ("dune", 30), ("emma", 40)] {
        read(&pool, book, pages).await;
    }
    let events = recorded(&pool).await;
    let receiver = Receiver::default();
    let runner = runner(&pool, &receiver, Duration::from_secs(30));

    all_delivered(&runner, &pool, 4).await;

    let ids: Vec<Uuid> = events.iter().map(|event| event.id).collect();
    assert_eq!(receiver.got(), ids);
    assert_eq!(receiver.deliveries.load(Ordering::Relaxed), 1);
    assert_eq!(runner.run_once().await.unwrap(), None);
}

#[tokio::test]
async fn a_delivery_that_waits_holds_no_connection_of_the_pool() {
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "dune", 10).await;
    recorded(&pool).await;
    let receiver = Receiver::default();
    let answer = Arc::new(Notify::new());
    *receiver.waits.lock().unwrap() = Some(answer.clone());
    let runner = Arc::new(runner(&pool, &receiver, Duration::from_secs(30)));
    let stepping = {
        let runner = runner.clone();
        tokio::spawn(async move { runner.run_once().await.unwrap() })
    };
    within("the delivery started", receiver.entered.notified()).await;

    tokio::time::sleep(Duration::from_millis(200)).await;
    let held = in_use(&pool);
    answer.notify_one();
    let outcome = within("the step ended", stepping).await.unwrap();

    assert_eq!(held, 0, "connections in use while the delivery waited");
    assert!(matches!(outcome, Some(Outcome::Applied { events: 1, .. })));
}

#[tokio::test]
async fn a_delivery_that_does_not_end_in_time_is_dropped_and_tried_again() {
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "dune", 10).await;
    let events = recorded(&pool).await;
    let receiver = Receiver::default();
    receiver.never_answers.store(true, Ordering::Relaxed);
    let runner = Runner::new(
        pool.clone(),
        "to-the-shelf",
        receiver.clone(),
        RunnerConfig {
            deliver_within: Duration::from_millis(100),
            ..config(Duration::from_secs(30))
        },
    );
    let started = Instant::now();

    let outcome = runner.run_once().await.unwrap();

    assert_eq!(
        outcome,
        Some(Outcome::Stopped {
            event: events[0].id
        })
    );
    assert!(started.elapsed() < Duration::from_secs(5));
    eventually("the connections went back to the pool", || async {
        (in_use(&pool) == 0).then_some(())
    })
    .await;
    let stopped = status(&pool, "to-the-shelf").await.unwrap().unwrap();
    assert_eq!(stopped.failures, 1);
    assert_eq!(stopped.failed_event, Some(events[0].id));
    assert!(stopped.last_error.unwrap().contains("100 ms"));
    receiver.never_answers.store(false, Ordering::Relaxed);
    all_delivered(&runner, &pool, 1).await;
    assert_eq!(receiver.got(), vec![events[0].id, events[0].id]);
}

#[tokio::test]
async fn a_read_delivered_in_part_moves_the_position_to_the_first_event_that_was_not() {
    let db = database().await;
    let pool = db.pool().await;
    for pages in [10, 20, 30] {
        read(&pool, "dune", pages).await;
    }
    let events = recorded(&pool).await;
    let receiver = Receiver::default();
    *receiver.takes_at_most.lock().unwrap() = Some(2);
    let runner = runner(&pool, &receiver, Duration::from_secs(30));

    let outcome = runner.run_once().await.unwrap();

    assert_eq!(
        outcome,
        Some(Outcome::Stopped {
            event: events[2].id
        })
    );
    let stopped = status(&pool, "to-the-shelf").await.unwrap().unwrap();
    assert_eq!(stopped.position, events[1].position);
    assert_eq!(stopped.applied, 2);
    assert_eq!(stopped.failed_event, Some(events[2].id));
    assert_eq!(stopped.last_error.as_deref(), Some("the receiver is down"));
    *receiver.takes_at_most.lock().unwrap() = None;
    all_delivered(&runner, &pool, 3).await;
    let ids: Vec<Uuid> = events.iter().map(|event| event.id).collect();
    assert_eq!(receiver.got(), ids);
    let recovered = status(&pool, "to-the-shelf").await.unwrap().unwrap();
    assert_eq!(recovered.failed_event, None);
}

#[tokio::test]
async fn a_process_that_stopped_after_the_receiver_answered_delivers_the_same_events_again() {
    let db = database().await;
    let pool = db.pool().await;
    for pages in [10, 20] {
        read(&pool, "dune", pages).await;
    }
    let events = recorded(&pool).await;
    let ids: Vec<Uuid> = events.iter().map(|event| event.id).collect();
    let first = Receiver::default();
    first.never_answers.store(true, Ordering::Relaxed);
    let stopped = {
        let runner = runner(&pool, &first, Duration::from_millis(300));
        tokio::spawn(async move { runner.run_once().await })
    };
    within("the receiver has the events", first.entered.notified()).await;
    stopped.abort();
    let _ = stopped.await;
    assert_eq!(first.got(), ids);

    let second = Receiver::default();
    let next = runner(&pool, &second, Duration::from_secs(30));
    all_delivered(&next, &pool, 2).await;

    assert_eq!(second.got(), ids);
}

#[tokio::test]
async fn a_runner_whose_lease_ended_while_it_delivered_does_not_move_the_position() {
    let db = database().await;
    let pool = db.pool().await;
    for pages in [10, 20] {
        read(&pool, "dune", pages).await;
    }
    let events = recorded(&pool).await;
    let ids: Vec<Uuid> = events.iter().map(|event| event.id).collect();
    let slow = Receiver::default();
    let answer = Arc::new(Notify::new());
    *slow.waits.lock().unwrap() = Some(answer.clone());
    let late = {
        let runner = runner(&pool, &slow, Duration::from_millis(200));
        tokio::spawn(async move { runner.run_once().await.unwrap() })
    };
    within("the slow delivery started", slow.entered.notified()).await;

    let fast = Receiver::default();
    let taker = runner(&pool, &fast, Duration::from_secs(30));
    all_delivered(&taker, &pool, 2).await;
    read(&pool, "dune", 30).await;
    answer.notify_one();
    let outcome = within("the slow step ended", late).await.unwrap();

    assert_eq!(outcome, Some(Outcome::Fenced));
    assert_eq!(slow.got(), ids);
    assert_eq!(fast.got(), ids);
    let kept = status(&pool, "to-the-shelf").await.unwrap().unwrap();
    assert_eq!(kept.position, events[1].position);
    assert_eq!(kept.applied, 2);
}

#[tokio::test]
async fn the_parts_of_a_relay_deliver_every_event_once_and_each_stream_in_order() {
    let db = database().await;
    let pool = db.pool().await;
    for round in 0..3 {
        for book in ["dune", "emma", "ulysses", "walden", "hamlet", "persuasion"] {
            read(&pool, book, round).await;
        }
    }
    let events = eventually("all events show", || async {
        let events = read_all(&pool, Position::START, 100).await.unwrap();
        (events.len() == 18).then_some(events)
    })
    .await;
    let receivers: Vec<Receiver> = (0..3).map(|_| Receiver::default()).collect();
    let runners: Vec<Runner<Receiver>> = Part::every(3)
        .into_iter()
        .zip(&receivers)
        .map(|(part, receiver)| {
            Runner::of_part(
                pool.clone(),
                "to-the-shelf",
                part,
                receiver.clone(),
                config(Duration::from_secs(30)),
            )
        })
        .collect();

    for runner in &runners {
        while runner.run_once().await.unwrap().is_some() {}
    }

    let mut all: Vec<Uuid> = receivers.iter().flat_map(Receiver::got).collect();
    all.sort();
    let mut ids: Vec<Uuid> = events.iter().map(|event| event.id).collect();
    ids.sort();
    assert_eq!(all, ids);
    for receiver in &receivers {
        let got = receiver.got();
        let in_order: Vec<Uuid> = events
            .iter()
            .filter(|event| got.contains(&event.id))
            .map(|event| event.id)
            .collect();
        assert_eq!(got, in_order);
    }
}

#[tokio::test]
async fn a_relay_that_panics_is_counted_and_the_runner_goes_on() {
    struct Panics(AtomicBool, Receiver);
    impl Relay for Panics {
        async fn deliver(&self, events: &[Recorded]) -> Result<(), Undelivered> {
            if self.0.swap(false, Ordering::Relaxed) {
                panic!("the relay broke");
            }
            self.1.deliver(events).await
        }
    }
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "dune", 10).await;
    let events = recorded(&pool).await;
    let receiver = Receiver::default();
    let runner = Arc::new(Runner::new(
        pool.clone(),
        "to-the-shelf",
        Panics(AtomicBool::new(true), receiver.clone()),
        config(Duration::from_secs(30)),
    ));
    let panics = runner.panics();
    let stop = Arc::new(Notify::new());
    let running = {
        let (runner, stop) = (runner.clone(), stop.clone());
        tokio::spawn(async move { runner.run(stop.notified()).await })
    };

    eventually("the event arrived after the panic", || async {
        (receiver.got() == vec![events[0].id]).then_some(())
    })
    .await;
    stop.notify_one();
    within("the runner stopped", running).await.unwrap();

    assert_eq!(panics.count(), 1);
    let ended = status(&pool, "to-the-shelf").await.unwrap().unwrap();
    assert_eq!(ended.failures, 1);
    assert!(!ended.held);
}

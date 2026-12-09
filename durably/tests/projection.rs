use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;

use durably::events::{Expected, NewEvent, Position, Recorded, Stream, append, read_all};
use durably::projection::{BoxError, Outcome, Projection, Runner, RunnerConfig, remove, status};
use durably_testkit::{Postgres, eventually, within};
use serde::Serialize;
use sqlx::{PgConnection, PgPool};
use tokio::sync::Notify;

#[derive(Serialize)]
struct PagesRead {
    pages: i64,
}

const READ_MODEL: &str = "CREATE TABLE pages_of_book (book text PRIMARY KEY, pages bigint NOT NULL); \
                          CREATE TABLE pages_of_book_v2 (book text PRIMARY KEY, pages bigint NOT NULL)";

async fn database() -> Postgres {
    let migrations: Vec<&'static str> = durably::events::MIGRATIONS
        .iter()
        .chain(durably::projection::MIGRATIONS)
        .copied()
        .chain([READ_MODEL])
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

const OLD: Table = Table {
    rows: "SELECT book, pages FROM pages_of_book ORDER BY book",
    add: "INSERT INTO pages_of_book (book, pages) VALUES ($1, $2) \
          ON CONFLICT (book) DO UPDATE SET pages = pages_of_book.pages + excluded.pages",
};

const NEW: Table = Table {
    rows: "SELECT book, pages FROM pages_of_book_v2 ORDER BY book",
    add: "INSERT INTO pages_of_book_v2 (book, pages) VALUES ($1, $2) \
          ON CONFLICT (book) DO UPDATE SET pages = pages_of_book_v2.pages + excluded.pages",
};

#[derive(Clone, Copy)]
struct Table {
    rows: &'static str,
    add: &'static str,
}

async fn rows(pool: &PgPool, table: Table) -> Vec<(String, i64)> {
    sqlx::query_as(table.rows).fetch_all(pool).await.unwrap()
}

#[derive(Clone)]
struct Pages {
    table: Table,
    refuses: Option<i64>,
    breaks: Option<i64>,
    refusing: Arc<AtomicBool>,
    calls: Arc<AtomicU32>,
    entered: Arc<Notify>,
    waits: Option<Arc<Notify>>,
    writes_first: bool,
}

impl Pages {
    fn into(table: Table) -> Pages {
        Pages {
            table,
            refuses: None,
            breaks: None,
            refusing: Arc::new(AtomicBool::new(true)),
            calls: Arc::new(AtomicU32::new(0)),
            entered: Arc::new(Notify::new()),
            waits: None,
            writes_first: false,
        }
    }

    fn writing_first(mut self) -> Pages {
        self.writes_first = true;
        self
    }

    async fn wait(&self) {
        if let Some(gate) = &self.waits {
            self.entered.notify_one();
            gate.notified().await;
        }
    }

    fn refusing(mut self, pages: i64) -> Pages {
        self.refuses = Some(pages);
        self
    }

    fn breaking_its_transaction_at(mut self, pages: i64) -> Pages {
        self.breaks = Some(pages);
        self
    }

    fn waiting(mut self) -> (Pages, Arc<Notify>) {
        let gate = Arc::new(Notify::new());
        self.waits = Some(gate.clone());
        (self, gate)
    }
}

impl Projection for Pages {
    async fn apply(&self, conn: &mut PgConnection, event: &Recorded) -> Result<(), BoxError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let pages = event.payload["pages"].as_i64().ok_or("no pages")?;
        if !self.writes_first {
            self.wait().await;
        }
        sqlx::query(self.table.add)
            .bind(&event.stream.id)
            .bind(pages)
            .execute(&mut *conn)
            .await?;
        if self.breaks == Some(pages) && self.refusing.load(Ordering::SeqCst) {
            let _ = sqlx::query("SELECT 1 / 0").execute(&mut *conn).await;
            return Ok(());
        }
        if self.refuses == Some(pages) && self.refusing.load(Ordering::SeqCst) {
            return Err(format!("{pages} pages are refused").into());
        }
        if self.writes_first {
            self.wait().await;
        }
        Ok(())
    }
}

fn config(lease: Duration) -> RunnerConfig {
    RunnerConfig {
        lease,
        poll_interval: Duration::from_millis(20),
        batch: 2,
    }
}

fn runner(pool: &PgPool, name: &str, pages: Pages) -> Runner<Pages> {
    Runner::new(pool.clone(), name, pages, config(Duration::from_secs(30)))
}

async fn until_idle(runner: &Runner<Pages>) {
    while runner.run_once().await.unwrap().is_some() {}
}

#[tokio::test]
async fn every_event_is_applied_once_in_batches_and_the_position_follows() {
    let db = database().await;
    let pool = db.pool().await;
    for (book, pages) in [("a", 1), ("b", 10), ("a", 2), ("b", 20), ("a", 4)] {
        read(&pool, book, pages).await;
    }
    let pages = Pages::into(OLD);
    let runner = runner(&pool, "pages", pages.clone());

    let first = runner.run_once().await.unwrap();
    until_idle(&runner).await;

    assert!(matches!(first, Some(Outcome::Applied { events: 2, .. })));
    assert_eq!(
        rows(&pool, OLD).await,
        [("a".to_owned(), 7), ("b".to_owned(), 30)]
    );
    assert_eq!(pages.calls.load(Ordering::SeqCst), 5);
    let last = read_all(&pool, Position::START, 10)
        .await
        .unwrap()
        .last()
        .unwrap()
        .position;
    let status = status(&pool, "pages").await.unwrap().unwrap();
    assert_eq!(status.position, last);
    assert_eq!(status.applied, 5);
    assert_eq!(status.failures, 0);
    assert!(status.caught_up());
    assert_eq!(status.lag, None);
    assert_eq!(runner.run_once().await.unwrap(), None);
}

#[tokio::test]
async fn a_runner_that_starts_after_another_stopped_goes_on_from_its_position_and_applies_no_event_twice()
 {
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "a", 1).await;
    read(&pool, "a", 2).await;
    let first = runner(&pool, "pages", Pages::into(OLD));
    until_idle(&first).await;
    first.release().await.unwrap();
    read(&pool, "a", 4).await;
    let pages = Pages::into(OLD);
    let second = runner(&pool, "pages", pages.clone());

    until_idle(&second).await;

    assert_eq!(rows(&pool, OLD).await, [("a".to_owned(), 7)]);
    assert_eq!(pages.calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_second_runner_does_nothing_while_the_first_holds_the_projection_and_takes_over_when_it_is_given_up()
 {
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "a", 1).await;
    let first = runner(&pool, "pages", Pages::into(OLD));
    until_idle(&first).await;
    read(&pool, "a", 2).await;
    let pages = Pages::into(OLD);
    let second = runner(&pool, "pages", pages.clone());

    assert_eq!(second.run_once().await.unwrap(), None);
    assert_eq!(pages.calls.load(Ordering::SeqCst), 0);
    assert!(status(&pool, "pages").await.unwrap().unwrap().held);

    first.release().await.unwrap();
    assert!(!status(&pool, "pages").await.unwrap().unwrap().held);
    until_idle(&second).await;

    assert_eq!(rows(&pool, OLD).await, [("a".to_owned(), 3)]);
}

#[tokio::test]
async fn a_runner_whose_lease_ended_in_the_middle_of_an_event_is_rolled_back_and_the_one_that_took_over_applies_it_once()
 {
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "a", 1).await;
    let (slow, gate) = Pages::into(OLD).waiting();
    let entered = slow.entered.clone();
    let stalled = Arc::new(Runner::new(
        pool.clone(),
        "pages",
        slow,
        config(Duration::from_millis(200)),
    ));
    let running = tokio::spawn({
        let stalled = stalled.clone();
        async move { stalled.run_once().await.unwrap() }
    });
    within("the first runner to enter its handler", entered.notified()).await;
    let pages = Pages::into(OLD);
    let other = runner(&pool, "pages", pages.clone());

    let taken = eventually("the lease of the first runner to end", || async {
        other.run_once().await.unwrap()
    })
    .await;
    gate.notify_one();
    let late = within("the first runner to finish", running).await.unwrap();

    assert!(matches!(taken, Outcome::Applied { events: 1, .. }));
    assert_eq!(late, Some(Outcome::Fenced));
    assert_eq!(rows(&pool, OLD).await, [("a".to_owned(), 1)]);
    assert_eq!(status(&pool, "pages").await.unwrap().unwrap().applied, 1);
}

#[tokio::test]
async fn the_runner_that_took_over_waits_for_the_rows_a_late_handler_still_holds_and_the_event_is_applied_once()
 {
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "a", 1).await;
    let (slow, gate) = Pages::into(OLD).writing_first().waiting();
    let entered = slow.entered.clone();
    let stalled = Arc::new(Runner::new(
        pool.clone(),
        "pages",
        slow,
        config(Duration::from_millis(200)),
    ));
    let running = tokio::spawn({
        let stalled = stalled.clone();
        async move { stalled.run_once().await.unwrap() }
    });
    within("the first runner to enter its handler", entered.notified()).await;
    let other = Arc::new(runner(&pool, "pages", Pages::into(OLD)));
    let taking = tokio::spawn({
        let other = other.clone();
        async move {
            eventually("the lease of the first runner to end", || async {
                other.run_once().await.unwrap()
            })
            .await
        }
    });

    eventually("the second runner to wait for the rows of the first", || async {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'transactionid' AND NOT granted)",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        waiting.then_some(())
    })
    .await;
    gate.notify_one();
    let late = within("the first runner to finish", running).await.unwrap();
    let taken = within("the second runner to finish", taking).await.unwrap();

    assert_eq!(late, Some(Outcome::Fenced));
    assert!(matches!(taken, Outcome::Applied { events: 1, .. }));
    assert_eq!(rows(&pool, OLD).await, [("a".to_owned(), 1)]);
}

#[tokio::test]
async fn an_event_the_handler_refuses_stops_the_projection_there_is_counted_and_is_applied_when_the_handler_takes_it()
 {
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "a", 1).await;
    read(&pool, "a", 13).await;
    read(&pool, "a", 2).await;
    let pages = Pages::into(OLD).refusing(13);
    let runner = runner(&pool, "pages", pages.clone());
    let refused = read_all(&pool, Position::START, 10).await.unwrap()[1].id;

    let first = runner.run_once().await.unwrap();
    let again = runner.run_once().await.unwrap();

    assert_eq!(first, Some(Outcome::Stopped { event: refused }));
    assert_eq!(again, Some(Outcome::Stopped { event: refused }));
    assert_eq!(rows(&pool, OLD).await, [("a".to_owned(), 1)]);
    let stopped = status(&pool, "pages").await.unwrap().unwrap();
    assert_eq!(stopped.applied, 1);
    assert_eq!(stopped.failures, 2);
    assert_eq!(stopped.failed_event, Some(refused));
    assert_eq!(stopped.last_error.as_deref(), Some("13 pages are refused"));
    assert!(stopped.stopped_for.is_some());
    assert_eq!(stopped.lag_events, 2);
    assert!(stopped.lag.is_some());
    assert!(!stopped.caught_up());

    pages.refusing.store(false, Ordering::SeqCst);
    until_idle(&runner).await;

    assert_eq!(rows(&pool, OLD).await, [("a".to_owned(), 16)]);
    let healed = status(&pool, "pages").await.unwrap().unwrap();
    assert_eq!(healed.failures, 2);
    assert_eq!(healed.failed_event, None);
    assert_eq!(healed.last_error, None);
    assert_eq!(healed.stopped_for, None);
    assert!(healed.caught_up());
}

#[tokio::test]
async fn a_handler_that_broke_its_transaction_and_said_nothing_stops_the_projection_and_is_counted()
{
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "a", 1).await;
    read(&pool, "a", 13).await;
    let pages = Pages::into(OLD).breaking_its_transaction_at(13);
    let runner = runner(&pool, "pages", pages.clone());
    let broken = read_all(&pool, Position::START, 10).await.unwrap()[1].id;

    let first = runner.run_once().await.unwrap();

    assert_eq!(first, Some(Outcome::Stopped { event: broken }));
    assert_eq!(rows(&pool, OLD).await, [("a".to_owned(), 1)]);
    let stopped = status(&pool, "pages").await.unwrap().unwrap();
    assert_eq!(stopped.applied, 1);
    assert_eq!(stopped.failures, 1);
    assert_eq!(stopped.failed_event, Some(broken));
    assert!(stopped.last_error.unwrap().contains("aborted"));

    pages.refusing.store(false, Ordering::SeqCst);
    until_idle(&runner).await;

    assert_eq!(rows(&pool, OLD).await, [("a".to_owned(), 14)]);
    assert_eq!(
        status(&pool, "pages").await.unwrap().unwrap().failed_event,
        None
    );
}

#[tokio::test]
async fn a_projection_under_a_new_name_is_rebuilt_from_the_first_event_into_the_same_rows_while_the_old_one_serves()
 {
    let db = database().await;
    let pool = db.pool().await;
    for (book, pages) in [("a", 1), ("b", 10), ("a", 2)] {
        read(&pool, book, pages).await;
    }
    let old = runner(&pool, "pages-v1", Pages::into(OLD));
    until_idle(&old).await;
    let new = runner(&pool, "pages-v2", Pages::into(NEW));

    assert_eq!(status(&pool, "pages-v2").await.unwrap(), None);
    new.run_once().await.unwrap();
    assert!(
        !status(&pool, "pages-v2")
            .await
            .unwrap()
            .unwrap()
            .caught_up()
    );
    read(&pool, "b", 20).await;
    until_idle(&old).await;
    until_idle(&new).await;

    assert!(
        status(&pool, "pages-v2")
            .await
            .unwrap()
            .unwrap()
            .caught_up()
    );
    assert_eq!(rows(&pool, NEW).await, rows(&pool, OLD).await);
    assert!(remove(&pool, "pages-v1").await.unwrap());
    assert!(!remove(&pool, "pages-v1").await.unwrap());
    assert_eq!(status(&pool, "pages-v1").await.unwrap(), None);
}

#[tokio::test]
async fn a_running_runner_follows_new_events_outlives_a_panic_of_its_handler_and_gives_the_projection_up_on_shutdown()
 {
    struct Panicking(Pages, AtomicBool);
    impl Projection for Panicking {
        async fn apply(&self, conn: &mut PgConnection, event: &Recorded) -> Result<(), BoxError> {
            if self.1.swap(false, Ordering::SeqCst) {
                panic!("the handler panicked");
            }
            self.0.apply(conn, event).await
        }
    }
    let db = database().await;
    let pool = db.pool().await;
    read(&pool, "a", 1).await;
    let runner = Arc::new(Runner::new(
        pool.clone(),
        "pages",
        Panicking(Pages::into(OLD), AtomicBool::new(true)),
        config(Duration::from_secs(30)),
    ));
    let panics = runner.panics();
    let stop = Arc::new(Notify::new());
    let running = tokio::spawn({
        let (runner, stop) = (runner.clone(), stop.clone());
        async move { runner.run(stop.notified()).await }
    });

    read(&pool, "a", 2).await;
    eventually("both events to be applied", || async {
        (rows(&pool, OLD).await == [("a".to_owned(), 3)]).then_some(())
    })
    .await;
    stop.notify_one();
    within("the runner to stop", running).await.unwrap();

    assert_eq!(panics.count(), 1);
    let status = status(&pool, "pages").await.unwrap().unwrap();
    assert_eq!(status.failures, 1);
    assert_eq!(status.applied, 2);
    assert!(!status.held);
}

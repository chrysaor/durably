use std::sync::Arc;
use std::time::Duration;

use outlast::deadline::{Backoff, DeadlineWorker, Outcome, WorkerConfig};
use outlast::saga::failpoints::{ALL, FailPointRegistry};
use outlast::saga::{BoxError, Delivery, Saga, Step, Timeouts, deliver};
use outlast_testkit::Postgres;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

const EFFECT: &str = "CREATE TABLE effect (seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
                      worker text NOT NULL, note text NOT NULL)";

async fn database() -> Postgres {
    let mut migrations = Vec::new();
    migrations.extend_from_slice(outlast::outbox::MIGRATIONS);
    migrations.extend_from_slice(outlast::inbox::MIGRATIONS);
    migrations.extend_from_slice(outlast::deadline::MIGRATIONS);
    migrations.extend_from_slice(outlast::saga::MIGRATIONS);
    migrations.push(EFFECT);
    Postgres::start(&migrations).await
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
enum Tally {
    Counting { total: i64 },
    Closed { total: i64 },
}

#[derive(Clone)]
enum Note {
    Open(String),
    Add(String, i64),
}

#[derive(Clone)]
struct Counter {
    worker: &'static str,
    failpoints: Arc<FailPointRegistry>,
}

impl Counter {
    fn new(worker: &'static str) -> Counter {
        Counter {
            worker,
            failpoints: Arc::default(),
        }
    }

    fn dying_at(point: &str) -> Counter {
        let failpoints = Arc::new(FailPointRegistry::new());
        fail_parallel::cfg(failpoints.clone(), point, "panic").unwrap();
        Counter {
            worker: "dying",
            failpoints,
        }
    }
}

impl Saga for Counter {
    const KIND: &'static str = "tally";
    type State = Tally;
    type Message = Note;
    type Effect = String;

    fn id(&self, message: &Note) -> String {
        let (Note::Open(id) | Note::Add(id, _)) = message;
        id.clone()
    }

    fn start(&self, message: &Note) -> Option<Step<Tally, String>> {
        let Note::Open(id) = message else {
            return None;
        };
        Some(
            Step::to(Tally::Counting { total: 0 })
                .effect("opened".to_owned())
                .send("tally-opened", id)
                .deadline(Duration::from_secs(60)),
        )
    }

    fn handle(&self, state: Tally, message: &Note) -> Step<Tally, String> {
        match (state, message) {
            (Tally::Counting { total }, Note::Add(_, n)) => {
                Step::to(Tally::Counting { total: total + n })
                    .effect(format!("add {n}"))
                    .send("tally-added", n)
                    .deadline(Duration::from_secs(120))
            }
            (state, _) => Step::to(state),
        }
    }

    fn timeout(&self, state: Tally) -> Step<Tally, String> {
        match state {
            Tally::Counting { total } => Step::end(Tally::Closed { total })
                .effect("closed".to_owned())
                .send("tally-closed", &total),
            closed @ Tally::Closed { .. } => Step::to(closed),
        }
    }

    async fn perform(&self, conn: &mut PgConnection, note: String) -> Result<(), BoxError> {
        sqlx::query("INSERT INTO effect (worker, note) VALUES ($1, $2)")
            .bind(self.worker)
            .bind(&note)
            .execute(conn)
            .await?;
        Ok(())
    }

    fn failpoints(&self) -> Arc<FailPointRegistry> {
        self.failpoints.clone()
    }
}

async fn send(pool: &PgPool, saga: &Counter, message_id: Uuid, note: &Note) -> Delivery {
    let mut tx = pool.begin().await.unwrap();
    let delivery = deliver(&mut tx, saga, message_id, note).await.unwrap();
    tx.commit().await.unwrap();
    delivery
}

async fn dies_delivering(db: &Postgres, point: &str, message_id: Uuid, note: &Note) {
    let pool = db.pool().await;
    let dying = Counter::dying_at(point);
    let note = note.clone();
    let died = tokio::spawn(async move { send(&pool, &dying, message_id, &note).await }).await;
    assert!(
        died.is_err_and(|death| death.is_panic()),
        "the worker did not die at {point}"
    );
}

fn worker(pool: PgPool, saga: Counter) -> DeadlineWorker<Timeouts<Counter>> {
    DeadlineWorker::new(
        pool,
        Timeouts::new(saga),
        WorkerConfig {
            lease: Duration::from_secs(30),
            poll_interval: Duration::from_millis(20),
            max_attempts: 4,
            backoff: Backoff {
                first: Duration::from_secs(10),
                max: Duration::from_secs(60),
            },
        },
    )
}

async fn the_deadline_is_due_and_free(pool: &PgPool) {
    sqlx::query(
        "UPDATE outlast_deadline SET due_at = now() - interval '1 minute', \
             lease_until = now() - interval '1 minute'",
    )
    .execute(pool)
    .await
    .unwrap();
}

#[derive(Debug, PartialEq)]
struct Written {
    saga: Option<(serde_json::Value, i64, bool)>,
    effects: Vec<(String, String)>,
    commands: Vec<String>,
    deadlines: i64,
    received: i64,
}

async fn written(pool: &PgPool, id: &str) -> Written {
    Written {
        saga: sqlx::query_as(
            "SELECT state, version, ended_at IS NOT NULL FROM outlast_saga \
             WHERE kind = 'tally' AND id = $1",
        )
        .bind(id)
        .fetch_optional(pool)
        .await
        .unwrap(),
        effects: sqlx::query_as("SELECT worker, note FROM effect ORDER BY seq")
            .fetch_all(pool)
            .await
            .unwrap(),
        commands: sqlx::query_scalar("SELECT kind FROM outlast_outbox WHERE key = $1 ORDER BY id")
            .bind(id)
            .fetch_all(pool)
            .await
            .unwrap(),
        deadlines: sqlx::query_scalar("SELECT count(*) FROM outlast_deadline")
            .fetch_one(pool)
            .await
            .unwrap(),
        received: sqlx::query_scalar("SELECT count(*) FROM outlast_inbox")
            .fetch_one(pool)
            .await
            .unwrap(),
    }
}

async fn forget_everything(pool: &PgPool) {
    sqlx::raw_sql("TRUNCATE effect, outlast_saga, outlast_outbox, outlast_deadline, outlast_inbox")
        .execute(pool)
        .await
        .unwrap();
}

fn by(worker: &str, note: &str) -> (String, String) {
    (worker.to_owned(), note.to_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_whose_worker_dies_at_any_point_leaves_nothing_and_the_redelivery_applies_it_once() {
    let db = database().await;
    let pool = db.pool().await;
    for point in ALL {
        forget_everything(&pool).await;
        let id = format!("tally at {point}");
        let open = (Uuid::new_v4(), Note::Open(id.clone()));
        let add = (Uuid::new_v4(), Note::Add(id.clone(), 5));
        let nothing = written(&pool, &id).await;

        dies_delivering(&db, point, open.0, &open.1).await;
        let after_the_start_died = written(&pool, &id).await;
        let started = send(&pool, &Counter::new("heir"), open.0, &open.1).await;
        let opened = written(&pool, &id).await;
        dies_delivering(&db, point, add.0, &add.1).await;
        let after_the_step_died = written(&pool, &id).await;
        let handled = send(&pool, &Counter::new("heir"), add.0, &add.1).await;
        let repeated = send(&pool, &Counter::new("heir"), add.0, &add.1).await;

        assert_eq!(after_the_start_died, nothing, "{point}");
        assert_eq!(started, Delivery::Started, "{point}");
        assert_eq!(after_the_step_died, opened, "{point}");
        assert_eq!(handled, Delivery::Handled, "{point}");
        assert_eq!(repeated, Delivery::Duplicate, "{point}");
        assert_eq!(
            written(&pool, &id).await,
            Written {
                saga: Some((serde_json::json!({"Counting": {"total": 5}}), 2, false)),
                effects: vec![by("heir", "opened"), by("heir", "add 5")],
                commands: vec!["tally-opened".to_owned(), "tally-added".to_owned()],
                deadlines: 1,
                received: 2,
            },
            "{point}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_whose_worker_dies_at_any_point_of_its_step_ends_the_saga_once_at_the_next_worker()
 {
    let db = database().await;
    let pool = db.pool().await;
    for point in ALL {
        forget_everything(&pool).await;
        let id = format!("tally at {point}");
        let _ = send(
            &pool,
            &Counter::new("starter"),
            Uuid::new_v4(),
            &Note::Open(id.clone()),
        )
        .await;
        let opened = written(&pool, &id).await;
        the_deadline_is_due_and_free(&pool).await;

        let dying = worker(db.pool().await, Counter::dying_at(point));
        let died = tokio::spawn(async move { dying.run_once().await }).await;
        let after_the_death = written(&pool, &id).await;
        the_deadline_is_due_and_free(&pool).await;
        let heir = worker(db.pool().await, Counter::new("heir"));
        let first = heir.run_once().await.unwrap();
        let second = heir.run_once().await.unwrap();

        assert!(died.is_err_and(|death| death.is_panic()), "{point}");
        assert_eq!(after_the_death, opened, "{point}");
        assert!(matches!(first, Some(Outcome::Completed(_))), "{first:?}");
        assert_eq!(second, None, "{point}");
        assert_eq!(
            written(&pool, &id).await,
            Written {
                saga: Some((serde_json::json!({"Closed": {"total": 0}}), 2, true)),
                effects: vec![by("starter", "opened"), by("heir", "closed")],
                commands: vec!["tally-opened".to_owned(), "tally-closed".to_owned()],
                deadlines: 0,
                received: 1,
            },
            "{point}"
        );
    }
}

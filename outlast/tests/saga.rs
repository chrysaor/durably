use std::sync::Arc;
use std::time::Duration;

use outlast::deadline::{Backoff, DeadlineWorker, Outcome, WorkerConfig};
use outlast::saga::{BoxError, Delivery, Error, Saga, Step, Timeouts, deliver, forget_ended};
use outlast_testkit::{Postgres, eventually, within};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{PgConnection, PgPool};
use tokio::sync::Notify;
use uuid::Uuid;

const EFFECT: &str = "CREATE TABLE effect (seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
                      worker text NOT NULL, note text NOT NULL)";
const DEADLINE: Duration = Duration::from_secs(60);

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
    Closed { total: i64, by: String },
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
enum NewerTally {
    Counting { total: i64 },
    Paused { total: i64 },
    Closed { total: i64, by: String },
}

enum Note {
    Open(&'static str),
    Add(&'static str, i64),
    Extend(&'static str),
    Pause(&'static str),
    Close(&'static str),
}

impl Note {
    fn id(&self) -> String {
        let (Note::Open(id)
        | Note::Add(id, _)
        | Note::Extend(id)
        | Note::Pause(id)
        | Note::Close(id)) = self;
        (*id).to_owned()
    }
}

#[derive(Clone)]
struct Counter {
    worker: &'static str,
    entered: Arc<Notify>,
    release: Option<Arc<Notify>>,
}

impl Counter {
    fn new(worker: &'static str) -> Counter {
        Counter {
            worker,
            entered: Arc::default(),
            release: None,
        }
    }

    fn held_until(mut self, release: &Arc<Notify>) -> Counter {
        self.release = Some(release.clone());
        self
    }

    async fn record(&self, conn: &mut PgConnection, note: String) -> Result<(), BoxError> {
        sqlx::query("INSERT INTO effect (worker, note) VALUES ($1, $2)")
            .bind(self.worker)
            .bind(&note)
            .execute(conn)
            .await?;
        self.entered.notify_one();
        if let Some(release) = &self.release {
            release.notified().await;
        }
        Ok(())
    }
}

fn opened<S>(state: S, id: &str) -> Step<S, String> {
    Step::to(state)
        .effect("opened".to_owned())
        .send("tally-opened", id)
        .deadline(DEADLINE)
}

fn closed<S>(state: S, total: i64, by: &str) -> Step<S, String> {
    Step::end(state)
        .effect(format!("closed by {by}"))
        .send("tally-closed", &total)
}

impl Saga for Counter {
    const KIND: &'static str = "tally";
    type State = Tally;
    type Message = Note;
    type Effect = String;

    fn id(&self, message: &Note) -> String {
        message.id()
    }

    fn start(&self, message: &Note) -> Option<Step<Tally, String>> {
        match message {
            Note::Open(id) => Some(opened(Tally::Counting { total: 0 }, id)),
            _ => None,
        }
    }

    fn handle(&self, state: Tally, message: &Note) -> Step<Tally, String> {
        match (state, message) {
            (Tally::Counting { total }, Note::Add(_, n)) => {
                Step::to(Tally::Counting { total: total + n }).effect(format!("add {n}"))
            }
            (Tally::Counting { total }, Note::Extend(_)) => Step::to(Tally::Counting { total })
                .effect("extended".to_owned())
                .deadline(DEADLINE * 2),
            (Tally::Counting { total }, Note::Close(_)) => {
                let by = "message".to_owned();
                closed(Tally::Closed { total, by }, total, "message")
            }
            (state, _) => Step::to(state),
        }
    }

    fn timeout(&self, state: Tally) -> Step<Tally, String> {
        match state {
            Tally::Counting { total } => {
                let by = "deadline".to_owned();
                closed(Tally::Closed { total, by }, total, "deadline")
            }
            state => Step::to(state),
        }
    }

    async fn perform(&self, conn: &mut PgConnection, note: String) -> Result<(), BoxError> {
        self.record(conn, note).await
    }
}

#[derive(Clone)]
struct NewerCounter(Counter);

impl Saga for NewerCounter {
    const KIND: &'static str = "tally";
    type State = NewerTally;
    type Message = Note;
    type Effect = String;

    fn id(&self, message: &Note) -> String {
        message.id()
    }

    fn start(&self, message: &Note) -> Option<Step<NewerTally, String>> {
        match message {
            Note::Open(id) => Some(opened(NewerTally::Counting { total: 0 }, id)),
            _ => None,
        }
    }

    fn handle(&self, state: NewerTally, message: &Note) -> Step<NewerTally, String> {
        match (state, message) {
            (NewerTally::Counting { total }, Note::Pause(_)) => {
                Step::to(NewerTally::Paused { total }).effect("paused".to_owned())
            }
            (NewerTally::Paused { total }, Note::Add(_, n)) => {
                Step::to(NewerTally::Paused { total: total + n }).effect(format!("add {n}"))
            }
            (state, _) => Step::to(state),
        }
    }

    fn timeout(&self, state: NewerTally) -> Step<NewerTally, String> {
        match state {
            NewerTally::Counting { total } | NewerTally::Paused { total } => {
                let by = "deadline".to_owned();
                closed(NewerTally::Closed { total, by }, total, "deadline")
            }
            state => Step::to(state),
        }
    }

    async fn perform(&self, conn: &mut PgConnection, note: String) -> Result<(), BoxError> {
        self.0.record(conn, note).await
    }
}

#[derive(Clone)]
struct Other(Counter);

impl Saga for Other {
    const KIND: &'static str = "other";
    type State = Tally;
    type Message = Note;
    type Effect = String;

    fn id(&self, message: &Note) -> String {
        self.0.id(message)
    }

    fn start(&self, message: &Note) -> Option<Step<Tally, String>> {
        self.0.start(message)
    }

    fn handle(&self, state: Tally, message: &Note) -> Step<Tally, String> {
        self.0.handle(state, message)
    }

    fn timeout(&self, state: Tally) -> Step<Tally, String> {
        self.0.timeout(state)
    }

    async fn perform(&self, conn: &mut PgConnection, note: String) -> Result<(), BoxError> {
        self.0.record(conn, note).await
    }
}

async fn send<S: Saga<Message = Note>>(
    pool: &PgPool,
    saga: &S,
    message_id: Uuid,
    note: Note,
) -> Result<Delivery, Error> {
    let mut tx = pool.begin().await.unwrap();
    let delivery = deliver(&mut tx, saga, message_id, &note).await;
    if delivery.is_ok() {
        tx.commit().await.unwrap();
    } else {
        tx.rollback().await.unwrap();
    }
    delivery
}

async fn sent<S: Saga<Message = Note>>(pool: &PgPool, saga: &S, note: Note) -> Delivery {
    send(pool, saga, Uuid::new_v4(), note).await.unwrap()
}

async fn took<S: Saga<Message = Note>>(pool: &PgPool, saga: &S, note: Note) {
    let delivery = sent(pool, saga, note).await;
    assert!(
        matches!(delivery, Delivery::Started | Delivery::Handled),
        "{delivery:?}"
    );
}

#[derive(Debug, PartialEq)]
struct Row {
    state: Value,
    version: i64,
    deadline: Option<Uuid>,
    ended: bool,
}

async fn saga(pool: &PgPool, kind: &str, id: &str) -> Option<Row> {
    let row: Option<(Value, i64, Option<Uuid>, bool)> = sqlx::query_as(
        "SELECT state, version, deadline_id, ended_at IS NOT NULL FROM outlast_saga \
         WHERE kind = $1 AND id = $2",
    )
    .bind(kind)
    .bind(id)
    .fetch_optional(pool)
    .await
    .unwrap();
    row.map(|(state, version, deadline, ended)| Row {
        state,
        version,
        deadline,
        ended,
    })
}

async fn tally(pool: &PgPool) -> Row {
    saga(pool, "tally", "t1").await.expect("the saga exists")
}

async fn notes(pool: &PgPool) -> Vec<(String, String)> {
    sqlx::query_as("SELECT worker, note FROM effect ORDER BY seq")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn outbox(pool: &PgPool) -> Vec<(String, String, Value)> {
    sqlx::query_as("SELECT key, kind, payload FROM outlast_outbox ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn deadlines(pool: &PgPool) -> Vec<(Uuid, String, Value, i32)> {
    sqlx::query_as("SELECT id, kind, payload, attempts FROM outlast_deadline ORDER BY due_at")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn seconds_until_due(pool: &PgPool, id: Uuid) -> f64 {
    sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM due_at - now())::float8 FROM outlast_deadline WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn received(pool: &PgPool, message_id: Uuid) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM outlast_inbox WHERE message_id = $1)")
        .bind(message_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn make_due(pool: &PgPool) {
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '1 minute'")
        .execute(pool)
        .await
        .unwrap();
}

async fn someone_waits_for_a_lock(pool: &PgPool) {
    eventually("a transaction to wait for a lock", || async {
        let waiting: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted)")
                .fetch_one(pool)
                .await
                .unwrap();
        waiting.then_some(())
    })
    .await;
}

fn worker<S: Saga>(pool: PgPool, saga: S) -> DeadlineWorker<Timeouts<S>> {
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

fn by(worker: &str, note: &str) -> (String, String) {
    (worker.to_owned(), note.to_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_that_starts_a_saga_stores_its_state_effect_command_and_deadline_together() {
    let db = database().await;
    let pool = db.pool().await;

    let delivery = sent(&pool, &Counter::new("a"), Note::Open("t1")).await;

    assert_eq!(delivery, Delivery::Started);
    let row = tally(&pool).await;
    let stored = deadlines(&pool).await;
    assert_eq!(row.state, json!({"Counting": {"total": 0}}));
    assert_eq!(row.version, 1);
    assert!(!row.ended);
    assert_eq!(stored.len(), 1);
    assert_eq!(row.deadline, Some(stored[0].0));
    assert_eq!(
        (stored[0].1.as_str(), &stored[0].2),
        ("durably-saga:tally", &json!("t1"))
    );
    let waits = seconds_until_due(&pool, stored[0].0).await;
    assert!(waits > 55.0 && waits <= 60.0, "waits {waits}s");
    assert_eq!(
        outbox(&pool).await,
        vec![("t1".to_owned(), "tally-opened".to_owned(), json!("t1"))]
    );
    assert_eq!(notes(&pool).await, vec![by("a", "opened")]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_messages_for_one_saga_at_two_workers_at_once_apply_one_after_the_other() {
    let db = database().await;
    let pool = db.pool().await;
    took(&pool, &Counter::new("starter"), Note::Open("t1")).await;
    let release = Arc::new(Notify::new());
    let held = Counter::new("a").held_until(&release);
    let entered = held.entered.clone();
    let (pod_a, pod_b) = (db.pool().await, db.pool().await);
    let first = tokio::spawn(async move { sent(&pod_a, &held, Note::Add("t1", 1)).await });
    within("the held worker to perform its effect", entered.notified()).await;
    let second =
        tokio::spawn(async move { sent(&pod_b, &Counter::new("b"), Note::Add("t1", 2)).await });
    someone_waits_for_a_lock(&pool).await;
    let second_waited = !second.is_finished();

    release.notify_one();
    let (first, second) = (first.await, second.await);
    let (first, second) = (first.unwrap(), second.unwrap());

    assert!(second_waited);
    assert_eq!((first, second), (Delivery::Handled, Delivery::Handled));
    let row = tally(&pool).await;
    assert_eq!(row.state, json!({"Counting": {"total": 3}}));
    assert_eq!(row.version, 3);
    assert_eq!(
        notes(&pool).await,
        vec![by("starter", "opened"), by("a", "add 1"), by("b", "add 2")]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_messages_that_start_one_saga_at_once_start_it_once() {
    let db = database().await;
    let pool = db.pool().await;
    let release = Arc::new(Notify::new());
    let held = Counter::new("a").held_until(&release);
    let entered = held.entered.clone();
    let (pod_a, pod_b) = (db.pool().await, db.pool().await);
    let first = tokio::spawn(async move { sent(&pod_a, &held, Note::Open("t1")).await });
    within("the held worker to perform its effect", entered.notified()).await;
    let second =
        tokio::spawn(async move { sent(&pod_b, &Counter::new("b"), Note::Open("t1")).await });
    someone_waits_for_a_lock(&pool).await;

    release.notify_one();
    let (first, second) = (first.await, second.await);
    let (first, second) = (first.unwrap(), second.unwrap());

    assert_eq!((first, second), (Delivery::Started, Delivery::Handled));
    assert_eq!(notes(&pool).await, vec![by("a", "opened")]);
    assert_eq!(outbox(&pool).await.len(), 1);
    assert_eq!(deadlines(&pool).await.len(), 1);
    assert_eq!(tally(&pool).await.version, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_delivered_twice_is_applied_once() {
    let db = database().await;
    let pool = db.pool().await;
    let counter = Counter::new("a");
    took(&pool, &counter, Note::Open("t1")).await;
    let message_id = Uuid::new_v4();

    let first = send(&pool, &counter, message_id, Note::Add("t1", 5)).await;
    let second = send(&pool, &counter, message_id, Note::Add("t1", 5)).await;

    assert_eq!(first.unwrap(), Delivery::Handled);
    assert_eq!(second.unwrap(), Delivery::Duplicate);
    let row = tally(&pool).await;
    assert_eq!(row.state, json!({"Counting": {"total": 5}}));
    assert_eq!(row.version, 2);
    assert_eq!(
        notes(&pool).await,
        vec![by("a", "opened"), by("a", "add 5")]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_message_for_two_kinds_of_saga_is_applied_by_each_once() {
    let db = database().await;
    let pool = db.pool().await;
    let counter = Counter::new("a");
    let other = Other(Counter::new("b"));
    let message_id = Uuid::new_v4();

    let deliveries = [
        send(&pool, &counter, message_id, Note::Open("t1"))
            .await
            .unwrap(),
        send(&pool, &other, message_id, Note::Open("t1"))
            .await
            .unwrap(),
        send(&pool, &other, message_id, Note::Open("t1"))
            .await
            .unwrap(),
    ];

    assert_eq!(
        deliveries,
        [Delivery::Started, Delivery::Started, Delivery::Duplicate]
    );
    assert!(saga(&pool, "tally", "t1").await.is_some());
    assert!(saga(&pool, "other", "t1").await.is_some());
    assert_eq!(
        notes(&pool).await,
        vec![by("a", "opened"), by("b", "opened")]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_that_arrives_while_the_first_is_handled_is_a_duplicate_once_the_first_commits() {
    let db = database().await;
    let pool = db.pool().await;
    took(&pool, &Counter::new("starter"), Note::Open("t1")).await;
    let message_id = Uuid::new_v4();
    let release = Arc::new(Notify::new());
    let held = Counter::new("a").held_until(&release);
    let entered = held.entered.clone();
    let (pod_a, pod_b) = (db.pool().await, db.pool().await);
    let first =
        tokio::spawn(async move { send(&pod_a, &held, message_id, Note::Add("t1", 5)).await });
    within("the held worker to perform its effect", entered.notified()).await;
    let repeat = tokio::spawn(async move {
        send(&pod_b, &Counter::new("b"), message_id, Note::Add("t1", 5)).await
    });
    someone_waits_for_a_lock(&pool).await;

    release.notify_one();
    let (first, repeat) = (first.await, repeat.await);
    let (first, repeat) = (first.unwrap().unwrap(), repeat.unwrap().unwrap());

    assert_eq!((first, repeat), (Delivery::Handled, Delivery::Duplicate));
    assert_eq!(tally(&pool).await.state, json!({"Counting": {"total": 5}}));
    assert_eq!(
        notes(&pool).await,
        vec![by("starter", "opened"), by("a", "add 5")]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_dies_before_its_commit_leaves_nothing_and_the_redelivery_applies_from_the_start()
 {
    let db = database().await;
    let pool = db.pool().await;
    took(&pool, &Counter::new("starter"), Note::Open("t1")).await;
    let before = tally(&pool).await;
    let message_id = Uuid::new_v4();
    let never = Arc::new(Notify::new());
    let dying = Counter::new("dying").held_until(&never);
    let entered = dying.entered.clone();
    let dying_pod = db.pool().await;
    let pod = dying_pod.clone();
    let running =
        tokio::spawn(async move { send(&pod, &dying, message_id, Note::Close("t1")).await });
    within("the held worker to perform its effect", entered.notified()).await;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());
    dying_pod.close().await;

    assert_eq!(tally(&pool).await, before);
    assert_eq!(notes(&pool).await, vec![by("starter", "opened")]);
    assert_eq!(outbox(&pool).await.len(), 1);
    assert_eq!(deadlines(&pool).await.len(), 1);
    assert!(!received(&pool, message_id).await);

    let redelivered = send(
        &db.pool().await,
        &Counter::new("heir"),
        message_id,
        Note::Close("t1"),
    )
    .await
    .unwrap();

    assert_eq!(redelivered, Delivery::Handled);
    let row = tally(&pool).await;
    assert!(row.ended);
    assert_eq!(row.version, 2);
    assert_eq!(
        notes(&pool).await,
        vec![by("starter", "opened"), by("heir", "closed by message")]
    );
    assert!(deadlines(&pool).await.is_empty());
    assert_eq!(outbox(&pool).await.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_redelivered_after_its_step_committed_is_a_duplicate_after_a_restart() {
    let db = database().await;
    let pool = db.pool().await;
    let message_id = Uuid::new_v4();
    let first_process = db.pool().await;
    took(&first_process, &Counter::new("first"), Note::Open("t1")).await;
    let first = send(
        &first_process,
        &Counter::new("first"),
        message_id,
        Note::Add("t1", 5),
    )
    .await
    .unwrap();
    first_process.close().await;

    let second_process = db.pool().await;
    let repeat = send(
        &second_process,
        &Counter::new("second"),
        message_id,
        Note::Add("t1", 5),
    )
    .await
    .unwrap();

    assert_eq!((first, repeat), (Delivery::Handled, Delivery::Duplicate));
    let row = tally(&pool).await;
    assert_eq!(row.state, json!({"Counting": {"total": 5}}));
    assert_eq!(row.version, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_that_sets_another_deadline_cancels_the_one_before_and_the_end_cancels_the_last() {
    let db = database().await;
    let pool = db.pool().await;
    let counter = Counter::new("a");
    took(&pool, &counter, Note::Open("t1")).await;
    let first = deadlines(&pool).await;

    took(&pool, &counter, Note::Extend("t1")).await;
    let extended = deadlines(&pool).await;
    let extended_row = tally(&pool).await;
    took(&pool, &counter, Note::Add("t1", 1)).await;
    let kept = deadlines(&pool).await;
    let kept_row = tally(&pool).await;
    took(&pool, &counter, Note::Close("t1")).await;

    assert_eq!(first.len(), 1);
    assert_eq!(extended.len(), 1);
    assert_ne!(extended[0].0, first[0].0);
    assert_eq!(extended_row.deadline, Some(extended[0].0));
    assert_eq!(kept, extended);
    assert_eq!(kept_row.deadline, Some(extended[0].0));
    assert!(deadlines(&pool).await.is_empty());
    assert_eq!(tally(&pool).await.deadline, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_reaches_its_saga_after_every_process_restarted() {
    let db = database().await;
    let pool = db.pool().await;
    let first_process = db.pool().await;
    took(&first_process, &Counter::new("first"), Note::Open("t1")).await;
    first_process.close().await;

    let second = worker(db.pool().await, Counter::new("second"));
    let early = second.run_once().await.unwrap();
    make_due(&pool).await;
    let fired = second.run_once().await.unwrap();

    assert_eq!(early, None);
    assert!(matches!(fired, Some(Outcome::Completed(_))));
    let row = tally(&pool).await;
    assert_eq!(row.state, json!({"Closed": {"total": 0, "by": "deadline"}}));
    assert!(row.ended);
    assert_eq!(row.deadline, None);
    assert_eq!(
        notes(&pool).await,
        vec![by("first", "opened"), by("second", "closed by deadline")]
    );
    assert_eq!(outbox(&pool).await[1].1, "tally-closed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_that_arrives_while_the_deadline_runs_finds_the_saga_ended_by_it() {
    let db = database().await;
    let pool = db.pool().await;
    took(&pool, &Counter::new("starter"), Note::Open("t1")).await;
    make_due(&pool).await;
    let release = Arc::new(Notify::new());
    let held = Counter::new("deadline").held_until(&release);
    let entered = held.entered.clone();
    let deadline_worker = worker(db.pool().await, held);
    let fired = tokio::spawn(async move { deadline_worker.run_once().await });
    within("the held worker to perform its effect", entered.notified()).await;
    let pod = db.pool().await;
    let message =
        tokio::spawn(async move { sent(&pod, &Counter::new("message"), Note::Close("t1")).await });
    someone_waits_for_a_lock(&pool).await;

    release.notify_one();
    let (fired, message) = (fired.await, message.await);
    let (fired, message) = (fired.unwrap().unwrap(), message.unwrap());

    assert!(matches!(fired, Some(Outcome::Completed(_))));
    assert_eq!(message, Delivery::Ended);
    assert_eq!(
        tally(&pool).await.state,
        json!({"Closed": {"total": 0, "by": "deadline"}})
    );
    assert_eq!(
        notes(&pool).await,
        vec![
            by("starter", "opened"),
            by("deadline", "closed by deadline")
        ]
    );
    assert_eq!(outbox(&pool).await.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_that_fires_while_a_message_ends_the_saga_is_fenced_and_changes_nothing() {
    let db = database().await;
    let pool = db.pool().await;
    took(&pool, &Counter::new("starter"), Note::Open("t1")).await;
    make_due(&pool).await;
    let release = Arc::new(Notify::new());
    let held = Counter::new("message").held_until(&release);
    let entered = held.entered.clone();
    let pod = db.pool().await;
    let message = tokio::spawn(async move { sent(&pod, &held, Note::Close("t1")).await });
    within("the held worker to perform its effect", entered.notified()).await;
    let deadline_worker = worker(db.pool().await, Counter::new("deadline"));
    let fired = tokio::spawn(async move { deadline_worker.run_once().await });
    someone_waits_for_a_lock(&pool).await;

    release.notify_one();
    let (message, fired) = (message.await, fired.await);
    let (message, fired) = (message.unwrap(), fired.unwrap().unwrap());

    assert_eq!(message, Delivery::Handled);
    assert!(matches!(fired, Some(Outcome::Fenced(_))));
    assert_eq!(
        tally(&pool).await.state,
        json!({"Closed": {"total": 0, "by": "message"}})
    );
    assert_eq!(
        notes(&pool).await,
        vec![by("starter", "opened"), by("message", "closed by message")]
    );
    assert!(deadlines(&pool).await.is_empty());
    assert_eq!(outbox(&pool).await.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_for_a_saga_that_never_started_is_dropped() {
    let db = database().await;
    let pool = db.pool().await;

    let delivery = sent(&pool, &Counter::new("a"), Note::Add("nobody", 1)).await;

    assert_eq!(delivery, Delivery::NotStarted);
    assert_eq!(saga(&pool, "tally", "nobody").await, None);
    assert!(notes(&pool).await.is_empty());
    assert!(outbox(&pool).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_for_an_ended_saga_is_dropped_even_one_that_would_start_it() {
    let db = database().await;
    let pool = db.pool().await;
    let counter = Counter::new("a");
    took(&pool, &counter, Note::Open("t1")).await;
    took(&pool, &counter, Note::Close("t1")).await;
    let ended = tally(&pool).await;

    let late = sent(&pool, &counter, Note::Add("t1", 1)).await;
    let again = sent(&pool, &counter, Note::Open("t1")).await;

    assert_eq!((late, again), (Delivery::Ended, Delivery::Ended));
    assert_eq!(tally(&pool).await, ended);
    assert_eq!(notes(&pool).await.len(), 2);
    assert_eq!(outbox(&pool).await.len(), 2);
    assert!(deadlines(&pool).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_worker_leaves_a_saga_in_a_state_it_cannot_read_to_a_newer_worker() {
    let db = database().await;
    let pool = db.pool().await;
    let newer = NewerCounter(Counter::new("new"));
    let old = Counter::new("old");
    took(&pool, &newer, Note::Open("t1")).await;
    took(&pool, &newer, Note::Pause("t1")).await;
    let paused = tally(&pool).await;
    let message_id = Uuid::new_v4();

    let refused = send(&pool, &old, message_id, Note::Add("t1", 5)).await;
    make_due(&pool).await;
    let left = worker(db.pool().await, old).run_once().await.unwrap();

    assert!(matches!(
        refused,
        Err(Error::UnknownState { kind: "tally", ref id, .. }) if id == "t1"
    ));
    assert!(matches!(left, Some(Outcome::Left(_))));
    assert_eq!(tally(&pool).await, paused);
    assert_eq!(deadlines(&pool).await[0].3, 0);
    assert!(!received(&pool, message_id).await);
    assert_eq!(
        notes(&pool).await,
        vec![by("new", "opened"), by("new", "paused")]
    );

    let handled = send(&pool, &newer, message_id, Note::Add("t1", 5)).await;
    make_due(&pool).await;
    let fired = worker(db.pool().await, newer).run_once().await.unwrap();

    assert_eq!(handled.unwrap(), Delivery::Handled);
    assert!(matches!(fired, Some(Outcome::Completed(_))));
    assert_eq!(
        tally(&pool).await.state,
        json!({"Closed": {"total": 5, "by": "deadline"}})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_worker_leaves_sagas_and_deadlines_of_a_kind_it_does_not_know() {
    let db = database().await;
    let pool = db.pool().await;
    let other = Other(Counter::new("other"));
    took(&pool, &other, Note::Open("t1")).await;
    make_due(&pool).await;
    let before = saga(&pool, "other", "t1").await;

    let old = worker(db.pool().await, Counter::new("old"))
        .run_once()
        .await
        .unwrap();

    assert_eq!(old, None);
    assert_eq!(saga(&pool, "other", "t1").await, before);
    assert_eq!(deadlines(&pool).await[0].3, 0);
    assert_eq!(saga(&pool, "tally", "t1").await, None);

    let fired = worker(db.pool().await, other).run_once().await.unwrap();

    assert!(matches!(fired, Some(Outcome::Completed(_))));
    assert!(saga(&pool, "other", "t1").await.unwrap().ended);
}

const MONTH: Duration = Duration::from_secs(30 * 24 * 60 * 60);

async fn ended_days_ago(pool: &PgPool, id: &str, days: i32) {
    sqlx::query("UPDATE outlast_saga SET ended_at = now() - make_interval(days => $1) WHERE id = $2 AND ended_at IS NOT NULL")
        .bind(days)
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
}

async fn received_days_ago(pool: &PgPool, message_id: Uuid, days: i32) {
    sqlx::query("UPDATE outlast_inbox SET received_at = now() - make_interval(days => $1) WHERE message_id = $2")
        .bind(days)
        .bind(message_id)
        .execute(pool)
        .await
        .unwrap();
}

async fn forgotten(pool: &PgPool) -> u64 {
    let mut conn = pool.acquire().await.unwrap();
    forget_ended::<Counter>(&mut conn, MONTH, 100)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forget_ended_deletes_the_instances_that_ended_before_the_age_with_their_messages() {
    let db = database().await;
    let pool = db.pool().await;
    let counter = Counter::new("a");
    let (opened, closed) = (Uuid::new_v4(), Uuid::new_v4());
    assert_eq!(
        send(&pool, &counter, opened, Note::Open("t1"))
            .await
            .unwrap(),
        Delivery::Started
    );
    assert_eq!(
        send(&pool, &counter, closed, Note::Close("t1"))
            .await
            .unwrap(),
        Delivery::Handled
    );
    ended_days_ago(&pool, "t1", 31).await;
    received_days_ago(&pool, opened, 32).await;
    received_days_ago(&pool, closed, 31).await;
    let still_open = Uuid::new_v4();
    assert_eq!(
        send(&pool, &counter, still_open, Note::Open("t2"))
            .await
            .unwrap(),
        Delivery::Started
    );
    took(&pool, &counter, Note::Open("t3")).await;
    took(&pool, &counter, Note::Close("t3")).await;
    ended_days_ago(&pool, "t3", 29).await;

    assert_eq!(forgotten(&pool).await, 3);

    assert_eq!(saga(&pool, "tally", "t1").await, None);
    assert!(!received(&pool, opened).await && !received(&pool, closed).await);
    assert!(!saga(&pool, "tally", "t2").await.unwrap().ended);
    assert!(received(&pool, still_open).await);
    assert!(saga(&pool, "tally", "t3").await.unwrap().ended);
    assert_eq!(forgotten(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn forget_ended_keeps_an_instance_that_still_runs_however_old_it_is() {
    let db = database().await;
    let pool = db.pool().await;
    let counter = Counter::new("a");
    took(&pool, &counter, Note::Open("t1")).await;
    sqlx::query("UPDATE outlast_saga SET started_at = now() - interval '90 days', updated_at = now() - interval '90 days'")
        .execute(&pool)
        .await
        .unwrap();

    assert_eq!(forgotten(&pool).await, 0);

    assert_eq!(
        sent(&pool, &counter, Note::Add("t1", 2)).await,
        Delivery::Handled
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_for_a_forgotten_instance_that_cannot_start_one_changes_nothing() {
    let db = database().await;
    let pool = db.pool().await;
    let counter = Counter::new("a");
    took(&pool, &counter, Note::Open("t1")).await;
    took(&pool, &counter, Note::Close("t1")).await;
    ended_days_ago(&pool, "t1", 31).await;
    let before = notes(&pool).await;

    assert_eq!(forgotten(&pool).await, 1);

    assert_eq!(
        sent(&pool, &counter, Note::Add("t1", 2)).await,
        Delivery::NotStarted
    );
    assert_eq!(saga(&pool, "tally", "t1").await, None);
    assert_eq!(notes(&pool).await, before);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_id_is_one_message_for_every_instance_of_a_kind() {
    let db = database().await;
    let pool = db.pool().await;
    let counter = Counter::new("a");
    let message_id = Uuid::new_v4();

    let first = send(&pool, &counter, message_id, Note::Open("t1")).await;
    let reused = send(&pool, &counter, message_id, Note::Open("t2")).await;
    let other_kind = send(&pool, &Other(counter.clone()), message_id, Note::Open("t2")).await;

    assert_eq!(first.unwrap(), Delivery::Started);
    assert_eq!(reused.unwrap(), Delivery::Duplicate);
    assert_eq!(other_kind.unwrap(), Delivery::Started);
    assert_eq!(saga(&pool, "tally", "t2").await, None);
    assert!(saga(&pool, "other", "t2").await.is_some());
}

#[derive(Clone)]
struct Reminder {
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl Saga for Reminder {
    const KIND: &'static str = "reminder";
    type State = Tally;
    type Message = Note;
    type Effect = String;

    fn id(&self, message: &Note) -> String {
        message.id()
    }

    fn start(&self, message: &Note) -> Option<Step<Tally, String>> {
        Some(opened(Tally::Counting { total: 0 }, &message.id()))
    }

    fn handle(&self, state: Tally, _: &Note) -> Step<Tally, String> {
        Step::end(state)
    }

    fn timeout(&self, state: Tally) -> Step<Tally, String> {
        Step::end(state).effect("reminded".to_owned())
    }

    async fn perform(&self, _: &mut PgConnection, _: String) -> Result<(), BoxError> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_that_reaches_an_instance_after_it_ended_performs_nothing() {
    use outlast::deadline::{Deadline, DeadlineHandler, DeadlineId};

    let db = database().await;
    let pool = db.pool().await;
    let reminder = Reminder {
        calls: Arc::default(),
    };
    took(&pool, &reminder, Note::Open("r1")).await;
    took(&pool, &reminder, Note::Close("r1")).await;
    let calls_before = reminder.calls.load(std::sync::atomic::Ordering::SeqCst);
    let claimed = Deadline {
        id: DeadlineId(Uuid::new_v4()),
        kind: "durably-saga:reminder".to_owned(),
        payload: json!("r1"),
        attempt: 1,
    };

    let mut conn = pool.acquire().await.unwrap();
    let handled = Timeouts::new(reminder.clone())
        .handle(&mut conn, &claimed)
        .await;

    assert!(handled.is_ok(), "{handled:?}");
    assert_eq!(
        reminder.calls.load(std::sync::atomic::Ordering::SeqCst),
        calls_before
    );
    assert!(saga(&pool, "reminder", "r1").await.unwrap().ended);
}

#[tokio::test]
async fn a_message_that_durably_0_1_0_recorded_for_a_saga_is_a_duplicate_and_a_deadline_it_stored_runs()
 {
    let db = database().await;
    let pool = db.pool().await;
    let seen = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO outlast_inbox (consumer, message_id) VALUES ('durably-saga:tally', $1)",
    )
    .bind(seen)
    .execute(&pool)
    .await
    .unwrap();

    let delivery = send(&pool, &Counter::new("a"), seen, Note::Open("t1"))
        .await
        .unwrap();

    assert_eq!(delivery, Delivery::Duplicate);
    assert_eq!(
        saga(&pool, "tally", "t1").await.map(|row| row.version),
        None
    );

    took(&pool, &Counter::new("a"), Note::Open("t2")).await;
    sqlx::query("UPDATE outlast_deadline SET kind = 'durably-saga:tally'")
        .execute(&pool)
        .await
        .unwrap();
    make_due(&pool).await;
    let ran = worker(pool.clone(), Counter::new("b"))
        .run_once()
        .await
        .unwrap();

    assert!(ran.is_some(), "the deadline of 0.1.0 was not run");
    assert!(saga(&pool, "tally", "t2").await.unwrap().ended);
}

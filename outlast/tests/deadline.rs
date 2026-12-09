use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast::deadline::{
    Backoff, BoxError, Deadline, DeadlineHandler, DeadlineId, DeadlineWorker, FailedDeadline,
    LateDeadline, Leave, MIGRATIONS, Outcome, Overdue, WorkerConfig, cancel, failed, late, overdue,
    run_again, schedule,
};
use outlast_testkit::{Postgres, eventually, within};
use sqlx::{PgConnection, PgPool};
use tokio::sync::Notify;
use tokio::task::JoinSet;

const EFFECT: &str = "CREATE TABLE effect (deadline_id uuid NOT NULL, worker text NOT NULL, attempt integer NOT NULL)";

async fn database() -> Postgres {
    Postgres::start(&[MIGRATIONS[0], MIGRATIONS[1], EFFECT]).await
}

#[derive(Clone)]
struct Probe {
    label: &'static str,
    kinds: Vec<String>,
    calls: Arc<AtomicUsize>,
    attempts: Arc<Mutex<Vec<u32>>>,
    entered: Arc<Notify>,
    release: Option<Arc<Notify>>,
    fail: bool,
    leave: bool,
    panics: Arc<AtomicUsize>,
}

impl Probe {
    fn new(label: &'static str) -> Probe {
        Probe {
            label,
            kinds: vec!["reminder".to_owned()],
            calls: Arc::default(),
            attempts: Arc::default(),
            entered: Arc::default(),
            release: None,
            fail: false,
            leave: false,
            panics: Arc::default(),
        }
    }

    fn panicking(self, times: usize) -> Probe {
        self.panics.store(times, Ordering::SeqCst);
        self
    }

    fn leaving(mut self) -> Probe {
        self.leave = true;
        self
    }

    fn held_until(mut self, release: &Arc<Notify>) -> Probe {
        self.release = Some(release.clone());
        self
    }

    fn failing(mut self) -> Probe {
        self.fail = true;
        self
    }

    fn knowing(mut self, kinds: &[&str]) -> Probe {
        self.kinds = kinds.iter().map(|k| (*k).to_owned()).collect();
        self
    }
}

impl DeadlineHandler for Probe {
    fn kinds(&self) -> Vec<String> {
        self.kinds.clone()
    }

    async fn handle(&self, conn: &mut PgConnection, deadline: &Deadline) -> Result<(), BoxError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.attempts.lock().unwrap().push(deadline.attempt);
        sqlx::query("INSERT INTO effect (deadline_id, worker, attempt) VALUES ($1, $2, $3)")
            .bind(deadline.id.0)
            .bind(self.label)
            .bind(i32::try_from(deadline.attempt)?)
            .execute(&mut *conn)
            .await?;
        self.entered.notify_one();
        if let Some(release) = &self.release {
            release.notified().await;
        }
        let panics = self
            .panics
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        assert!(!panics, "the handler panicked");
        if self.fail {
            return Err("the handler refused".into());
        }
        if self.leave {
            return Err(Box::new(Leave));
        }
        Ok(())
    }
}

fn config(lease: Duration) -> WorkerConfig {
    WorkerConfig {
        lease,
        poll_interval: Duration::from_millis(20),
        max_attempts: 4,
        backoff: Backoff {
            first: Duration::from_secs(10),
            max: Duration::from_secs(60),
        },
    }
}

async fn effects(pool: &PgPool) -> Vec<(String, i32)> {
    sqlx::query_as("SELECT worker, attempt FROM effect ORDER BY attempt, worker")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn make_due(pool: &PgPool) {
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '1 minute'")
        .execute(pool)
        .await
        .unwrap();
}

async fn seconds_until_due(pool: &PgPool, id: DeadlineId) -> f64 {
    sqlx::query_scalar(
        "SELECT EXTRACT(EPOCH FROM due_at - now())::float8 FROM outlast_deadline WHERE id = $1",
    )
    .bind(id.0)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn end_leases(pool: &PgPool) {
    sqlx::query("UPDATE outlast_deadline SET lease_until = now() - interval '1 minute' WHERE lease_until IS NOT NULL")
        .execute(pool)
        .await
        .unwrap();
}

async fn takes_over<H: DeadlineHandler>(worker: &DeadlineWorker<H>) -> Outcome {
    eventually("another worker to take the deadline over", || async {
        worker.run_once().await.unwrap()
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_racing_for_the_same_due_deadlines_run_each_one_once() {
    let db = database().await;
    let pool = db.pool().await;
    for n in 0..60 {
        schedule(&pool, "reminder", &n, Duration::ZERO)
            .await
            .unwrap();
    }
    make_due(&pool).await;
    let probe = Probe::new("any");
    let mut workers = JoinSet::new();
    for _ in 0..6 {
        let worker = DeadlineWorker::new(
            db.pool().await,
            probe.clone(),
            config(Duration::from_secs(30)),
        );
        workers.spawn(async move {
            let mut outcomes = Vec::new();
            while let Some(outcome) = worker.run_once().await.unwrap() {
                outcomes.push(outcome);
            }
            outcomes
        });
    }

    let mut joined = Vec::new();
    while let Some(ran) = workers.join_next().await {
        joined.push(ran);
    }
    let outcomes: Vec<Outcome> = joined.into_iter().flat_map(Result::unwrap).collect();

    assert_eq!(outcomes.len(), 60);
    assert!(outcomes.iter().all(|o| matches!(o, Outcome::Completed(_))));
    assert_eq!(probe.calls.load(Ordering::SeqCst), 60);
    let distinct: i64 = sqlx::query_scalar("SELECT count(DISTINCT deadline_id) FROM effect")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(distinct, 60);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_whose_worker_died_while_running_it_is_taken_over_after_the_lease() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let never = Arc::new(Notify::new());
    let dying = Probe::new("dying").held_until(&never);
    let entered = dying.entered.clone();
    let lease = Duration::from_secs(60);
    let worker_a = DeadlineWorker::new(db.pool().await, dying, config(lease));
    let worker_b = DeadlineWorker::new(db.pool().await, Probe::new("heir"), config(lease));
    let running = tokio::spawn(async move { worker_a.run_once().await });
    within("the worker to enter the handler", entered.notified()).await;
    running.abort();
    assert!(running.await.unwrap_err().is_cancelled());

    let before_the_lease_ends = worker_b.run_once().await.unwrap();
    assert_eq!(before_the_lease_ends, None);
    end_leases(&pool).await;
    let outcome = worker_b.run_once().await.unwrap();

    assert_eq!(outcome, Some(Outcome::Completed(id)));
    assert_eq!(effects(&pool).await, vec![("heir".to_owned(), 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_that_finishes_after_its_lease_was_taken_over_is_rejected_and_rolled_back() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let release_a = Arc::new(Notify::new());
    let release_b = Arc::new(Notify::new());
    let slow = Probe::new("slow").held_until(&release_a);
    let heir = Probe::new("heir").held_until(&release_b);
    let (entered_a, entered_b) = (slow.entered.clone(), heir.entered.clone());
    let lease = Duration::from_secs(60);
    let worker_a = DeadlineWorker::new(db.pool().await, slow, config(lease));
    let worker_b = DeadlineWorker::new(db.pool().await, heir, config(lease));
    let running_a = tokio::spawn(async move { worker_a.run_once().await });
    within(
        "the first worker to enter the handler",
        entered_a.notified(),
    )
    .await;
    end_leases(&pool).await;
    let running_b = tokio::spawn(async move { worker_b.run_once().await });
    within("the heir to enter the handler", entered_b.notified()).await;

    release_a.notify_one();
    let late = running_a.await;
    let held_by_the_heir: Result<bool, _> =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM outlast_deadline WHERE id = $1)")
            .bind(id.0)
            .fetch_one(&pool)
            .await;
    release_b.notify_one();
    let heir_outcome = running_b.await;

    assert_eq!(late.unwrap().unwrap(), Some(Outcome::Fenced(id)));
    assert!(held_by_the_heir.unwrap());
    assert_eq!(heir_outcome.unwrap().unwrap(), Some(Outcome::Completed(id)));
    assert_eq!(effects(&pool).await, vec![("heir".to_owned(), 2)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_runs_after_every_process_restarted() {
    let db = database().await;
    let pool = db.pool().await;
    let first_process = db.pool().await;
    let first_worker = DeadlineWorker::new(
        first_process.clone(),
        Probe::new("first"),
        config(Duration::from_secs(30)),
    );
    let running = tokio::spawn(async move { first_worker.run(std::future::pending()).await });
    schedule(&first_process, "reminder", "now", Duration::ZERO)
        .await
        .unwrap();
    let later = schedule(&first_process, "reminder", "later", Duration::from_secs(60))
        .await
        .unwrap();
    eventually("the first process to run the due deadline", || async {
        (!effects(&pool).await.is_empty()).then_some(())
    })
    .await;
    running.abort();
    let _ = running.await;
    first_process.close().await;

    make_due(&pool).await;
    let second_process = db.pool().await;
    let second_worker = DeadlineWorker::new(
        second_process,
        Probe::new("second"),
        config(Duration::from_secs(30)),
    );
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        second_worker
            .run(async {
                let _ = stopped.await;
            })
            .await
    });
    eventually("the second process to run the later deadline", || async {
        (effects(&pool).await.len() == 2).then_some(())
    })
    .await;
    let stopped = stop.send(());
    let ran = running.await;
    stopped.unwrap();
    ran.unwrap();

    assert_eq!(
        effects(&pool).await,
        vec![("first".to_owned(), 1), ("second".to_owned(), 1)]
    );
    assert!(!cancel(&pool, later).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_deadline_never_runs() {
    let db = database().await;
    let pool = db.pool().await;
    let probe = Probe::new("worker");
    let worker = DeadlineWorker::new(pool.clone(), probe.clone(), config(Duration::from_secs(30)));
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;

    let cancelled = cancel(&pool, id).await.unwrap();
    let outcome = worker.run_once().await.unwrap();

    assert!(cancelled);
    assert_eq!(outcome, None);
    assert_eq!(probe.calls.load(Ordering::SeqCst), 0);
    assert!(!cancel(&pool, id).await.unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduling_and_cancelling_commit_and_roll_back_with_the_callers_transaction() {
    let db = database().await;
    let pool = db.pool().await;
    let worker = DeadlineWorker::new(
        pool.clone(),
        Probe::new("worker"),
        config(Duration::from_secs(30)),
    );

    let mut tx = pool.begin().await.unwrap();
    schedule(&mut *tx, "reminder", "rolled back", Duration::ZERO)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(worker.run_once().await.unwrap(), None);

    let mut tx = pool.begin().await.unwrap();
    let kept = schedule(&mut *tx, "reminder", "kept", Duration::ZERO)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    make_due(&pool).await;
    let mut tx = pool.begin().await.unwrap();
    assert!(cancel(&mut *tx, kept).await.unwrap());
    tx.rollback().await.unwrap();
    assert_eq!(
        worker.run_once().await.unwrap(),
        Some(Outcome::Completed(kept))
    );

    let mut tx = pool.begin().await.unwrap();
    let dropped = schedule(&mut *tx, "reminder", "cancelled", Duration::ZERO)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(cancel(&mut *tx, dropped).await.unwrap());
    tx.commit().await.unwrap();
    assert_eq!(worker.run_once().await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_cancelled_while_its_handler_runs_leaves_no_effect() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let release = Arc::new(Notify::new());
    let held = Probe::new("held").held_until(&release);
    let entered = held.entered.clone();
    let worker = DeadlineWorker::new(db.pool().await, held, config(Duration::from_secs(30)));
    let running = tokio::spawn(async move { worker.run_once().await });
    within("the worker to enter the handler", entered.notified()).await;

    let cancelled = cancel(&pool, id).await;
    release.notify_one();
    let outcome = running.await;

    assert!(cancelled.unwrap());
    assert_eq!(outcome.unwrap().unwrap(), Some(Outcome::Fenced(id)));
    assert!(effects(&pool).await.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_deadline_is_retried_with_growing_delays_across_restarts_until_it_is_failed() {
    let db = database().await;
    let pool = db.pool().await;
    let probe = Probe::new("worker").failing();
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let mut worker = DeadlineWorker::new(
        db.pool().await,
        probe.clone(),
        config(Duration::from_secs(30)),
    );

    for (attempt, delay) in [(1, 10.0), (2, 20.0), (3, 40.0)] {
        let outcome = worker.run_once().await.unwrap();
        let waits = seconds_until_due(&pool, id).await;
        let early = worker.run_once().await.unwrap();

        assert_eq!(
            outcome,
            Some(Outcome::Retrying {
                id,
                attempt,
                retry_in: Duration::from_secs_f64(delay)
            })
        );
        assert!(
            waits > delay - 5.0 && waits <= delay,
            "attempt {attempt} waits {waits}s"
        );
        assert_eq!(early, None);
        make_due(&pool).await;
        if attempt == 2 {
            worker = DeadlineWorker::new(
                db.pool().await,
                probe.clone(),
                config(Duration::from_secs(30)),
            );
        }
    }
    let last = worker.run_once().await.unwrap();
    make_due(&pool).await;
    let after_failing = worker.run_once().await.unwrap();

    assert_eq!(last, Some(Outcome::Failed(id)));
    assert_eq!(after_failing, None);
    assert_eq!(*probe.attempts.lock().unwrap(), vec![1, 2, 3, 4]);
    assert_eq!(
        failed(&pool).await.unwrap(),
        vec![FailedDeadline {
            id,
            kind: "reminder".to_owned(),
            payload: serde_json::json!("pay"),
            attempts: 4,
            last_error: Some("the handler refused".to_owned()),
        }]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_whose_last_attempt_died_is_failed_without_running_again() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let lease = Duration::from_millis(300);
    let short = WorkerConfig {
        max_attempts: 1,
        ..config(lease)
    };
    let never = Arc::new(Notify::new());
    let dying = Probe::new("dying").held_until(&never);
    let entered = dying.entered.clone();
    let worker_a = DeadlineWorker::new(db.pool().await, dying, short);
    let heir = Probe::new("heir");
    let worker_b = DeadlineWorker::new(db.pool().await, heir.clone(), short);
    let running = tokio::spawn(async move { worker_a.run_once().await });
    within("the worker to enter the handler", entered.notified()).await;
    running.abort();
    let _ = running.await;

    let outcome = takes_over(&worker_b).await;

    assert_eq!(outcome, Outcome::Failed(id));
    assert_eq!(heir.calls.load(Ordering::SeqCst), 0);
    let failed = failed(&pool).await.unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].attempts, 1);
    assert_eq!(
        failed[0].last_error.as_deref(),
        Some("the lease of the last attempt ended")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_is_due_by_the_database_clock() {
    let db = database().await;
    let pool = db.pool().await;
    let worker = DeadlineWorker::new(
        pool.clone(),
        Probe::new("worker"),
        config(Duration::from_secs(30)),
    );

    let mut tx = pool.begin().await.unwrap();
    let id = schedule(&mut *tx, "reminder", "pay", Duration::from_secs(90))
        .await
        .unwrap();
    let due_by_the_database: bool = sqlx::query_scalar(
        "SELECT due_at = now() + interval '90 seconds' FROM outlast_deadline WHERE id = $1",
    )
    .bind(id.0)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let before = worker.run_once().await.unwrap();
    make_due(&pool).await;
    let after = worker.run_once().await.unwrap();

    assert!(due_by_the_database);
    assert_eq!(before, None);
    assert_eq!(after, Some(Outcome::Completed(id)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_leaves_deadlines_of_unknown_kinds_to_a_newer_worker() {
    let db = database().await;
    let pool = db.pool().await;
    let newer = schedule(&pool, "upgrade", "pay", Duration::ZERO)
        .await
        .unwrap();
    let known = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let old = DeadlineWorker::new(
        db.pool().await,
        Probe::new("old"),
        config(Duration::from_secs(30)),
    );
    let new = DeadlineWorker::new(
        db.pool().await,
        Probe::new("new").knowing(&["reminder", "upgrade"]),
        config(Duration::from_secs(30)),
    );

    let old_first = old.run_once().await.unwrap();
    let old_second = old.run_once().await.unwrap();
    let untouched: (i32, bool) =
        sqlx::query_as("SELECT attempts, lease_token IS NULL FROM outlast_deadline WHERE id = $1")
            .bind(newer.0)
            .fetch_one(&pool)
            .await
            .unwrap();
    let new_first = new.run_once().await.unwrap();

    assert_eq!(old_first, Some(Outcome::Completed(known)));
    assert_eq!(old_second, None);
    assert_eq!(untouched, (0, true));
    assert_eq!(new_first, Some(Outcome::Completed(newer)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_its_handler_leaves_waits_for_another_worker_without_using_an_attempt() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let old = DeadlineWorker::new(
        db.pool().await,
        Probe::new("old").leaving(),
        config(Duration::from_secs(30)),
    );
    let new = DeadlineWorker::new(
        db.pool().await,
        Probe::new("new"),
        config(Duration::from_secs(30)),
    );

    let left = old.run_once().await.unwrap();
    let waits = seconds_until_due(&pool, id).await;
    let untouched: (i32, bool, Option<String>) = sqlx::query_as(
        "SELECT attempts, lease_token IS NULL, last_error FROM outlast_deadline WHERE id = $1",
    )
    .bind(id.0)
    .fetch_one(&pool)
    .await
    .unwrap();
    let early = new.run_once().await.unwrap();
    make_due(&pool).await;
    let taken = new.run_once().await.unwrap();

    assert_eq!(left, Some(Outcome::Left(id)));
    assert!(waits > 5.0 && waits <= 10.0, "waits {waits}s");
    assert_eq!(untouched, (0, true, None));
    assert_eq!(early, None);
    assert_eq!(taken, Some(Outcome::Completed(id)));
    assert_eq!(effects(&pool).await, vec![("new".to_owned(), 1)]);
    assert!(failed(&pool).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overdue_counts_the_failed_deadlines_and_measures_the_oldest_that_is_due() {
    let db = database().await;
    let pool = db.pool().await;
    let nothing = overdue(&pool).await.unwrap();
    let failing = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    make_due(&pool).await;
    let once = WorkerConfig {
        max_attempts: 1,
        ..config(Duration::from_secs(30))
    };
    let worker = DeadlineWorker::new(db.pool().await, Probe::new("worker").failing(), once);
    let failed = worker.run_once().await.unwrap();
    schedule(&pool, "reminder", "later", Duration::from_secs(3600))
        .await
        .unwrap();
    let late = schedule(&pool, "other", "late", Duration::ZERO)
        .await
        .unwrap();
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '90 seconds' WHERE id = $1")
        .bind(late.0)
        .execute(&pool)
        .await
        .unwrap();

    let found = overdue(&pool).await.unwrap();

    assert_eq!(
        nothing,
        Overdue {
            failed: 0,
            oldest: None
        }
    );
    assert_eq!(failed, Some(Outcome::Failed(failing)), "{failed:?}");
    assert_eq!(found.failed, 1);
    let oldest = found.oldest.unwrap();
    assert!(
        oldest >= Duration::from_secs(90) && oldest < Duration::from_secs(120),
        "{oldest:?}"
    );
}

async fn first_due_ago(pool: &PgPool, id: DeadlineId, seconds: f64) {
    sqlx::query(
        "UPDATE outlast_deadline SET due_at = now() - make_interval(secs => $2), \
                first_due_at = now() - make_interval(secs => $2) WHERE id = $1",
    )
    .bind(id.0)
    .bind(seconds)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_that_keeps_failing_is_overdue_since_it_was_first_due_however_often_it_is_retried()
 {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    first_due_ago(&pool, id, 90.0).await;
    let worker = DeadlineWorker::new(
        db.pool().await,
        Probe::new("worker").failing(),
        config(Duration::from_secs(30)),
    );

    let retried = worker.run_once().await.unwrap();
    let waits = seconds_until_due(&pool, id).await;
    let found = overdue(&pool).await.unwrap();

    assert!(
        matches!(retried, Some(Outcome::Retrying { .. })),
        "{retried:?}"
    );
    assert!(waits > 0.0, "{waits}");
    assert_eq!(found.failed, 0);
    let oldest = found.oldest.unwrap();
    assert!(
        oldest >= Duration::from_secs(90) && oldest < Duration::from_secs(120),
        "{oldest:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deadline_written_before_its_first_due_time_was_kept_is_overdue_since_its_due_time() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE outlast_deadline SET first_due_at = NULL, due_at = now() - interval '90 seconds' \
         WHERE id = $1",
    )
    .bind(id.0)
    .execute(&pool)
    .await
    .unwrap();

    let oldest = overdue(&pool).await.unwrap().oldest.unwrap();
    let listed = late(&pool, Duration::from_secs(60), 10).await.unwrap();

    assert!(
        oldest >= Duration::from_secs(90) && oldest < Duration::from_secs(120),
        "{oldest:?}"
    );
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_lists_the_deadlines_first_due_longer_ago_than_an_age_oldest_first_and_no_more_than_the_limit()
 {
    let db = database().await;
    let pool = db.pool().await;
    let mut ids = Vec::new();
    for (payload, seconds) in [("young", 30.0), ("old", 200.0), ("older", 300.0)] {
        let id = schedule(&pool, "reminder", payload, Duration::ZERO)
            .await
            .unwrap();
        first_due_ago(&pool, id, seconds).await;
        ids.push(id);
    }
    schedule(&pool, "reminder", "later", Duration::from_secs(3600))
        .await
        .unwrap();
    let failing = schedule(&pool, "other", "failing", Duration::ZERO)
        .await
        .unwrap();
    first_due_ago(&pool, failing, 400.0).await;
    let once = WorkerConfig {
        max_attempts: 1,
        ..config(Duration::from_secs(30))
    };
    let probe = Probe::new("worker").failing();
    let gives_up = DeadlineWorker::new(db.pool().await, probe.clone().knowing(&["other"]), once);
    let retries = DeadlineWorker::new(db.pool().await, probe, config(Duration::from_secs(30)));
    let failed = gives_up.run_once().await.unwrap();
    let retried = retries.run_once().await.unwrap();

    let listed = late(&pool, Duration::from_secs(60), 10).await.unwrap();
    let two = late(&pool, Duration::from_secs(60), 2).await.unwrap();

    assert_eq!(failed, Some(Outcome::Failed(failing)), "{failed:?}");
    assert!(
        matches!(retried, Some(Outcome::Retrying { id, .. }) if id == ids[2]),
        "{retried:?}"
    );
    let waited: Vec<Duration> = listed.iter().map(|deadline| deadline.late).collect();
    assert!(
        waited[0] >= Duration::from_secs(400)
            && waited[1] >= Duration::from_secs(300)
            && waited[1] < Duration::from_secs(330)
            && waited[2] >= Duration::from_secs(200),
        "{waited:?}"
    );
    assert_eq!(
        listed
            .into_iter()
            .map(|deadline| LateDeadline {
                late: Duration::ZERO,
                ..deadline
            })
            .collect::<Vec<_>>(),
        vec![
            LateDeadline {
                id: failing,
                kind: "other".to_owned(),
                payload: serde_json::json!("failing"),
                attempts: 1,
                last_error: Some("the handler refused".to_owned()),
                late: Duration::ZERO,
                failed: true,
            },
            LateDeadline {
                id: ids[2],
                kind: "reminder".to_owned(),
                payload: serde_json::json!("older"),
                attempts: 1,
                last_error: Some("the handler refused".to_owned()),
                late: Duration::ZERO,
                failed: false,
            },
            LateDeadline {
                id: ids[1],
                kind: "reminder".to_owned(),
                payload: serde_json::json!("old"),
                attempts: 0,
                last_error: None,
                late: Duration::ZERO,
                failed: false,
            },
        ]
    );
    assert_eq!(
        two.iter().map(|deadline| deadline.id).collect::<Vec<_>>(),
        vec![failing, ids[2]]
    );
}

async fn retry_of(pool: &PgPool, id: DeadlineId) -> Option<(i32, bool, f64, Option<String>)> {
    sqlx::query_as(
        "SELECT attempts, lease_token IS NULL AND lease_until IS NULL, \
                extract(epoch FROM due_at - now())::float8, last_error \
         FROM outlast_deadline WHERE id = $1 AND last_error IS NOT NULL",
    )
    .bind(id.0)
    .fetch_optional(pool)
    .await
    .unwrap()
}

async fn effects_by_deadline(pool: &PgPool) -> Vec<(uuid::Uuid, i32)> {
    sqlx::query_as("SELECT deadline_id, attempt FROM effect ORDER BY attempt")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_handler_that_panics_is_retried_like_one_that_failed_and_the_worker_goes_on() {
    let db = database().await;
    let pool = db.pool().await;
    let worker = DeadlineWorker::new(
        db.pool().await,
        Probe::new("worker").panicking(1),
        config(Duration::from_secs(3600)),
    );
    let panics = worker.panics();
    let first = schedule(&pool, "reminder", "first", Duration::ZERO)
        .await
        .unwrap();
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '1 minute'")
        .execute(&pool)
        .await
        .unwrap();
    let next = schedule(&pool, "reminder", "next", Duration::ZERO)
        .await
        .unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = tokio::spawn(async move {
        worker
            .run(async {
                let _ = stopped.await;
            })
            .await
    });

    eventually("the worker to run the next deadline", || async {
        (effects_by_deadline(&pool).await == [(next.0, 1)]).then_some(())
    })
    .await;
    let (attempts, released, retry_in, error) =
        eventually("the retry of the deadline to be stored", || async {
            retry_of(&pool, first).await
        })
        .await;
    make_due(&pool).await;
    eventually("the worker to run the deadline of the panic", || async {
        (effects_by_deadline(&pool).await.len() == 2).then_some(())
    })
    .await;
    let stopped = stop.send(());
    let ran = running.await;

    stopped.unwrap();
    ran.unwrap();
    assert_eq!(attempts, 1);
    assert!(released, "the lease was kept");
    assert!((8.0..=10.0).contains(&retry_in), "retry in {retry_in}");
    assert_eq!(error.as_deref(), Some("panicked: the handler panicked"));
    assert_eq!(panics.count(), 1);
    assert_eq!(
        effects_by_deadline(&pool).await,
        vec![(next.0, 1), (first.0, 2)]
    );
    assert!(failed(&pool).await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_deadline_that_is_run_again_is_due_at_once_with_all_its_attempts() {
    let db = database().await;
    let pool = db.pool().await;
    let id = schedule(&pool, "reminder", "pay", Duration::ZERO)
        .await
        .unwrap();
    let waiting = schedule(&pool, "reminder", "later", Duration::from_secs(3600))
        .await
        .unwrap();
    let twice = WorkerConfig {
        max_attempts: 2,
        ..config(Duration::from_secs(30))
    };
    let refusing = DeadlineWorker::new(pool.clone(), Probe::new("refusing").failing(), twice);
    assert!(matches!(
        refusing.run_once().await.unwrap(),
        Some(Outcome::Retrying { .. })
    ));
    make_due_now(&pool, id).await;
    assert_eq!(
        refusing.run_once().await.unwrap(),
        Some(Outcome::Failed(id))
    );
    let stays_failed = refusing.run_once().await.unwrap();
    let late_however_young = late(&pool, Duration::from_secs(3600), 10).await.unwrap();

    let ran_again = run_again(&pool, id).await.unwrap();
    let a_second_time = run_again(&pool, id).await.unwrap();
    let one_that_did_not_fail = run_again(&pool, waiting).await.unwrap();
    let one_that_is_gone = run_again(&pool, DeadlineId(uuid::Uuid::new_v4()))
        .await
        .unwrap();
    let listed = failed(&pool).await.unwrap();
    let first = refusing.run_once().await.unwrap();
    let healthy = Probe::new("healthy");
    make_due_now(&pool, id).await;
    let second = DeadlineWorker::new(pool.clone(), healthy.clone(), twice)
        .run_once()
        .await
        .unwrap();

    assert_eq!(stays_failed, None);
    assert_eq!(late_however_young.len(), 1);
    assert_eq!(late_however_young[0].id, id);
    assert!(late_however_young[0].failed);
    assert!(ran_again);
    assert!(!a_second_time);
    assert!(!one_that_did_not_fail);
    assert!(!one_that_is_gone);
    assert!(listed.is_empty());
    assert!(
        matches!(first, Some(Outcome::Retrying { id: retried, attempt: 1, .. }) if retried == id),
        "{first:?}"
    );
    assert_eq!(second, Some(Outcome::Completed(id)));
    assert_eq!(*healthy.attempts.lock().unwrap(), vec![2]);
}

async fn make_due_now(pool: &PgPool, id: DeadlineId) {
    sqlx::query("UPDATE outlast_deadline SET due_at = now() - interval '1 second' WHERE id = $1")
        .bind(id.0)
        .execute(pool)
        .await
        .unwrap();
}

use std::sync::{Arc, Mutex};
use std::time::Duration;

use outlast::outbox::failpoints::{
    AFTER_DELETE, AFTER_RETRY, AFTER_SEND, BEFORE_CLAIM, BEFORE_RETRY, BEFORE_SEND,
    FailPointRegistry,
};
use outlast::outbox::{
    Backoff, BoxError, Dispatcher, DispatcherConfig, MIGRATIONS, Message, Outcome, Transport,
    publish,
};
use outlast_testkit::{Postgres, eventually};
use sqlx::PgPool;

#[derive(Clone, Default)]
struct Wire {
    sent: Arc<Mutex<Vec<String>>>,
    refusals: Arc<Mutex<u32>>,
}

impl Wire {
    fn refusing_once() -> Wire {
        let wire = Wire::default();
        *wire.refusals.lock().unwrap() = 1;
        wire
    }

    fn sent(&self) -> Vec<String> {
        self.sent.lock().unwrap().clone()
    }
}

impl Transport for Wire {
    fn kinds(&self) -> Vec<String> {
        vec!["note".to_owned()]
    }

    async fn send(&self, message: &Message) -> Result<(), BoxError> {
        let mut refusals = self.refusals.lock().unwrap();
        if *refusals > 0 {
            *refusals -= 1;
            return Err("the broker refused".into());
        }
        self.sent.lock().unwrap().push(message.payload()?);
        Ok(())
    }
}

fn dispatcher(pool: PgPool, wire: &Wire) -> Dispatcher<Wire> {
    Dispatcher::new(
        pool,
        wire.clone(),
        DispatcherConfig {
            lease: Duration::from_secs(60),
            poll_interval: Duration::from_millis(20),
            backoff: Backoff {
                first: Duration::from_secs(10),
                max: Duration::from_secs(60),
            },
            concurrency: 1,
        },
    )
}

async fn dies_at(db: &Postgres, wire: &Wire, point: &str) {
    let registry = Arc::new(FailPointRegistry::new());
    fail_parallel::cfg(registry.clone(), point, "panic").unwrap();
    let dying = dispatcher(db.pool().await, wire).with_failpoints(registry);
    let died = tokio::spawn(async move { dying.run_once().await }).await;
    assert!(
        died.is_err_and(|death| death.is_panic()),
        "the dispatcher did not die at {point}"
    );
}

async fn another_process_sends_what_is_left(db: &Postgres, wire: &Wire) -> Vec<Outcome> {
    let pool = db.pool().await;
    sqlx::query(
        "UPDATE outlast_outbox SET available_at = now() - interval '1 minute', \
             lease_until = now() - interval '1 minute'",
    )
    .execute(&pool)
    .await
    .unwrap();
    let heir = dispatcher(pool, wire);
    let mut outcomes = Vec::new();
    while let Some(outcome) = heir.run_once().await.unwrap() {
        outcomes.push(outcome);
    }
    outcomes
}

async fn messages(pool: &PgPool) -> Vec<(String, i32, bool)> {
    sqlx::query_as(
        "SELECT payload #>> '{}', attempts, COALESCE(lease_until > now(), false) \
         FROM outlast_outbox ORDER BY id",
    )
    .fetch_all(pool)
    .await
    .unwrap()
}

fn charged(attempts: i32, leased: bool) -> Vec<(String, i32, bool)> {
    vec![("charged".to_owned(), attempts, leased)]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_whose_dispatcher_dies_at_any_point_of_a_send_is_never_lost_and_is_sent_at_most_twice()
 {
    let db = Postgres::start(MIGRATIONS).await;
    let pool = db.pool().await;
    let points = [
        (BEFORE_CLAIM, charged(0, false), 1),
        (BEFORE_SEND, charged(1, true), 1),
        (AFTER_SEND, charged(1, true), 2),
        (AFTER_DELETE, vec![], 1),
    ];
    for (point, left_by_the_dead, sends) in points {
        let wire = Wire::default();
        let id = publish(&pool, "wallet-1", "note", "charged").await.unwrap();

        dies_at(&db, &wire, point).await;
        let left = messages(&pool).await;
        let outcomes = another_process_sends_what_is_left(&db, &wire).await;

        assert_eq!(left, left_by_the_dead, "{point}");
        assert_eq!(wire.sent(), vec!["charged"; sends], "{point}");
        if point == AFTER_DELETE {
            assert!(outcomes.is_empty(), "{point}: {outcomes:?}");
        } else {
            assert_eq!(outcomes, vec![Outcome::Delivered(id)], "{point}");
        }
        assert!(messages(&pool).await.is_empty(), "{point}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_whose_dispatcher_dies_around_storing_a_retry_is_never_lost_and_is_sent_once() {
    let db = Postgres::start(MIGRATIONS).await;
    let pool = db.pool().await;
    for (point, leased) in [(BEFORE_RETRY, true), (AFTER_RETRY, false)] {
        let wire = Wire::refusing_once();
        let id = publish(&pool, "wallet-1", "note", "charged").await.unwrap();

        dies_at(&db, &wire, point).await;
        let left = messages(&pool).await;
        let outcomes = another_process_sends_what_is_left(&db, &wire).await;

        assert_eq!(left, charged(1, leased), "{point}");
        assert_eq!(outcomes, vec![Outcome::Delivered(id)], "{point}");
        assert_eq!(wire.sent(), vec!["charged"], "{point}");
        assert!(messages(&pool).await.is_empty(), "{point}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_dispatcher_that_panics_outside_its_transport_goes_on_and_the_message_waits_for_its_lease()
 {
    let db = Postgres::start(MIGRATIONS).await;
    let pool = db.pool().await;
    let wire = Wire::default();
    let registry = Arc::new(FailPointRegistry::new());
    fail_parallel::cfg(registry.clone(), BEFORE_SEND, "1*panic").unwrap();
    let running = dispatcher(db.pool().await, &wire).with_failpoints(registry);
    let panics = running.panics();
    publish(&pool, "wallet-1", "note", "charged").await.unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let ran = tokio::spawn(async move {
        running
            .run(async {
                let _ = stopped.await;
            })
            .await
    });

    eventually("the dispatcher to outlive the panic", || async {
        (panics.count() == 1).then_some(())
    })
    .await;
    let left = messages(&pool).await;
    let sent_while_leased = wire.sent();
    sqlx::query("UPDATE outlast_outbox SET lease_until = now() - interval '1 minute'")
        .execute(&pool)
        .await
        .unwrap();
    eventually(
        "the dispatcher to send the message after the lease",
        || async { messages(&pool).await.is_empty().then_some(()) },
    )
    .await;
    let stopped = stop.send(());
    let ended = ran.await;

    stopped.unwrap();
    ended.unwrap();
    assert_eq!(left, charged(1, true));
    assert!(sent_while_leased.is_empty(), "{sent_while_leased:?}");
    assert_eq!(wire.sent(), vec!["charged"]);
    assert_eq!(panics.count(), 1);
}

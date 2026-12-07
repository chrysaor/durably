use std::time::Duration;

use durably::inbox::{MIGRATIONS, Receipt, forget, receive};
use durably_testkit::{Postgres, eventually, within};
use sqlx::PgPool;
use uuid::Uuid;

const HANDLED: &str = "CREATE TABLE handled (message_id uuid NOT NULL)";

async fn database() -> Postgres {
    Postgres::start(&[MIGRATIONS[0], HANDLED]).await
}

async fn handle_once(pool: &PgPool, message_id: Uuid) -> Receipt {
    let mut tx = pool.begin().await.unwrap();
    let receipt = receive(&mut *tx, "wallet-projection", message_id)
        .await
        .unwrap();
    if receipt == Receipt::First {
        sqlx::query("INSERT INTO handled (message_id) VALUES ($1)")
            .bind(message_id)
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    receipt
}

async fn handled(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM handled")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn someone_waits_for_a_row_lock(pool: &PgPool) {
    eventually("the repeat to wait for the first transaction", || async {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'transactionid' AND NOT granted)",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        waiting.then_some(())
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_received_a_second_time_is_already_processed() {
    let db = database().await;
    let pool = db.pool().await;
    let message_id = Uuid::new_v4();

    let first = handle_once(&pool, message_id).await;
    let second = handle_once(&pool, message_id).await;
    let other_consumer = receive(&pool, "ledger", message_id).await.unwrap();

    assert_eq!(first, Receipt::First);
    assert_eq!(second, Receipt::AlreadyProcessed);
    assert_eq!(other_consumer, Receipt::First);
    assert_eq!(handled(&pool).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_receipt_rolls_back_with_the_handling_of_its_message() {
    let db = database().await;
    let pool = db.pool().await;
    let message_id = Uuid::new_v4();
    let mut tx = pool.begin().await.unwrap();
    let rolled_back = receive(&mut *tx, "wallet-projection", message_id)
        .await
        .unwrap();
    sqlx::query("INSERT INTO handled (message_id) VALUES ($1)")
        .bind(message_id)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();

    let after_the_rollback = handle_once(&pool, message_id).await;

    assert_eq!(rolled_back, Receipt::First);
    assert_eq!(after_the_rollback, Receipt::First);
    assert_eq!(handled(&pool).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_that_arrives_while_the_first_is_handled_is_already_processed_once_it_commits() {
    let db = database().await;
    let pool = db.pool().await;
    let message_id = Uuid::new_v4();
    let mut first = pool.begin().await.unwrap();
    let first_receipt = receive(&mut *first, "wallet-projection", message_id)
        .await
        .unwrap();
    let other_pod = db.pool().await;
    let repeat = tokio::spawn(async move { handle_once(&other_pod, message_id).await });
    someone_waits_for_a_row_lock(&pool).await;

    let inserted = sqlx::query("INSERT INTO handled (message_id) VALUES ($1)")
        .bind(message_id)
        .execute(&mut *first)
        .await;
    let committed = first.commit().await;
    let repeat_receipt = repeat.await;

    inserted.unwrap();
    committed.unwrap();
    assert_eq!(first_receipt, Receipt::First);
    assert_eq!(repeat_receipt.unwrap(), Receipt::AlreadyProcessed);
    assert_eq!(handled(&pool).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeat_that_arrives_while_the_first_is_handled_takes_over_when_the_first_rolls_back() {
    let db = database().await;
    let pool = db.pool().await;
    let message_id = Uuid::new_v4();
    let mut first = pool.begin().await.unwrap();
    let first_receipt = receive(&mut *first, "wallet-projection", message_id)
        .await
        .unwrap();
    let other_pod = db.pool().await;
    let repeat = tokio::spawn(async move { handle_once(&other_pod, message_id).await });
    someone_waits_for_a_row_lock(&pool).await;

    let rolled_back = first.rollback().await;
    let repeat_receipt = repeat.await;

    rolled_back.unwrap();
    assert_eq!(first_receipt, Receipt::First);
    assert_eq!(repeat_receipt.unwrap(), Receipt::First);
    assert_eq!(handled(&pool).await, 1);
}

const MONTH: Duration = Duration::from_secs(30 * 24 * 60 * 60);

async fn schema() -> Postgres {
    Postgres::start(MIGRATIONS).await
}

async fn received(pool: &PgPool, consumer: &str, days_ago: i32) -> Uuid {
    let message_id = Uuid::new_v4();
    assert_eq!(
        receive(pool, consumer, message_id).await.unwrap(),
        Receipt::First
    );
    sqlx::query("UPDATE durably_inbox SET received_at = now() - make_interval(days => $1) WHERE message_id = $2")
        .bind(days_ago)
        .bind(message_id)
        .execute(pool)
        .await
        .unwrap();
    message_id
}

async fn kept(pool: &PgPool) -> Vec<Uuid> {
    sqlx::query_scalar("SELECT message_id FROM durably_inbox ORDER BY received_at, message_id")
        .fetch_all(pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn forget_deletes_what_the_consumer_received_before_the_age_and_keeps_the_rest() {
    let database = schema().await;
    let pool = database.pool().await;
    let old = received(&pool, "wallet-projection", 31).await;
    let recent = received(&pool, "wallet-projection", 29).await;
    let of_another = received(&pool, "audit", 31).await;

    assert_eq!(
        forget(&pool, "wallet-projection", MONTH, 100)
            .await
            .unwrap(),
        1
    );

    let kept = kept(&pool).await;
    assert!(!kept.contains(&old));
    assert!(kept.contains(&recent) && kept.contains(&of_another));
    assert_eq!(
        forget(&pool, "wallet-projection", MONTH, 100)
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn forget_deletes_the_oldest_first_and_no_more_than_the_limit() {
    let database = schema().await;
    let pool = database.pool().await;
    let oldest = received(&pool, "wallet-projection", 90).await;
    let older = received(&pool, "wallet-projection", 60).await;
    let old = received(&pool, "wallet-projection", 40).await;

    assert_eq!(
        forget(&pool, "wallet-projection", MONTH, 2).await.unwrap(),
        2
    );
    assert_eq!(kept(&pool).await, [old]);
    assert!(!kept(&pool).await.contains(&oldest) && !kept(&pool).await.contains(&older));
}

#[tokio::test]
async fn a_forget_does_not_wait_for_the_rows_another_forget_is_deleting() {
    let database = schema().await;
    let pool = database.pool().await;
    for _ in 0..5 {
        received(&pool, "wallet-projection", 31).await;
    }

    let mut first = pool.begin().await.unwrap();
    assert_eq!(
        forget(&mut *first, "wallet-projection", MONTH, 3)
            .await
            .unwrap(),
        3
    );
    let second = within(
        "the second forget to finish while the first is open",
        forget(&pool, "wallet-projection", MONTH, 100),
    )
    .await
    .unwrap();
    first.commit().await.unwrap();

    assert_eq!(second, 2);
    assert!(kept(&pool).await.is_empty());
}

#[tokio::test]
async fn a_forgotten_message_is_the_first_again() {
    let database = schema().await;
    let pool = database.pool().await;
    let message_id = received(&pool, "wallet-projection", 31).await;
    assert_eq!(
        receive(&pool, "wallet-projection", message_id)
            .await
            .unwrap(),
        Receipt::AlreadyProcessed
    );

    assert_eq!(
        forget(&pool, "wallet-projection", MONTH, 100)
            .await
            .unwrap(),
        1
    );

    assert_eq!(
        receive(&pool, "wallet-projection", message_id)
            .await
            .unwrap(),
        Receipt::First
    );
}

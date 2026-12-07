use std::time::Duration;

use durably::deadline::{DeadlineWorker, Outcome, WorkerConfig};
use durably::saga::{BoxError, Delivery, Saga, Step, Timeouts, deliver};
use durably_testkit::Postgres;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

const ORDERS: &str = "CREATE TABLE orders (id text PRIMARY KEY, status text NOT NULL)";

async fn database() -> Postgres {
    let mut migrations = Vec::new();
    migrations.extend_from_slice(durably::outbox::MIGRATIONS);
    migrations.extend_from_slice(durably::inbox::MIGRATIONS);
    migrations.extend_from_slice(durably::deadline::MIGRATIONS);
    migrations.extend_from_slice(durably::saga::MIGRATIONS);
    migrations.push(ORDERS);
    Postgres::start(&migrations).await
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
struct Order {
    id: String,
    item: String,
    price: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq)]
enum Booking {
    Reserving(Order),
    Paying(Order),
    Releasing(Order),
    Confirmed,
    Rejected,
    Cancelled,
}

enum Event {
    Placed(Order),
    Reserved(String),
    OutOfStock(String),
    Paid(String),
    Declined(String),
    Released(String),
}

struct Status {
    order: String,
    status: &'static str,
}

fn status(order: &str, status: &'static str) -> Status {
    Status {
        order: order.to_owned(),
        status,
    }
}

struct Checkout {
    payment_window: Duration,
}

impl Saga for Checkout {
    const KIND: &'static str = "checkout";
    type State = Booking;
    type Message = Event;
    type Effect = Status;

    fn id(&self, event: &Event) -> String {
        match event {
            Event::Placed(order) => order.id.clone(),
            Event::Reserved(id)
            | Event::OutOfStock(id)
            | Event::Paid(id)
            | Event::Declined(id)
            | Event::Released(id) => id.clone(),
        }
    }

    fn start(&self, event: &Event) -> Option<Step<Booking, Status>> {
        let Event::Placed(order) = event else {
            return None;
        };
        Some(
            Step::to(Booking::Reserving(order.clone()))
                .effect(status(&order.id, "reserving"))
                .send("reserve-stock", &order.item),
        )
    }

    fn handle(&self, state: Booking, event: &Event) -> Step<Booking, Status> {
        match (state, event) {
            (Booking::Reserving(order), Event::Reserved(_)) => {
                Step::to(Booking::Paying(order.clone()))
                    .effect(status(&order.id, "paying"))
                    .send("charge-card", &order.price)
                    .deadline(self.payment_window)
            }
            (Booking::Reserving(_), Event::OutOfStock(id)) => {
                Step::end(Booking::Rejected).effect(status(id, "rejected"))
            }
            (Booking::Paying(_), Event::Paid(id)) => {
                Step::end(Booking::Confirmed).effect(status(id, "confirmed"))
            }
            (Booking::Paying(order), Event::Declined(_)) => release(order),
            (Booking::Releasing(_), Event::Released(id)) => {
                Step::end(Booking::Cancelled).effect(status(id, "cancelled"))
            }
            (state, _) => Step::to(state),
        }
    }

    fn timeout(&self, state: Booking) -> Step<Booking, Status> {
        match state {
            Booking::Paying(order) => release(order),
            state => Step::to(state),
        }
    }

    async fn perform(&self, conn: &mut PgConnection, change: Status) -> Result<(), BoxError> {
        sqlx::query(
            "INSERT INTO orders (id, status) VALUES ($1, $2) \
             ON CONFLICT (id) DO UPDATE SET status = excluded.status",
        )
        .bind(change.order)
        .bind(change.status)
        .execute(conn)
        .await?;
        Ok(())
    }
}

fn release(order: Order) -> Step<Booking, Status> {
    Step::to(Booking::Releasing(order.clone()))
        .effect(status(&order.id, "releasing"))
        .send("release-stock", &order.item)
        .clear_deadline()
}

fn checkout() -> Checkout {
    Checkout {
        payment_window: Duration::from_secs(300),
    }
}

async fn on(pool: &PgPool, event: Event) -> Delivery {
    let mut tx = pool.begin().await.unwrap();
    let delivery = deliver(&mut tx, &checkout(), Uuid::new_v4(), &event)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    delivery
}

async fn step(pool: &PgPool, event: Event) {
    let delivery = on(pool, event).await;
    assert!(
        matches!(delivery, Delivery::Started | Delivery::Handled),
        "{delivery:?}"
    );
}

fn placed() -> Event {
    Event::Placed(Order {
        id: "o1".to_owned(),
        item: "lamp".to_owned(),
        price: 4200,
    })
}

async fn order_status(pool: &PgPool) -> String {
    sqlx::query_scalar("SELECT status FROM orders WHERE id = 'o1'")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn commands(pool: &PgPool) -> Vec<(String, serde_json::Value)> {
    sqlx::query_as("SELECT kind, payload FROM durably_outbox WHERE key = 'o1' ORDER BY id")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn ended(pool: &PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT ended_at IS NOT NULL FROM durably_saga WHERE kind = 'checkout' AND id = 'o1'",
    )
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn pending_deadlines(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM durably_deadline")
        .fetch_one(pool)
        .await
        .unwrap()
}

fn kinds(commands: &[(String, serde_json::Value)]) -> Vec<&str> {
    commands.iter().map(|(kind, _)| kind.as_str()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_order_whose_stock_is_reserved_and_paid_is_confirmed() {
    let db = database().await;
    let pool = db.pool().await;

    let deliveries = [
        on(&pool, placed()).await,
        on(&pool, Event::Reserved("o1".to_owned())).await,
        on(&pool, Event::Paid("o1".to_owned())).await,
    ];

    assert_eq!(
        deliveries,
        [Delivery::Started, Delivery::Handled, Delivery::Handled]
    );
    assert_eq!(order_status(&pool).await, "confirmed");
    let sent = commands(&pool).await;
    assert_eq!(kinds(&sent), vec!["reserve-stock", "charge-card"]);
    assert_eq!(sent[1].1, serde_json::json!(4200));
    assert!(ended(&pool).await);
    assert_eq!(pending_deadlines(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_order_whose_payment_is_declined_releases_its_stock_and_is_cancelled() {
    let db = database().await;
    let pool = db.pool().await;
    step(&pool, placed()).await;
    step(&pool, Event::Reserved("o1".to_owned())).await;

    step(&pool, Event::Declined("o1".to_owned())).await;
    let releasing = order_status(&pool).await;
    let deadlines_while_releasing = pending_deadlines(&pool).await;
    step(&pool, Event::Released("o1".to_owned())).await;

    assert_eq!(releasing, "releasing");
    assert_eq!(deadlines_while_releasing, 0);
    assert_eq!(order_status(&pool).await, "cancelled");
    assert_eq!(
        kinds(&commands(&pool).await),
        vec!["reserve-stock", "charge-card", "release-stock"]
    );
    assert!(ended(&pool).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_order_whose_payment_never_answers_releases_its_stock_at_the_deadline() {
    let db = database().await;
    let pool = db.pool().await;
    step(&pool, placed()).await;
    step(&pool, Event::Reserved("o1".to_owned())).await;
    let worker = DeadlineWorker::new(
        db.pool().await,
        Timeouts::new(checkout()),
        WorkerConfig::default(),
    );

    let early = worker.run_once().await.unwrap();
    sqlx::query("UPDATE durably_deadline SET due_at = now() - interval '1 minute'")
        .execute(&pool)
        .await
        .unwrap();
    let fired = worker.run_once().await.unwrap();
    let late_payment = on(&pool, Event::Paid("o1".to_owned())).await;
    step(&pool, Event::Released("o1".to_owned())).await;

    assert_eq!(early, None);
    assert!(matches!(fired, Some(Outcome::Completed(_))));
    assert_eq!(late_payment, Delivery::Handled);
    assert_eq!(order_status(&pool).await, "cancelled");
    assert_eq!(
        kinds(&commands(&pool).await),
        vec!["reserve-stock", "charge-card", "release-stock"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_order_out_of_stock_is_rejected_without_a_payment() {
    let db = database().await;
    let pool = db.pool().await;
    step(&pool, placed()).await;

    step(&pool, Event::OutOfStock("o1".to_owned())).await;
    let late = on(&pool, Event::Reserved("o1".to_owned())).await;

    assert_eq!(late, Delivery::Ended);
    assert_eq!(order_status(&pool).await, "rejected");
    assert_eq!(kinds(&commands(&pool).await), vec!["reserve-stock"]);
}

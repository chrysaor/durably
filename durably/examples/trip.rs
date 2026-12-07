use std::time::Duration;

use durably::outbox::{Dispatcher, DispatcherConfig, Message, Transport};
use durably::saga::{BoxError, Saga, Step, deliver};
use durably_testkit::Postgres;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use uuid::Uuid;

const TRIP_LOG: &str = "CREATE TABLE trip_log ( \
    entry bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
    trip text NOT NULL, \
    status text NOT NULL)";

const CARD_LIMIT: i64 = 1_000;
const CARD_ANSWERS_WITHIN: Duration = Duration::from_secs(60);

#[derive(Serialize, Deserialize)]
enum Trip {
    ReservingSeat { price: i64 },
    ChargingCard { trip: String },
    ReleasingSeat,
    Booked,
    Cancelled,
}

enum Event {
    Requested { trip: String, price: i64 },
    SeatReserved(String),
    CardCharged(String),
    CardDeclined(String),
    SeatReleased(String),
}

struct Status {
    trip: String,
    status: &'static str,
}

fn status(trip: &str, status: &'static str) -> Status {
    Status {
        trip: trip.to_owned(),
        status,
    }
}

struct BookTrip;

impl Saga for BookTrip {
    const KIND: &'static str = "book-trip";
    type State = Trip;
    type Message = Event;
    type Effect = Status;

    fn id(&self, event: &Event) -> String {
        match event {
            Event::Requested { trip, .. }
            | Event::SeatReserved(trip)
            | Event::CardCharged(trip)
            | Event::CardDeclined(trip)
            | Event::SeatReleased(trip) => trip.clone(),
        }
    }

    fn start(&self, event: &Event) -> Option<Step<Trip, Status>> {
        let Event::Requested { trip, price } = event else {
            return None;
        };
        Some(
            Step::to(Trip::ReservingSeat { price: *price })
                .effect(status(trip, "reserving-seat"))
                .send("reserve-seat", trip),
        )
    }

    fn handle(&self, state: Trip, event: &Event) -> Step<Trip, Status> {
        match (state, event) {
            (Trip::ReservingSeat { price }, Event::SeatReserved(trip)) => {
                Step::to(Trip::ChargingCard { trip: trip.clone() })
                    .effect(status(trip, "charging-card"))
                    .send("charge-card", &price)
                    .deadline(CARD_ANSWERS_WITHIN)
            }
            (Trip::ChargingCard { .. }, Event::CardCharged(trip)) => {
                Step::end(Trip::Booked).effect(status(trip, "booked"))
            }
            (Trip::ChargingCard { trip }, Event::CardDeclined(_)) => release_seat(&trip),
            (Trip::ReleasingSeat, Event::SeatReleased(trip)) => {
                Step::end(Trip::Cancelled).effect(status(trip, "cancelled"))
            }
            (state, _) => Step::to(state),
        }
    }

    fn timeout(&self, state: Trip) -> Step<Trip, Status> {
        match state {
            Trip::ChargingCard { trip } => release_seat(&trip),
            state => Step::to(state),
        }
    }

    async fn perform(&self, conn: &mut PgConnection, change: Status) -> Result<(), BoxError> {
        sqlx::query("INSERT INTO trip_log (trip, status) VALUES ($1, $2)")
            .bind(change.trip)
            .bind(change.status)
            .execute(conn)
            .await?;
        Ok(())
    }
}

fn release_seat(trip: &str) -> Step<Trip, Status> {
    Step::to(Trip::ReleasingSeat)
        .effect(status(trip, "releasing-seat"))
        .send("release-seat", trip)
        .clear_deadline()
}

struct AirlineAndBank {
    pool: PgPool,
}

impl Transport for AirlineAndBank {
    fn kinds(&self) -> Vec<String> {
        ["reserve-seat", "charge-card", "release-seat"]
            .map(str::to_owned)
            .to_vec()
    }

    async fn send(&self, command: &Message) -> Result<(), BoxError> {
        let trip = command.key.clone();
        let answer = match command.kind.as_str() {
            "reserve-seat" => Event::SeatReserved(trip),
            "charge-card" if command.payload::<i64>()? <= CARD_LIMIT => Event::CardCharged(trip),
            "charge-card" => Event::CardDeclined(trip),
            _ => Event::SeatReleased(trip),
        };
        let mut tx = self.pool.begin().await?;
        let _ = deliver(&mut tx, &BookTrip, command.id, &answer).await?;
        tx.commit().await?;
        Ok(())
    }
}

async fn book(pool: &PgPool, trip: &str, price: i64) -> Result<Vec<String>, BoxError> {
    let request = Event::Requested {
        trip: trip.to_owned(),
        price,
    };
    let mut tx = pool.begin().await?;
    let _ = deliver(&mut tx, &BookTrip, Uuid::new_v4(), &request).await?;
    tx.commit().await?;

    let partners = AirlineAndBank { pool: pool.clone() };
    let dispatcher = Dispatcher::new(pool.clone(), partners, DispatcherConfig::default());
    while dispatcher.run_once().await?.is_some() {}

    let statuses = sqlx::query_scalar("SELECT status FROM trip_log WHERE trip = $1 ORDER BY entry")
        .bind(trip)
        .fetch_all(pool)
        .await?;
    Ok(statuses)
}

async fn database() -> Postgres {
    let mut migrations = Vec::new();
    migrations.extend_from_slice(durably::outbox::MIGRATIONS);
    migrations.extend_from_slice(durably::inbox::MIGRATIONS);
    migrations.extend_from_slice(durably::deadline::MIGRATIONS);
    migrations.extend_from_slice(durably::saga::MIGRATIONS);
    migrations.push(TRIP_LOG);
    Postgres::start(&migrations).await
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let db = database().await;
    let pool = db.pool().await;
    for (trip, price) in [("lisbon", 300), ("tokyo", 2_000)] {
        let statuses = book(&pool, trip, price).await?;
        println!("{trip} for {price}: {}", statuses.join(", "));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn count(pool: &PgPool, query: &'static str) -> i64 {
        sqlx::query_scalar(query).fetch_one(pool).await.unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_charged_card_books_the_trip_and_a_declined_card_releases_the_seat() {
        let db = database().await;
        let pool = db.pool().await;

        let within_the_limit = book(&pool, "lisbon", 300).await.unwrap();
        let over_the_limit = book(&pool, "tokyo", 2_000).await.unwrap();

        assert_eq!(
            within_the_limit,
            vec!["reserving-seat", "charging-card", "booked"]
        );
        assert_eq!(
            over_the_limit,
            vec![
                "reserving-seat",
                "charging-card",
                "releasing-seat",
                "cancelled"
            ]
        );
        let unsent = count(&pool, "SELECT count(*) FROM durably_outbox").await;
        let deadlines = count(&pool, "SELECT count(*) FROM durably_deadline").await;
        let running = count(
            &pool,
            "SELECT count(*) FROM durably_saga WHERE ended_at IS NULL",
        )
        .await;
        assert_eq!((unsent, deadlines, running), (0, 0, 0));
    }
}

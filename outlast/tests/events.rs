use std::time::Duration;

use outlast::events::{
    AppendError, Appended, Expected, MIGRATIONS, NewEvent, Position, Recorded, Stream, append,
    load, read_all, read_stream,
};
use outlast_testkit::{Postgres, eventually, within};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;

#[derive(Serialize, Deserialize, Debug, PartialEq)]
struct PagesRead {
    pages: u32,
}

async fn database() -> Postgres {
    Postgres::start(MIGRATIONS).await
}

fn book(id: &str) -> Stream {
    Stream::new("book", id)
}

fn pages(pages: u32) -> NewEvent {
    NewEvent::new("pages-read", &PagesRead { pages }).unwrap()
}

async fn append_committed(
    pool: &PgPool,
    stream: &Stream,
    expected: Expected,
    events: &[NewEvent],
) -> Result<Appended, AppendError> {
    let mut tx = pool.begin().await.unwrap();
    let appended = append(&mut tx, stream, expected, events).await?;
    tx.commit().await.unwrap();
    Ok(appended)
}

async fn everything(pool: &PgPool) -> Vec<Recorded> {
    read_all(pool, Position::START, 1000).await.unwrap()
}

fn total(events: &[Recorded]) -> Vec<u32> {
    events
        .iter()
        .map(|event| event.payload_as::<PagesRead>().unwrap().pages)
        .collect()
}

async fn someone_waits_for_a_row_lock(pool: &PgPool) {
    eventually("the second append to wait for the first", || async {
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
async fn events_are_read_back_in_the_order_they_were_appended() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let first = append_committed(&pool, &stream, Expected::NoStream, &[pages(10), pages(20)])
        .await
        .unwrap();
    let second = append_committed(&pool, &stream, Expected::Version(2), &[pages(30)])
        .await
        .unwrap();

    let events = read_stream(&pool, &stream, 0, 100).await.unwrap();
    assert_eq!(first, Appended::Written { version: 2 });
    assert_eq!(second, Appended::Written { version: 3 });
    assert_eq!(total(&events), [10, 20, 30]);
    assert_eq!(
        events.iter().map(|event| event.version).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(events[0].stream, stream);
    assert_eq!(events[0].event_type, "pages-read");
    assert_eq!(
        total(&read_stream(&pool, &stream, 2, 100).await.unwrap()),
        [30]
    );
    assert_eq!(
        total(&read_stream(&pool, &stream, 0, 2).await.unwrap()),
        [10, 20]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_at_a_version_the_stream_is_not_at_is_a_conflict_and_writes_nothing() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    append_committed(&pool, &stream, Expected::NoStream, &[pages(10)])
        .await
        .unwrap();

    let stale = append_committed(&pool, &stream, Expected::NoStream, &[pages(1)]).await;
    let ahead = append_committed(&pool, &stream, Expected::Version(5), &[pages(2)]).await;
    let missing = append_committed(&pool, &book("emma"), Expected::Version(1), &[pages(3)]).await;

    assert!(matches!(
        stale,
        Err(AppendError::Conflict {
            expected: Expected::NoStream,
            actual: 1
        })
    ));
    assert!(matches!(
        ahead,
        Err(AppendError::Conflict {
            expected: Expected::Version(5),
            actual: 1
        })
    ));
    assert!(matches!(
        missing,
        Err(AppendError::Conflict { actual: 0, .. })
    ));
    assert!(stale.unwrap_err().should_retry());
    assert_eq!(total(&everything(&pool).await), [10]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conflict_leaves_the_transaction_of_the_caller_usable() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    append_committed(&pool, &stream, Expected::NoStream, &[pages(10)])
        .await
        .unwrap();

    let mut tx = pool.begin().await.unwrap();
    let conflict = append(&mut tx, &stream, Expected::NoStream, &[pages(1)]).await;
    let retried = append(&mut tx, &stream, Expected::Version(1), &[pages(20)]).await;
    tx.commit().await.unwrap();

    assert!(matches!(conflict, Err(AppendError::Conflict { .. })));
    assert_eq!(retried.unwrap(), Appended::Written { version: 2 });
    assert_eq!(total(&everything(&pool).await), [10, 20]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn of_two_appends_at_the_same_version_at_the_same_time_one_commits() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut first = pool.begin().await.unwrap();
    append(
        &mut first,
        &stream,
        Expected::NoStream,
        &[pages(1), pages(2)],
    )
    .await
    .unwrap();
    let second = tokio::spawn({
        let pool = pool.clone();
        let stream = stream.clone();
        async move {
            append_committed(
                &pool,
                &stream,
                Expected::NoStream,
                &[pages(7), pages(8), pages(9)],
            )
            .await
        }
    });
    someone_waits_for_a_row_lock(&pool).await;
    first.commit().await.unwrap();

    assert!(matches!(
        second.await.unwrap(),
        Err(AppendError::Conflict {
            expected: Expected::NoStream,
            actual: 2
        })
    ));
    assert_eq!(total(&everything(&pool).await), [1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_that_waited_for_one_that_rolled_back_is_written() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut first = pool.begin().await.unwrap();
    append(&mut first, &stream, Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    let second = tokio::spawn({
        let pool = pool.clone();
        let stream = stream.clone();
        async move { append_committed(&pool, &stream, Expected::NoStream, &[pages(7)]).await }
    });
    someone_waits_for_a_row_lock(&pool).await;
    first.rollback().await.unwrap();

    assert_eq!(
        second.await.unwrap().unwrap(),
        Appended::Written { version: 1 }
    );
    assert_eq!(total(&everything(&pool).await), [7]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_without_an_expectation_goes_after_whatever_is_there() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let first = append_committed(&pool, &stream, Expected::Any, &[pages(1)]).await;
    let second = append_committed(&pool, &stream, Expected::Any, &[pages(2), pages(3)]).await;

    assert_eq!(first.unwrap(), Appended::Written { version: 1 });
    assert_eq!(second.unwrap(), Appended::Written { version: 3 });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_events_appended_again_are_a_repeat_and_are_stored_once() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    let events = [pages(10), pages(20)];

    let first = append_committed(&pool, &stream, Expected::NoStream, &events).await;
    let again = append_committed(&pool, &stream, Expected::NoStream, &events).await;
    let later = append_committed(&pool, &stream, Expected::Any, &events).await;

    assert_eq!(first.unwrap(), Appended::Written { version: 2 });
    assert_eq!(again.unwrap(), Appended::Repeated { version: 2 });
    assert_eq!(later.unwrap(), Appended::Repeated { version: 2 });
    assert_eq!(total(&everything(&pool).await), [10, 20]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_id_that_another_append_used_is_refused() {
    let db = database().await;
    let pool = db.pool().await;
    let used = pages(10);
    append_committed(
        &pool,
        &book("dune"),
        Expected::NoStream,
        std::slice::from_ref(&used),
    )
    .await
    .unwrap();

    let other_stream = append_committed(
        &pool,
        &book("emma"),
        Expected::NoStream,
        std::slice::from_ref(&used),
    )
    .await;
    let mixed = append_committed(
        &pool,
        &book("dune"),
        Expected::Version(1),
        &[pages(1), used.clone()],
    )
    .await;

    assert!(matches!(other_stream, Err(AppendError::EventIdReused(id)) if id == used.id));
    assert!(matches!(mixed, Err(AppendError::EventIdReused(id)) if id == used.id));
    assert!(!other_stream.unwrap_err().should_retry());
    assert_eq!(total(&everything(&pool).await), [10]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_rolls_back_with_the_transaction_of_the_caller() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut tx = pool.begin().await.unwrap();
    append(&mut tx, &stream, Expected::NoStream, &[pages(10)])
        .await
        .unwrap();
    let seen_inside = read_stream(&mut *tx, &stream, 0, 100).await.unwrap();
    tx.rollback().await.unwrap();

    assert_eq!(total(&seen_inside), [10]);
    assert!(
        read_stream(&pool, &stream, 0, 100)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reading_everything_does_not_pass_a_transaction_that_is_still_open() {
    let db = database().await;
    let pool = db.pool().await;

    let mut slow = pool.begin().await.unwrap();
    append(&mut slow, &book("slow"), Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    append_committed(&pool, &book("fast"), Expected::NoStream, &[pages(2)])
        .await
        .unwrap();

    let while_open = everything(&pool).await;
    slow.commit().await.unwrap();
    let after = everything(&pool).await;
    let resumed = match while_open.last() {
        Some(last) => read_all(&pool, last.position, 1000).await.unwrap(),
        None => after.clone(),
    };

    assert!(while_open.is_empty());
    assert_eq!(total(&after), [1, 2]);
    assert_eq!(total(&resumed), [1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_events_of_a_transaction_are_read_together_in_the_order_the_transactions_began() {
    let db = database().await;
    let pool = db.pool().await;

    let mut older = pool.begin().await.unwrap();
    append(&mut older, &book("older"), Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    append_committed(&pool, &book("newer"), Expected::NoStream, &[pages(3)])
        .await
        .unwrap();
    append(
        &mut older,
        &book("older"),
        Expected::Version(1),
        &[pages(2)],
    )
    .await
    .unwrap();
    older.commit().await.unwrap();

    let mut one_by_one = Vec::new();
    let mut after = Position::START;
    while let Some(event) = read_all(&pool, after, 1).await.unwrap().pop() {
        after = event.position;
        one_by_one.push(event);
    }
    assert_eq!(total(&everything(&pool).await), [1, 2, 3]);
    assert_eq!(total(&one_by_one), [1, 2, 3]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reading_everything_in_pages_sees_each_event_once_and_each_stream_in_order() {
    let db = database().await;
    let pool = db.pool().await;
    let writers = (0..6).map(|writer| {
        let pool = pool.clone();
        tokio::spawn(async move {
            let stream = book(&format!("book-{}", writer % 3));
            let mut written = 0;
            while written < 20 {
                let mut tx = pool.begin().await.unwrap();
                match append(&mut tx, &stream, Expected::Any, &[pages(writer)]).await {
                    Ok(_) => {
                        tx.commit().await.unwrap();
                        written += 1;
                    }
                    Err(error) => assert!(error.should_retry(), "{error}"),
                }
            }
        })
    });
    let reader = tokio::spawn({
        let pool = pool.clone();
        async move {
            let mut seen: Vec<Recorded> = Vec::new();
            let mut after = Position::START;
            while seen.len() < 120 {
                let page = read_all(&pool, after, 7).await.unwrap();
                match page.last() {
                    Some(last) => after = last.position,
                    None => tokio::time::sleep(Duration::from_millis(5)).await,
                }
                seen.extend(page);
            }
            seen
        }
    });
    for writer in writers {
        writer.await.unwrap();
    }
    let seen = within("the reader to see 120 events", reader)
        .await
        .unwrap();

    assert_eq!(seen.len(), 120);
    assert!(
        seen.windows(2)
            .all(|pair| pair[0].position < pair[1].position)
    );
    for id in ["book-0", "book-1", "book-2"] {
        let versions: Vec<u64> = seen
            .iter()
            .filter(|event| event.stream.id == id)
            .map(|event| event.version)
            .collect();
        assert_eq!(versions, (1..=40).collect::<Vec<u64>>(), "{id}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_from_a_transaction_older_than_the_last_event_of_the_stream_goes_after_it() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");

    let mut older = pool.begin().await.unwrap();
    append(&mut older, &book("emma"), Expected::NoStream, &[pages(1)])
        .await
        .unwrap();
    append_committed(&pool, &stream, Expected::NoStream, &[pages(2)])
        .await
        .unwrap();
    let appended = append(
        &mut older,
        &stream,
        Expected::Version(1),
        &[pages(3), pages(4)],
    )
    .await;
    let while_open = everything(&pool).await;
    older.commit().await.unwrap();

    let mut one_by_one = Vec::new();
    let mut after = Position::START;
    while let Some(event) = read_all(&pool, after, 1).await.unwrap().pop() {
        after = event.position;
        one_by_one.push((event.stream.id, event.version));
    }
    let in_order = [
        ("emma".to_owned(), 1),
        ("dune".to_owned(), 1),
        ("dune".to_owned(), 2),
        ("dune".to_owned(), 3),
    ];
    assert_eq!(appended.unwrap(), Appended::Written { version: 3 });
    assert!(while_open.is_empty());
    assert_eq!(one_by_one, in_order);
    assert_eq!(total(&everything(&pool).await), [1, 2, 3, 4]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_state_is_folded_from_the_events_of_its_stream() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    let many: Vec<NewEvent> = (1..=1200).map(|_| pages(1)).collect();
    append_committed(&pool, &stream, Expected::NoStream, &many)
        .await
        .unwrap();

    let mut conn = pool.acquire().await.unwrap();
    let (read, version) = load(&mut conn, &stream, 0u32, |read, event| {
        read + event.payload_as::<PagesRead>().unwrap().pages
    })
    .await
    .unwrap();
    let (nothing, none) = load(&mut conn, &book("emma"), 0u32, |read, _| read + 1)
        .await
        .unwrap();

    assert_eq!((read, version), (1200, 1200));
    assert_eq!((nothing, none), (0, 0));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_event_keeps_its_id_its_metadata_and_the_time_of_the_database() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    let event = pages(10)
        .with_metadata(&serde_json::json!({"reader": "ana"}))
        .unwrap();
    let id = event.id;

    append_committed(&pool, &stream, Expected::NoStream, &[event, pages(20)])
        .await
        .unwrap();

    let stored = read_stream(&pool, &stream, 0, 100).await.unwrap();
    let database_now: time::OffsetDateTime = sqlx::query_scalar("SELECT now()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored[0].id, id);
    assert_eq!(stored[0].metadata["reader"], "ana");
    assert_eq!(stored[1].metadata, serde_json::json!({}));
    assert!(stored[0].recorded_at <= database_now);
    assert!(database_now - stored[0].recorded_at < time::Duration::minutes(1));
    assert_eq!(
        Position::from_parts(stored[1].position.parts()),
        stored[1].position
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_of_no_events_writes_nothing_and_answers_the_version() {
    let db = database().await;
    let pool = db.pool().await;
    let stream = book("dune");
    append_committed(&pool, &stream, Expected::NoStream, &[pages(10)])
        .await
        .unwrap();

    let nothing = append_committed(&pool, &stream, Expected::Version(1), &[]).await;

    assert_eq!(nothing.unwrap(), Appended::Written { version: 1 });
    assert_eq!(total(&everything(&pool).await), [10]);
}

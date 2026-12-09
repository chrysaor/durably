//! PostgreSQL in a container for the integration tests of the outlast crates.

use std::future::Future;
use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use testcontainers::core::{IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const READY: &str = "database system is ready to accept connections";
const PATIENCE: Duration = Duration::from_secs(20);

/// One PostgreSQL server with the given migrations applied, removed on drop.
pub struct Postgres {
    _container: ContainerAsync<GenericImage>,
    url: String,
}

impl Postgres {
    /// Starts a server and applies `migrations` in order.
    pub async fn start(migrations: &[&'static str]) -> Postgres {
        let container = GenericImage::new("postgres", "18.7-alpine3.24@sha256:0115267ab5a509022df9319c77be365cef335adb71556c75f60f5360ee247e71")
            .with_wait_for(WaitFor::message_on_stderr(READY))
            .with_wait_for(WaitFor::message_on_stdout(READY))
            .with_mapped_port(free_port(), 5432.tcp())
            .with_env_var("POSTGRES_HOST_AUTH_METHOD", "trust")
            .start()
            .await
            .expect("postgres container starts");
        let host = container.get_host().await.expect("container host");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("container port");
        let db = Postgres {
            _container: container,
            url: format!("postgres://postgres@{host}:{port}/postgres"),
        };
        let pool = db.pool().await;
        for sql in migrations {
            sqlx::raw_sql(*sql)
                .execute(&pool)
                .await
                .expect("migration applies");
        }
        pool.close().await;
        db
    }

    /// A new pool, as one process of a service would hold.
    pub async fn pool(&self) -> PgPool {
        PgPoolOptions::new()
            .max_connections(8)
            .connect(&self.url)
            .await
            .expect("pool connects")
    }
}

/// Polls `probe` every 20 ms until it returns `Some`, and panics with `what`
/// after 20 seconds.
pub async fn eventually<T, F, Fut>(what: &str, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        if let Some(value) = probe().await {
            return value;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Awaits `future`, and panics with `what` after 20 seconds.
pub async fn within<F: Future>(what: &str, future: F) -> F::Output {
    tokio::time::timeout(PATIENCE, future)
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
}

fn free_port() -> u16 {
    static PICKED: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    loop {
        let turn = PICKED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let offset = std::process::id().wrapping_mul(7919).wrapping_add(turn) % PORTS;
        let port = FIRST_PORT + u16::try_from(offset).unwrap();
        if ["127.0.0.1", "0.0.0.0"]
            .iter()
            .all(|host| std::net::TcpListener::bind((*host, port)).is_ok())
        {
            return port;
        }
    }
}

const FIRST_PORT: u16 = 20000;
const PORTS: u32 = 12768;

//! What the tests with a server share.

use std::env;
use std::process;
use std::sync::atomic::{AtomicU32, Ordering};

use lenticel_postgres::PostgresPlot;
use postgres::{Client, Config, NoTls};

/// A Plot of this test alone; its rows, and the schema of its name, go at the end.
pub(crate) struct Scratch {
    config: Config,
    name: String,
}

impl Scratch {
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let url = env::var("LENTICEL_TEST_POSTGRES")
            .expect("LENTICEL_TEST_POSTGRES names a PostgreSQL server for tests");
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        Self {
            config: url.parse().expect("connection string"),
            name: format!("test-{}-{number}", process::id()),
        }
    }

    pub(crate) fn plot(&self) -> PostgresPlot {
        PostgresPlot::new(self.config.clone(), self.name.as_str()).expect("plot")
    }

    pub(crate) fn client(&self) -> Client {
        self.config.connect(NoTls).expect("connect")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        self.client()
            .batch_execute(&format!(
                "DELETE FROM lenticel.plots WHERE name = '{0}'; DROP SCHEMA IF EXISTS \"{0}\" CASCADE",
                self.name
            ))
            .expect("delete");
    }
}

//! Keeps a Plot in the program's own `PostgreSQL` database.
//!
//! [`PostgresPlot`] is a [`PlotStore`](lenticel_core::PlotStore) in the schema `lenticel`
//! of that database, beside the program's tables. The rules are those of
//! [`PlotState`](lenticel_core::PlotState); this crate makes every change durable
//! before it answers, and lets only the newest generation write.
//!
//! With [`PostgresPlot::with_data_port`] the program connects to Lenticel instead of the
//! server. What it writes during a turn then becomes visible and durable in one
//! transaction, which also moves the position: after a crash, either both are there or
//! neither is.

mod backend;
mod dial;
mod frame;
mod hub;
mod link;
mod plot;
mod port;
mod program;
mod session;
mod sql;
mod statement;
mod tls;
mod translate;

pub use plot::PostgresPlot;

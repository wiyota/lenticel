//! Keeps a Plot in the program's own `PostgreSQL` database.
//!
//! [`PostgresPlot`] is a [`PlotStore`](lenticel_core::PlotStore) in the schema `lenticel`
//! of that database, beside the program's tables. The rules are those of
//! [`PlotState`](lenticel_core::PlotState); this crate makes every change durable
//! before it answers, and lets only the newest generation write.

mod link;
mod plot;
mod session;
mod tls;

pub use plot::PostgresPlot;

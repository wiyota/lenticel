//! Test bench for Lenticel's falsification experiments.
//!
//! Experiment 1b kills the whole runner, so the Plot has to live in a process
//! that survives it. `lenticel-plotd` holds a [`lenticel_core::MemoryPlot`]
//! behind a local Unix socket ([`serve`]); a runner reaches it through
//! [`RemotePlot`], an ordinary [`lenticel_core::PlotStore`].
//!
//! The daemon keeps the Plot in memory only: it stands in for a database that
//! outlives runners, not for one that survives its own crash.

mod client;
mod server;
mod wire;

pub use client::RemotePlot;
pub use server::serve;

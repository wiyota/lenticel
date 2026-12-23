//! Stands between a program and its `Redis` server, so that a turn can run again.
//!
//! [`RedisPort`] wraps the [`PlotStore`](lenticel_core::PlotStore) that holds the Plot.
//! A command that the program sends during a turn is carried out at once, together with
//! a record of its reply. When the turn runs again after a crash, the same command gets
//! the recorded reply and is not carried out twice.

mod command;
mod dial;
mod hub;
mod plot;
mod port;
mod program;
mod script;
mod wire;

pub use plot::RedisPort;

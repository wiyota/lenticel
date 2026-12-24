//! Runs one long-lived program so that it may die at any time.
//!
//! [`run`] starts the program, hands it one event at a time, and commits each
//! turn together with the position of its event. When the program dies, hangs,
//! or its turn cannot commit, the runner kills it, claims a new generation,
//! starts it again and delivers the same event.
//!
//! [`keep`] does so on one of several machines at a time, and on another when
//! that one dies or no longer reaches Discord.
//!
//! The program runs as a child process here; putting it into a container is
//! still to come. Discord is the only source of events so far.

mod control;
mod guest;
mod hooks;
mod keep;
mod life;
mod path;
mod source;
mod worker;

pub use guest::Program;
pub use hooks::Hooks;
pub use keep::keep;
pub use worker::{DiscordWorker, FailedEvent, Stopped, run};

//! Connection port: upstream sessions that outlive the container using them.
//!
//! Each supported protocol is a state machine without sockets or clocks. A
//! driver feeds it frames, closures and timer ticks, and carries out the
//! actions it returns, so every crash and reconnect schedule can be tested
//! without a network. That is [`discord`]. [`slack`], [`telegram`] and [`twitch`] have no session
//! that can be resumed, so only the runner has something to remember there.

mod client;
mod dial;
mod guest;

pub mod discord;
pub mod slack;
pub mod telegram;
pub mod twitch;

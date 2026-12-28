//! Runs one long-lived program so that it may die at any time.
//!
//! [`run`] starts the program, hands it one event at a time, and commits each
//! turn together with the position of its event. When the program dies, hangs,
//! or its turn cannot commit, the runner kills it, claims a new generation,
//! starts it again and delivers the same event.
//!
//! [`keep`] does so on one of several machines at a time, and on another when
//! that one dies or no longer reaches the platform that sends the events.
//!
//! The program runs as a child process here; putting it into a container is
//! still to come. Events come from Discord, Slack, Telegram or Twitch. Other programs can leave
//! jobs too, which the program takes with an HTTP server of its own: see [`Worker::with_jobs`].

mod control;
mod death;
mod discord;
mod front;
mod guest;
mod hooks;
mod inbox;
mod keep;
mod life;
mod line;
mod path;
mod place;
mod quiet;
mod slack;
mod task;
mod telegram;
mod twitch;
mod worker;

pub use discord::Discord;
pub use guest::Program;
pub use hooks::Hooks;
pub use keep::keep;
pub use lenticel_ws::twitch::Credentials as TwitchCredentials;
pub use quiet::Quiet;
pub use slack::Slack;
pub use telegram::Telegram;
pub use twitch::Twitch;
pub use worker::{FailedEvent, Platform, Stopped, Worker, run};

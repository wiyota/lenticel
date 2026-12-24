//! Socket Mode of Slack.
//!
//! Slack sends each event in an envelope over a WebSocket, whose address it gives out anew each
//! time and which it closes after some hours. It waits a few seconds to be told that an
//! envelope arrived, and sends the event again otherwise. There is no session to resume: the
//! runner has to keep an event before it says so, and to recognize one that comes again.
//!
//! [`Upstream`] keeps the connection to Slack. [`GuestListener`] is what the container connects to
//! instead.

mod frame;
mod guest;
mod upstream;

pub use frame::{Envelope, Expects, Reply};
pub use guest::{GuestConnection, GuestEvent, GuestListener};
pub use upstream::{Stopped, Upstream};

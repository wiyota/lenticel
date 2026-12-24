//! `EventSub` of Twitch over WebSocket.
//!
//! A client connects, is greeted with the id of its session, and names over HTTP which events that
//! session gets. Twitch sends an event once to every session that subscribed to it, and what is
//! sent while a connection is broken is lost. So several runners listen at a time.
//!
//! [`Upstream`] keeps one runner's connection, and [`Login`] its access to the API.
//! [`GuestListener`] is what the container connects to instead.

mod frame;
mod guest;
mod login;
mod upstream;

pub use frame::{Heard, Subscription, revocation};
pub use guest::{GuestConnection, GuestEvent, GuestListener};
pub use login::{Credentials, Login, LoginError};
pub use upstream::{Outcome, Outcomes, Stopped, Upstream};

//! Twitch as the container sees it.

use std::io;

use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::frame::session;
use crate::guest::{FromGuest, GuestSocket};

/// How long the container waits for a word before it takes the connection for broken.
const KEEPALIVE_SECONDS: u32 = 10;

/// What the container did.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuestEvent {
    /// It has dispatched every frame sent before the probe with this number.
    Reached(u64),
}

/// Where the container connects instead of Twitch.
#[derive(Debug)]
pub struct GuestListener {
    listener: TcpListener,
    accepted: u64,
}

impl GuestListener {
    /// Serves connections of `listener`.
    #[must_use]
    pub const fn new(listener: TcpListener) -> Self {
        Self {
            listener,
            accepted: 0,
        }
    }

    /// Waits for the container to connect and greets it. `now` tells the time for that, in the
    /// format of RFC 3339.
    ///
    /// # Errors
    ///
    /// Returns the error of the listening socket.
    pub async fn accept(&mut self, now: impl Fn() -> String) -> io::Result<GuestConnection> {
        let mut socket = GuestSocket::accept(&self.listener).await?;
        self.accepted = self.accepted.saturating_add(1);
        let id = format!("lenticel-{}", self.accepted);
        let now = now();
        let greeting = json!({
            "id": id, "status": "connected", "connected_at": now,
            "keepalive_timeout_seconds": KEEPALIVE_SECONDS, "reconnect_url": null,
        });
        socket.push(session("session_welcome", self.accepted, &now, &greeting));
        Ok(GuestConnection {
            socket,
            id,
            keepalives: 0,
        })
    }
}

/// One connection from the container.
///
/// [`GuestConnection::next`] can be cancelled. It also sends what was queued, so it has to be
/// polled while a turn runs.
#[derive(Debug)]
pub struct GuestConnection {
    socket: GuestSocket,
    id: String,
    keepalives: u64,
}

impl GuestConnection {
    /// The id of the session, which the container subscribes.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Next word of the container, or `None` once the connection is gone.
    pub async fn next(&mut self) -> Option<GuestEvent> {
        loop {
            match self.socket.next().await? {
                FromGuest::Reached(probe) => return Some(GuestEvent::Reached(probe)),
                FromGuest::Text(_) => tracing::warn!("the container sent something unexpected"),
            }
        }
    }

    /// Queues one frame.
    pub fn push(&mut self, frame: &Value) {
        self.socket.push(frame.to_string());
    }

    /// Queues a ping numbered `probe`, which comes back as [`GuestEvent::Reached`].
    pub fn probe(&mut self, probe: u64) {
        self.socket.probe(probe);
    }

    /// Queues a word that only shows the container that it is connected. It waits 10 seconds for
    /// one. `now` is in the format of RFC 3339.
    pub fn keep_alive(&mut self, now: &str) {
        self.keepalives = self.keepalives.saturating_add(1);
        let frame = session("session_keepalive", self.keepalives, now, &Value::Null);
        self.socket.push(frame);
    }
}

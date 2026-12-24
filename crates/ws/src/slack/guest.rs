//! Slack as the container sees it.

use std::io;

use tokio::net::TcpListener;

use super::frame::Reply;
use crate::guest::{FromGuest, GuestSocket};

/// What the container did.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum GuestEvent {
    /// It says that an envelope arrived, perhaps with an answer.
    Replied(Reply),
    /// It has dispatched every frame sent before the probe with this number.
    Reached(u64),
}

/// Where the container connects instead of Slack.
#[derive(Debug)]
pub struct GuestListener(TcpListener);

impl GuestListener {
    /// Serves connections of `listener`.
    #[must_use]
    pub const fn new(listener: TcpListener) -> Self {
        Self(listener)
    }

    /// Waits for the container to connect and greets it.
    ///
    /// # Errors
    ///
    /// Returns the error of the listening socket.
    pub async fn accept(&self) -> io::Result<GuestConnection> {
        let mut socket = GuestSocket::accept(&self.0).await?;
        socket.push(r#"{"type":"hello","num_connections":1,"connection_info":{},"debug_info":{}}"#);
        Ok(GuestConnection(socket))
    }
}

/// One connection from the container.
///
/// [`GuestConnection::next`] can be cancelled. It also sends what was queued, so it has to be
/// polled while a turn runs.
#[derive(Debug)]
pub struct GuestConnection(GuestSocket);

impl GuestConnection {
    /// Next word of the container, or `None` once the connection is gone.
    pub async fn next(&mut self) -> Option<GuestEvent> {
        loop {
            match self.0.next().await? {
                FromGuest::Reached(probe) => return Some(GuestEvent::Reached(probe)),
                FromGuest::Text(text) => match Reply::read(&text) {
                    Ok(reply) => return Some(GuestEvent::Replied(reply)),
                    Err(error) => {
                        tracing::warn!(%error, "the container sent something unexpected");
                    }
                },
            }
        }
    }

    /// Queues one envelope.
    pub fn push(&mut self, envelope: impl Into<String>) {
        self.0.push(envelope);
    }

    /// Queues a ping numbered `probe`, which comes back as [`GuestEvent::Reached`].
    pub fn probe(&mut self, probe: u64) {
        self.0.probe(probe);
    }

    /// Queues a ping. Slack sends some, and clients take a silent connection for a broken one.
    pub fn ping(&mut self) {
        self.0.ping();
    }
}

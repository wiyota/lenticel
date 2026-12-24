//! The Gateway as the container sees it.
//!
//! A container knows nothing of Lenticel: it finds a Gateway that always gives
//! it a new session, whose first frames are the saved bootstrap. The real
//! session goes on behind it.

use lenticel_core::SessionBootstrap;
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite;

use super::LinkError;
use super::frame::{GuestFrame, ToGuest, parse, write};
use super::session::saved_frames;
use crate::guest::{FromGuest, GuestSocket};

/// Heartbeat interval announced to the container, close to Discord's own.
const HEARTBEAT_MS: u64 = 41_250;

/// What the container asked for.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuestEvent {
    /// It identified with this data. Answer with [`GuestConnection::start`]
    /// once a session is open; a new session takes its `Identify` from here.
    Identified(String),
    /// Pass this frame to Discord.
    Forward(String),
    /// It has dispatched every frame sent before the probe with this number.
    Reached(u64),
}

/// Where the container connects instead of Discord.
#[derive(Debug)]
pub struct GuestListener {
    listener: TcpListener,
    url: String,
}

impl GuestListener {
    /// Serves connections of `listener`, which the container reaches at `url`.
    #[must_use]
    pub fn new(listener: TcpListener, url: impl Into<String>) -> Self {
        Self {
            listener,
            url: url.into(),
        }
    }

    /// Waits for the container to connect and greets it.
    ///
    /// Connections that fail to open a WebSocket are ignored.
    ///
    /// # Errors
    ///
    /// Returns the error of the listening socket.
    pub async fn accept(&self) -> std::io::Result<GuestConnection> {
        let mut socket = GuestSocket::accept(&self.listener).await?;
        let hello = ToGuest::Hello {
            interval_ms: HEARTBEAT_MS,
        };
        socket.push(hello.write().map_err(std::io::Error::other)?);
        Ok(GuestConnection {
            socket,
            url: self.url.clone(),
        })
    }
}

/// One connection from the container.
///
/// Every method can be cancelled: a frame that was not sent yet goes out with the next call.
#[derive(Debug)]
pub struct GuestConnection {
    socket: GuestSocket,
    url: String,
}

impl GuestConnection {
    /// Next request of the container, or `None` once the connection is gone.
    ///
    /// Heartbeats and attempts to resume are answered here, so this has to be
    /// polled while a turn runs.
    pub async fn next(&mut self) -> Option<GuestEvent> {
        loop {
            let text = match self.socket.next().await? {
                FromGuest::Text(text) => text,
                FromGuest::Reached(probe) => return Some(GuestEvent::Reached(probe)),
            };
            match self.answer(&text) {
                Ok(None) => {}
                Ok(Some(event)) => return Some(event),
                Err(error) => {
                    tracing::warn!(%error, "the container sent something unexpected");
                    return None;
                }
            }
        }
    }

    /// Opens the container's session with the frames of `saved`.
    ///
    /// `READY` names Discord's address for resuming. The container gets the
    /// local one instead, or it would reconnect past Lenticel.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if `saved` is not one that [`Link::bootstrap`] wrote.
    ///
    /// [`Link::bootstrap`]: super::Link::bootstrap
    pub fn start(&mut self, saved: &SessionBootstrap) -> Result<(), LinkError> {
        let mut frames = saved_frames(saved.bootstrap_frame_bundle())?.into_iter();
        let mut ready: Value = parse(&frames.next().unwrap_or_default())?;
        let address = ready
            .pointer_mut("/d/resume_gateway_url")
            .ok_or_else(|| LinkError::Malformed("READY without resume_gateway_url".to_owned()))?;
        *address = Value::String(self.url.clone());
        self.socket.push(write(&ready)?);
        for frame in frames {
            self.socket.push(frame);
        }
        Ok(())
    }

    /// Queues one frame. It is on its way once [`GuestConnection::flush`] or
    /// [`GuestConnection::next`] has run.
    pub fn push(&mut self, frame: impl Into<String>) {
        self.socket.push(frame);
    }

    /// Queues a ping numbered `probe`, which comes back as [`GuestEvent::Reached`].
    ///
    /// WebSocket clients answer pings themselves, in order with the frames.
    pub fn probe(&mut self, probe: u64) {
        self.socket.probe(probe);
    }

    /// Tells the container that its session is gone, so that it identifies again.
    ///
    /// Used when Discord opened a new session.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if the frame cannot be encoded.
    pub fn reset(&mut self) -> Result<(), LinkError> {
        self.socket.push(ToGuest::SessionLost.write()?);
        Ok(())
    }

    /// Sends everything queued.
    ///
    /// # Errors
    ///
    /// Returns the error of the connection, which is then of no more use.
    pub async fn flush(&mut self) -> Result<(), tungstenite::Error> {
        self.socket.flush().await
    }

    fn answer(&mut self, text: &str) -> Result<Option<GuestEvent>, LinkError> {
        match GuestFrame::read(text)? {
            GuestFrame::Heartbeat => {
                self.socket.push(ToGuest::HeartbeatAck.write()?);
            }
            GuestFrame::Identify(data) => return Ok(Some(GuestEvent::Identified(data.to_owned()))),
            // Its memory may be ahead of the Plot, so it starts over from the bootstrap.
            GuestFrame::Resume => self.reset()?,
            GuestFrame::Command => return Ok(Some(GuestEvent::Forward(text.to_owned()))),
        }
        Ok(None)
    }
}

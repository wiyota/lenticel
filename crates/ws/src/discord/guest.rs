//! The Gateway as the container sees it.
//!
//! A container knows nothing of Lenticel: it finds a Gateway that always gives
//! it a new session, whose first frames are the saved bootstrap. The real
//! session goes on behind it.

use std::collections::VecDeque;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use serde_json::Value;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{WebSocketStream, accept_async};

use super::LinkError;
use super::frame::{GuestFrame, ToGuest, parse, write};

/// Heartbeat interval announced to the container, close to Discord's own.
const HEARTBEAT_MS: u64 = 41_250;
/// Longest wait for a WebSocket handshake.
const HANDSHAKE: Duration = Duration::from_secs(10);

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
        loop {
            let (stream, _address) = self.listener.accept().await?;
            match timeout(HANDSHAKE, accept_async(stream)).await {
                Ok(Ok(socket)) => return self.greet(socket),
                Ok(Err(error)) => tracing::warn!(%error, "a container failed to connect"),
                Err(_) => tracing::warn!("a container did not finish connecting"),
            }
        }
    }

    fn greet(&self, socket: WebSocketStream<TcpStream>) -> std::io::Result<GuestConnection> {
        let hello = ToGuest::Hello {
            interval_ms: HEARTBEAT_MS,
        };
        let hello = hello.write().map_err(std::io::Error::other)?;
        Ok(GuestConnection {
            socket,
            url: self.url.clone(),
            outbox: VecDeque::from([Message::text(hello)]),
        })
    }
}

/// One connection from the container.
///
/// Every method can be cancelled: a frame that was not sent yet goes out with the next call.
#[derive(Debug)]
pub struct GuestConnection {
    socket: WebSocketStream<TcpStream>,
    url: String,
    outbox: VecDeque<Message>,
}

impl GuestConnection {
    /// Next request of the container, or `None` once the connection is gone.
    ///
    /// Heartbeats and attempts to resume are answered here, so this has to be
    /// polled while a turn runs.
    pub async fn next(&mut self) -> Option<GuestEvent> {
        loop {
            self.flush().await.ok()?;
            let text = match self.socket.next().await? {
                Ok(Message::Text(text)) => text,
                Ok(Message::Pong(payload)) => match payload.as_ref().try_into() {
                    Ok(probe) => return Some(GuestEvent::Reached(u64::from_be_bytes(probe))),
                    Err(_) => continue,
                },
                Ok(Message::Close(_)) | Err(_) => return None,
                Ok(_) => continue,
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

    /// Opens the container's session with the frames of [`Link::bootstrap_frames`].
    ///
    /// `READY` names Discord's address for resuming. The container gets the
    /// local one instead, or it would reconnect past Lenticel.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if `READY` cannot be read and
    /// [`LinkError::NoSession`] if there is none.
    ///
    /// [`Link::bootstrap_frames`]: super::Link::bootstrap_frames
    pub fn start<'a>(
        &mut self,
        bootstrap: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), LinkError> {
        let mut frames = bootstrap.into_iter();
        let mut ready: Value = parse(frames.next().ok_or(LinkError::NoSession)?)?;
        let address = ready
            .pointer_mut("/d/resume_gateway_url")
            .ok_or_else(|| LinkError::Malformed("READY without resume_gateway_url".to_owned()))?;
        *address = Value::String(self.url.clone());
        self.outbox.push_back(Message::text(write(&ready)?));
        self.outbox.extend(frames.map(Message::text));
        Ok(())
    }

    /// Queues one frame. It is on its way once [`GuestConnection::flush`] or
    /// [`GuestConnection::next`] has run.
    pub fn push(&mut self, frame: impl Into<String>) {
        self.outbox.push_back(Message::text(frame.into()));
    }

    /// Queues a ping numbered `probe`, which comes back as [`GuestEvent::Reached`].
    ///
    /// WebSocket clients answer pings themselves, in order with the frames.
    pub fn probe(&mut self, probe: u64) {
        let payload = probe.to_be_bytes().to_vec();
        self.outbox.push_back(Message::Ping(payload.into()));
    }

    /// Tells the container that its session is gone, so that it identifies again.
    ///
    /// Used when Discord opened a new session.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if the frame cannot be encoded.
    pub fn reset(&mut self) -> Result<(), LinkError> {
        self.outbox
            .push_back(Message::text(ToGuest::SessionLost.write()?));
        Ok(())
    }

    /// Sends everything queued.
    ///
    /// # Errors
    ///
    /// Returns the error of the connection, which is then of no more use.
    pub async fn flush(&mut self) -> Result<(), tungstenite::Error> {
        while let Some(frame) = self.outbox.front() {
            self.socket.feed(frame.clone()).await?;
            let _sent = self.outbox.pop_front();
        }
        self.socket.flush().await
    }

    fn answer(&mut self, text: &str) -> Result<Option<GuestEvent>, LinkError> {
        match GuestFrame::read(text)? {
            GuestFrame::Heartbeat => {
                let ack = ToGuest::HeartbeatAck.write()?;
                self.outbox.push_back(Message::text(ack));
            }
            GuestFrame::Identify(data) => return Ok(Some(GuestEvent::Identified(data.to_owned()))),
            // Its memory may be ahead of the Plot, so it starts over from the bootstrap.
            GuestFrame::Resume => self.reset()?,
            GuestFrame::Command => return Ok(Some(GuestEvent::Forward(text.to_owned()))),
        }
        Ok(None)
    }
}

//! A WebSocket that the container opened to Lenticel instead of its service.

use std::collections::VecDeque;
use std::io;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{WebSocketStream, accept_async};

/// Longest wait for a WebSocket handshake.
const HANDSHAKE: Duration = Duration::from_secs(10);

/// What came from the container.
#[derive(Debug)]
pub(crate) enum FromGuest {
    Text(String),
    /// It has dispatched every frame sent before the probe with this number.
    Reached(u64),
}

/// One connection from the container.
///
/// Every method can be cancelled: a frame that was not sent yet goes out with the next call.
#[derive(Debug)]
pub(crate) struct GuestSocket {
    socket: WebSocketStream<TcpStream>,
    outbox: VecDeque<Message>,
}

impl GuestSocket {
    /// Waits for the container to connect to `listener`.
    ///
    /// Connections that fail to open a WebSocket are ignored.
    pub(crate) async fn accept(listener: &TcpListener) -> io::Result<Self> {
        loop {
            let (stream, _address) = listener.accept().await?;
            match timeout(HANDSHAKE, accept_async(stream)).await {
                Ok(Ok(socket)) => {
                    return Ok(Self {
                        socket,
                        outbox: VecDeque::new(),
                    });
                }
                Ok(Err(error)) => tracing::warn!(%error, "a container failed to connect"),
                Err(_) => tracing::warn!("a container did not finish connecting"),
            }
        }
    }

    /// Next frame of the container, or `None` once the connection is gone.
    pub(crate) async fn next(&mut self) -> Option<FromGuest> {
        loop {
            self.flush().await.ok()?;
            let payload = match self.socket.next().await? {
                Ok(Message::Text(text)) => return Some(FromGuest::Text(text.as_str().to_owned())),
                Ok(Message::Pong(payload)) => payload,
                Ok(Message::Close(_)) | Err(_) => return None,
                Ok(_) => continue,
            };
            if let Ok(probe) = payload.as_ref().try_into() {
                return Some(FromGuest::Reached(u64::from_be_bytes(probe)));
            }
        }
    }

    /// Queues one frame.
    pub(crate) fn push(&mut self, frame: impl Into<String>) {
        self.outbox.push_back(Message::text(frame.into()));
    }

    /// Queues a ping numbered `probe`, which comes back as [`FromGuest::Reached`].
    ///
    /// WebSocket clients answer pings themselves, in order with the frames.
    pub(crate) fn probe(&mut self, probe: u64) {
        let payload = probe.to_be_bytes().to_vec();
        self.outbox.push_back(Message::Ping(payload.into()));
    }

    /// Queues a ping that only shows the container that it is connected.
    pub(crate) fn ping(&mut self) {
        self.outbox.push_back(Message::Ping(Vec::new().into()));
    }

    /// Sends everything queued.
    pub(crate) async fn flush(&mut self) -> Result<(), tungstenite::Error> {
        while let Some(frame) = self.outbox.front() {
            self.socket.feed(frame.clone()).await?;
            let _sent = self.outbox.pop_front();
        }
        self.socket.flush().await
    }
}

//! The Gateway as the container sees it.

use serde_json::Value;

use super::LinkError;
use super::frame::{GuestFrame, ToGuest, parse, write};

/// Heartbeat interval announced to the container, close to Discord's own.
const HEARTBEAT_MS: u64 = 41_250;

/// What the driver has to do for the container.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GuestAction {
    /// Send this text frame to the container.
    Send(String),
    /// The container identified with this data: once a session is open, send it
    /// [`GuestLink::start`], and use the data for a new session if there is none.
    Identified(String),
    /// Pass this frame to Discord if it is connected.
    Forward(String),
}

/// Discord's side of one connection from the container.
///
/// A container knows nothing of Lenticel: it finds a Gateway that always gives
/// it a new session, whose first frames are the saved bootstrap. The real
/// session goes on behind it.
#[derive(Debug, Clone)]
pub struct GuestLink {
    local_url: String,
}

impl GuestLink {
    /// A connection served at `local_url`, which the container also uses when it reconnects.
    #[must_use]
    pub fn new(local_url: impl Into<String>) -> Self {
        Self {
            local_url: local_url.into(),
        }
    }

    /// First frame after the container connects.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if the frame cannot be encoded.
    pub fn greet(&self) -> Result<String, LinkError> {
        ToGuest::Hello {
            interval_ms: HEARTBEAT_MS,
        }
        .write()
    }

    /// Handles one text frame from the container.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] for a frame that is not a Gateway frame.
    pub fn receive(&self, text: &str) -> Result<GuestAction, LinkError> {
        Ok(match GuestFrame::read(text)? {
            GuestFrame::Heartbeat => GuestAction::Send(ToGuest::HeartbeatAck.write()?),
            GuestFrame::Identify(data) => GuestAction::Identified(data.to_owned()),
            // Its memory may be ahead of the Plot, so it starts over from the bootstrap.
            GuestFrame::Resume => GuestAction::Send(self.reset()?),
            GuestFrame::Command => GuestAction::Forward(text.to_owned()),
        })
    }

    /// The frames that open the container's session, from [`Link::bootstrap_frames`].
    ///
    /// `READY` names Discord's address for resuming. The container gets the
    /// local one instead, or it would reconnect past Lenticel.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if `READY` cannot be read.
    ///
    /// [`Link::bootstrap_frames`]: super::Link::bootstrap_frames
    pub fn start<'a>(
        &self,
        bootstrap: impl IntoIterator<Item = &'a str>,
    ) -> Result<Vec<String>, LinkError> {
        let mut frames = bootstrap.into_iter();
        let mut ready: Value = parse(frames.next().ok_or(LinkError::NoSession)?)?;
        let address = ready
            .pointer_mut("/d/resume_gateway_url")
            .ok_or_else(|| LinkError::Malformed("READY without resume_gateway_url".to_owned()))?;
        *address = Value::String(self.local_url.clone());
        let mut opening = vec![write(&ready)?];
        opening.extend(frames.map(str::to_owned));
        Ok(opening)
    }

    /// Tells the container that its session is gone, so that it identifies again.
    ///
    /// The driver sends this when Discord opened a new session.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if the frame cannot be encoded.
    pub fn reset(&self) -> Result<String, LinkError> {
        ToGuest::SessionLost.write()
    }
}

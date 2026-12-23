//! Discord Gateway session: identify, heartbeat, resume, and what to do when it breaks.
//!
//! Follows <https://docs.discord.com/developers/events/gateway>, without
//! transport compression.
//!
//! A session survives connections and runners. Discord sends what a broken connection
//! missed again, but only once: it forgets every event that it sent after a `Resume`, and
//! every event that a heartbeat said was received. It then ends a session that asks for
//! one of them. So each event has to be kept before Discord hears of it: heartbeats name
//! the last one that is ([`Link::kept`]), and a `Resume` waits until all are.
//!
//! A runner that dies between a `Resume` and keeping what it brings loses the session.
//! Nothing can be done about that short moment.

mod frame;
mod guest;
mod pace;
mod session;
mod upstream;

pub use guest::{GuestConnection, GuestEvent, GuestListener};
pub use upstream::{Notice, Stopped, Upstream};

use std::fmt;

use lenticel_core::{ResumePoint, SessionBootstrap, UpstreamCursor};
use serde_json::Value;
use serde_json::value::RawValue;

use frame::{Dispatch, Frame, Outgoing};
use session::Session;

/// Close code for a connection whose session is to be resumed: 1000 and 1001 would end the session.
const KEEP_SESSION: u16 = 4000;

/// Token and `Identify` payload of the bot. The token never appears in [`fmt::Debug`] output.
#[derive(Clone)]
pub struct Identity {
    token: String,
    identify: Box<RawValue>,
}

impl Identity {
    /// Takes the guest's own `Identify` data and puts the real `token` in it.
    ///
    /// Payload compression is turned off, because [`Link`] reads text frames.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if `identify` is not a JSON object.
    pub fn new(token: impl Into<String>, identify: &str) -> Result<Self, LinkError> {
        let token = token.into();
        let mut data: serde_json::Map<String, Value> = frame::parse(identify)?;
        let _placeholder = data.insert("token".to_owned(), Value::String(token.clone()));
        let _wanted = data.insert("compress".to_owned(), Value::Bool(false));
        Ok(Self {
            token,
            identify: frame::raw(&data)?,
        })
    }
}

impl fmt::Debug for Identity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Identity").finish_non_exhaustive()
    }
}

/// Where the next connection goes.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target<'a> {
    /// `Get Gateway Bot` URL, to start a new session. The driver keeps to the identify limits.
    Fresh,
    /// The session's own `resume_gateway_url`.
    Resume(&'a str),
}

/// What the driver has to do, in order.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Send this text frame.
    Send(String),
    /// Call [`Link::heartbeat_due`] every `interval_ms`, the first time after a random part of it.
    StartHeartbeat {
        /// Interval announced by `Hello`.
        interval_ms: u64,
    },
    /// [`Link::bootstrap`] changed: save it before delivering any later [`Action::Deliver`].
    SaveSession(SessionChange),
    /// Pass this bootstrap frame to a container that already got the earlier ones. Not a turn.
    Show(String),
    /// Keep this event; it becomes one turn.
    Deliver(Event),
    /// Keep that the session has moved to this sequence number, which is no event for the container.
    Pass(Passed),
    /// Discord has sent everything that was missed.
    CaughtUp,
    /// Close the connection with `code` and connect again to [`Link::target`].
    Reconnect {
        /// WebSocket close code to send.
        code: u16,
    },
}

/// Why [`Action::SaveSession`] was issued.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionChange {
    /// A new session started: save it under a new `session_epoch`.
    Opened,
    /// The bootstrap frames of the current session grew: keep the `session_epoch`.
    Grew,
}

/// One upstream event, exactly as received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Event {
    seq: u64,
    text: String,
}

impl Event {
    /// Position of the event in its session, as stored in the Plot.
    #[must_use]
    pub fn cursor(&self, session_epoch: u64) -> UpstreamCursor {
        UpstreamCursor::new(session_epoch, session::encode_seq(self.seq))
    }

    /// Original frame to hand to the container.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }
}

/// Position in a session of something that is not a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Passed(u64);

impl Passed {
    /// The position as stored in the Plot.
    #[must_use]
    pub fn cursor(self, session_epoch: u64) -> UpstreamCursor {
        UpstreamCursor::new(session_epoch, session::encode_seq(self.0))
    }
}

/// What a closed connection means for the bot.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AfterClose {
    /// Connect again to [`Link::target`].
    Reconnect,
    /// Discord refuses this bot (token, shard, intents or API version): retrying cannot help.
    GiveUp {
        /// Close code received.
        code: u16,
    },
}

/// Input that the Gateway protocol does not allow.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkError {
    /// Frame, saved session or identify payload that cannot be read.
    Malformed(String),
    /// Event of a session that has not started.
    NoSession,
}

impl fmt::Display for LinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Malformed(reason) => write!(f, "malformed Discord data: {reason}"),
            Self::NoSession => f.write_str("event received before READY"),
        }
    }
}

impl std::error::Error for LinkError {}

/// Whether the last heartbeat was answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pulse {
    Answered,
    Waiting,
}

/// One bot's Gateway session across all of its connections.
#[derive(Debug)]
pub struct Link {
    identity: Identity,
    session: Option<Session>,
    pulse: Pulse,
}

impl Link {
    /// A bot with no session yet.
    #[must_use]
    pub const fn new(identity: Identity) -> Self {
        Self {
            identity,
            session: None,
            pulse: Pulse::Answered,
        }
    }

    /// Takes over the session a dead runner saved, from the last event it kept.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if the saved session is not one that [`Link::bootstrap`] wrote.
    pub fn restore(identity: Identity, saved: ResumePoint<'_>) -> Result<Self, LinkError> {
        Ok(Self {
            identity,
            session: Some(Session::restore(saved)?),
            pulse: Pulse::Answered,
        })
    }

    /// Where to connect next.
    #[must_use]
    pub fn target(&self) -> Target<'_> {
        self.session.as_ref().map_or(Target::Fresh, |session| {
            Target::Resume(session.resume_url())
        })
    }

    /// Saved form of the current session under `session_epoch`, if one is open.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if the session cannot be encoded.
    pub fn bootstrap(&self, session_epoch: u64) -> Result<Option<SessionBootstrap>, LinkError> {
        self.session
            .as_ref()
            .map(|session| session.save(session_epoch))
            .transpose()
    }

    /// Frames that rebuild a new container's cache, in order: `READY`, then the guilds it listed.
    pub fn bootstrap_frames(&self) -> impl Iterator<Item = &str> {
        self.session.iter().flat_map(Session::frames)
    }

    /// The session is kept up to `cursor`, so Discord may forget what came before.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if the cursor is not one of [`Event::cursor`].
    pub fn kept(&mut self, cursor: &UpstreamCursor) -> Result<(), LinkError> {
        self.session
            .as_mut()
            .map_or(Ok(()), |session| session.keep(cursor.cursor()))
    }

    /// Whether nothing would be lost if Discord forgot all it has sent. Only then may the
    /// driver connect again.
    #[must_use]
    pub fn is_all_kept(&self) -> bool {
        self.session.as_ref().is_none_or(Session::is_all_kept)
    }

    /// Handles one text frame from Discord.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError`] for a frame the protocol does not allow; the driver
    /// closes the connection and reconnects.
    pub fn receive(&mut self, text: &str) -> Result<Vec<Action>, LinkError> {
        match Frame::read(text)? {
            Frame::Hello { interval_ms } => self.greet(interval_ms),
            Frame::Dispatch(dispatch) => self.dispatch(&dispatch, text),
            Frame::HeartbeatRequest => Ok(vec![self.beat()?]),
            Frame::HeartbeatAck => {
                self.pulse = Pulse::Answered;
                Ok(Vec::new())
            }
            Frame::Reconnect | Frame::SessionPaused => {
                Ok(vec![Action::Reconnect { code: KEEP_SESSION }])
            }
            Frame::SessionLost => {
                tracing::warn!("Discord ended the session: events since the last one are lost");
                self.session = None;
                Ok(vec![Action::Reconnect { code: KEEP_SESSION }])
            }
            Frame::Other => Ok(Vec::new()),
        }
    }

    /// The heartbeat timer fired: beat again, or give up on a connection that stopped answering.
    ///
    /// # Errors
    ///
    /// Returns [`LinkError::Malformed`] if the frame cannot be encoded.
    pub fn heartbeat_due(&mut self) -> Result<Action, LinkError> {
        match self.pulse {
            Pulse::Answered => {
                self.pulse = Pulse::Waiting;
                self.beat()
            }
            Pulse::Waiting => Ok(Action::Reconnect { code: KEEP_SESSION }),
        }
    }

    /// The connection ended, with Discord's close `code` if it sent one.
    pub fn closed(&mut self, code: Option<u16>) -> AfterClose {
        match code {
            Some(code @ (4004 | 4010..=4014)) => return AfterClose::GiveUp { code },
            // Invalid sequence number, session timed out: only a new session helps.
            Some(code @ (4007 | 4009)) => {
                tracing::warn!(
                    code,
                    "Discord ended the session: events since the last one are lost"
                );
                self.session = None;
            }
            Some(_) | None => {}
        }
        AfterClose::Reconnect
    }

    fn greet(&mut self, interval_ms: u64) -> Result<Vec<Action>, LinkError> {
        self.pulse = Pulse::Answered;
        let opening = match &self.session {
            None => Outgoing::Identify(&self.identity.identify),
            Some(session) => Outgoing::Resume {
                token: &self.identity.token,
                session_id: session.id(),
                seq: session.last_seq(),
            },
        };
        Ok(vec![
            Action::StartHeartbeat { interval_ms },
            Action::Send(opening.write()?),
        ])
    }

    fn dispatch(&mut self, dispatch: &Dispatch<'_>, text: &str) -> Result<Vec<Action>, LinkError> {
        if dispatch.name() == "READY" {
            self.session = Some(Session::open(dispatch, text)?);
            return Ok(vec![Action::SaveSession(SessionChange::Opened)]);
        }
        let session = self.session.as_mut().ok_or(LinkError::NoSession)?;
        let is_new = session.advance(dispatch.seq());
        if dispatch.name() == "RESUMED" {
            let passed = is_new.then_some(Action::Pass(Passed(dispatch.seq())));
            return Ok(passed.into_iter().chain([Action::CaughtUp]).collect());
        }
        if !is_new {
            return Ok(Vec::new());
        }
        Ok(match session.absorb(dispatch, text)? {
            session::Absorbed::New => vec![
                Action::SaveSession(SessionChange::Grew),
                Action::Show(text.to_owned()),
                Action::Pass(Passed(dispatch.seq())),
            ],
            session::Absorbed::Known => vec![Action::Pass(Passed(dispatch.seq()))],
            session::Absorbed::No => vec![Action::Deliver(Event {
                seq: dispatch.seq(),
                text: text.to_owned(),
            })],
        })
    }

    fn beat(&self) -> Result<Action, LinkError> {
        let seq = self.session.as_ref().and_then(Session::last_kept);
        Ok(Action::Send(Outgoing::Heartbeat(seq).write()?))
    }
}

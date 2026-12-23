//! Gateway frames as JSON.

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::LinkError;

fn malformed(error: impl std::fmt::Display) -> LinkError {
    LinkError::Malformed(error.to_string())
}

pub(super) fn parse<T: DeserializeOwned>(text: &str) -> Result<T, LinkError> {
    serde_json::from_str(text).map_err(malformed)
}

pub(super) fn raw(value: &impl Serialize) -> Result<Box<RawValue>, LinkError> {
    serde_json::value::to_raw_value(value).map_err(malformed)
}

pub(super) fn write(value: &impl Serialize) -> Result<String, LinkError> {
    serde_json::to_string(value).map_err(malformed)
}

#[derive(Deserialize)]
struct Envelope<'a> {
    op: u8,
    #[serde(borrow, default)]
    d: Option<&'a RawValue>,
    #[serde(default)]
    s: Option<u64>,
    #[serde(borrow, default)]
    t: Option<std::borrow::Cow<'a, str>>,
}

#[derive(Serialize, Deserialize)]
struct Hello {
    heartbeat_interval: u64,
}

/// A frame from Discord, by what it asks for.
#[derive(Debug)]
pub(super) enum Frame<'a> {
    Dispatch(Dispatch<'a>),
    HeartbeatRequest,
    HeartbeatAck,
    Hello {
        interval_ms: u64,
    },
    /// Discord wants the connection moved; the session goes on.
    Reconnect,
    /// Invalid Session that may still be resumed.
    SessionPaused,
    /// Invalid Session that is gone.
    SessionLost,
    /// An opcode this version does not know, which clients ignore.
    Other,
}

impl<'a> Frame<'a> {
    pub(super) fn read(text: &'a str) -> Result<Self, LinkError> {
        let Envelope { op, d, s, t } = serde_json::from_str(text).map_err(malformed)?;
        let data = d.map_or("null", RawValue::get);
        Ok(match op {
            0 => {
                let (Some(seq), Some(name)) = (s, t) else {
                    return Err(malformed("dispatch without s or t"));
                };
                Self::Dispatch(Dispatch { seq, name, data })
            }
            1 => Self::HeartbeatRequest,
            7 => Self::Reconnect,
            9 if data == "true" => Self::SessionPaused,
            9 => Self::SessionLost,
            10 => Self::Hello {
                interval_ms: parse::<Hello>(data)?.heartbeat_interval,
            },
            11 => Self::HeartbeatAck,
            _ => Self::Other,
        })
    }
}

/// One numbered event of a session.
#[derive(Debug)]
pub(super) struct Dispatch<'a> {
    seq: u64,
    name: std::borrow::Cow<'a, str>,
    data: &'a str,
}

impl Dispatch<'_> {
    pub(super) const fn seq(&self) -> u64 {
        self.seq
    }

    pub(super) fn name(&self) -> &str {
        &self.name
    }

    pub(super) fn data<T: DeserializeOwned>(&self) -> Result<T, LinkError> {
        parse(self.data)
    }
}

/// A frame from the container, by who answers it.
#[derive(Debug)]
pub(super) enum GuestFrame<'a> {
    Heartbeat,
    Identify(&'a str),
    Resume,
    /// Presence, voice state, member requests and the like: for Discord itself.
    Command,
}

impl<'a> GuestFrame<'a> {
    pub(super) fn read(text: &'a str) -> Result<Self, LinkError> {
        let envelope: Envelope<'a> = serde_json::from_str(text).map_err(malformed)?;
        Ok(match envelope.op {
            1 => Self::Heartbeat,
            2 => Self::Identify(envelope.d.map_or("null", RawValue::get)),
            6 => Self::Resume,
            _ => Self::Command,
        })
    }
}

/// A frame to the container that Lenticel writes itself.
#[derive(Debug, Clone, Copy)]
pub(super) enum ToGuest {
    Hello { interval_ms: u64 },
    HeartbeatAck,
    SessionLost,
}

impl ToGuest {
    pub(super) fn write(self) -> Result<String, LinkError> {
        match self {
            Self::Hello { interval_ms } => write(&Out {
                op: 10,
                d: Hello {
                    heartbeat_interval: interval_ms,
                },
            }),
            Self::HeartbeatAck => write(&Out { op: 11, d: () }),
            Self::SessionLost => write(&Out { op: 9, d: false }),
        }
    }
}

#[derive(Serialize)]
struct Out<T> {
    op: u8,
    d: T,
}

/// A frame to Discord.
#[derive(Debug)]
pub(super) enum Outgoing<'a> {
    Heartbeat(Option<u64>),
    Identify(&'a RawValue),
    Resume {
        token: &'a str,
        session_id: &'a str,
        seq: u64,
    },
}

impl Outgoing<'_> {
    pub(super) fn write(&self) -> Result<String, LinkError> {
        #[derive(Serialize)]
        struct Resume<'a> {
            token: &'a str,
            session_id: &'a str,
            seq: u64,
        }
        match *self {
            Self::Heartbeat(seq) => write(&Out { op: 1, d: seq }),
            Self::Identify(identify) => write(&Out { op: 2, d: identify }),
            Self::Resume {
                token,
                session_id,
                seq,
            } => write(&Out {
                op: 6,
                d: Resume {
                    token,
                    session_id,
                    seq,
                },
            }),
        }
    }
}

//! One Gateway session and its saved form.

use std::collections::{BTreeMap, BTreeSet};

use lenticel_core::{ResumePoint, SessionBootstrap};
use serde::{Deserialize, Serialize};

use super::LinkError;
use super::frame::{Dispatch, Frame, parse, write};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Address {
    session_id: String,
    resume_gateway_url: String,
}

#[derive(Deserialize)]
struct Ready {
    #[serde(flatten)]
    address: Address,
    #[serde(default)]
    guilds: Vec<Guild>,
}

#[derive(Deserialize)]
struct Guild {
    id: String,
}

/// Whether an event belongs to the bootstrap frames instead of the event stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Absorbed {
    /// First sight of a guild that `READY` announced.
    New,
    /// Replay of a frame that is already saved.
    Known,
    /// An ordinary event.
    No,
}

/// A started session.
///
/// After `READY`, Discord sends one `GUILD_CREATE` for each guild it listed.
/// These describe the bot's starting state, not something that happened, so
/// they join the bootstrap frames and never become turns. The decision depends
/// only on saved frames: a replay after a crash must sort every event the same
/// way, or a guild would stand before the interrupted event it did not precede
/// the first time.
#[derive(Debug)]
pub(super) struct Session {
    address: Address,
    opened_at: u64,
    last_seq: u64,
    /// Last sequence number that outlives the runner, once `READY` does.
    last_kept: Option<u64>,
    /// `READY` and the guilds, by sequence number.
    frames: BTreeMap<u64, String>,
    /// Guilds that `READY` announced and that have not arrived.
    awaited: BTreeSet<String>,
}

pub(super) fn encode_seq(seq: u64) -> Vec<u8> {
    seq.to_string().into_bytes()
}

fn decode_seq(bytes: &[u8]) -> Result<u64, LinkError> {
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| LinkError::Malformed("saved cursor is not a sequence number".to_owned()))
}

fn decode_text(bytes: &[u8]) -> Result<&str, LinkError> {
    std::str::from_utf8(bytes).map_err(|error| LinkError::Malformed(error.to_string()))
}

/// Reads what [`Session::save`] wrote: `READY`, then the guilds.
pub(super) fn saved_frames(bundle: &[u8]) -> Result<Vec<String>, LinkError> {
    parse(decode_text(bundle)?)
}

impl Session {
    pub(super) fn open(ready: &Dispatch<'_>, text: &str) -> Result<Self, LinkError> {
        let Ready { address, guilds } = ready.data()?;
        Ok(Self {
            address,
            opened_at: ready.seq(),
            last_seq: ready.seq(),
            last_kept: None,
            frames: BTreeMap::from([(ready.seq(), text.to_owned())]),
            awaited: guilds.into_iter().map(|guild| guild.id).collect(),
        })
    }

    /// Rebuilds the session from its saved frames, positioned at the saved cursor.
    pub(super) fn restore(saved: ResumePoint<'_>) -> Result<Self, LinkError> {
        let frames = saved_frames(saved.bootstrap_frame_bundle())?;
        let mut frames = frames.iter();
        let mut session = match frames.next().map(|text| (Frame::read(text), text)) {
            Some((Ok(Frame::Dispatch(ready)), text)) => Self::open(&ready, text)?,
            _ => {
                return Err(LinkError::Malformed(
                    "saved session has no READY".to_owned(),
                ));
            }
        };
        for text in frames {
            if let Frame::Dispatch(guild) = Frame::read(text)? {
                let _absorbed = session.absorb(&guild, text)?;
            }
        }
        session.last_seq = decode_seq(saved.cursor())?;
        session.last_kept = Some(session.last_seq);
        Ok(session)
    }

    pub(super) fn save(&self, session_epoch: u64) -> Result<SessionBootstrap, LinkError> {
        let frames: Vec<&str> = self.frames().collect();
        Ok(SessionBootstrap::new(
            session_epoch,
            write(&self.address)?.into_bytes(),
            encode_seq(self.opened_at),
            write(&frames)?.into_bytes(),
        ))
    }

    pub(super) fn id(&self) -> &str {
        &self.address.session_id
    }

    pub(super) fn resume_url(&self) -> &str {
        &self.address.resume_gateway_url
    }

    pub(super) const fn last_seq(&self) -> u64 {
        self.last_seq
    }

    pub(super) const fn last_kept(&self) -> Option<u64> {
        self.last_kept
    }

    pub(super) fn is_all_kept(&self) -> bool {
        self.last_kept == Some(self.last_seq)
    }

    pub(super) fn keep(&mut self, cursor: &[u8]) -> Result<(), LinkError> {
        self.last_kept = self.last_kept.max(Some(decode_seq(cursor)?));
        Ok(())
    }

    pub(super) fn frames(&self) -> impl Iterator<Item = &str> {
        self.frames.values().map(String::as_str)
    }

    /// Moves to `seq`, or reports that it was already received.
    pub(super) const fn advance(&mut self, seq: u64) -> bool {
        let is_new = seq > self.last_seq;
        if is_new {
            self.last_seq = seq;
        }
        is_new
    }

    pub(super) fn absorb(
        &mut self,
        dispatch: &Dispatch<'_>,
        text: &str,
    ) -> Result<Absorbed, LinkError> {
        if self.frames.contains_key(&dispatch.seq()) {
            return Ok(Absorbed::Known);
        }
        if dispatch.name() != "GUILD_CREATE" {
            return Ok(Absorbed::No);
        }
        let Guild { id } = dispatch.data()?;
        if !self.awaited.remove(&id) {
            return Ok(Absorbed::No);
        }
        let _absent = self.frames.insert(dispatch.seq(), text.to_owned());
        Ok(Absorbed::New)
    }
}

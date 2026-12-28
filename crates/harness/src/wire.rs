//! Frames between [`crate::RemotePlot`] and [`crate::serve`].
//!
//! A frame is a big-endian `u32` length and a postcard body. The client sends a
//! [`Request`]; the daemon answers with the `Result` that the matching
//! [`lenticel_core::PlotStore`] method returned.

use std::collections::BTreeSet;
use std::io::{self, Read, Write};
use std::time::Duration;

use lenticel_core::{
    Arrival, CursorAdvance, Draft, EffectKey, EffectOccurrence, EffectSlot, FencedCommand,
    Generation, Holder, InputPos, Job, JobEnd, JobId, Offer, PlotError, RecordedOutcome,
    SessionBootstrap, TurnId, TurnOrigin, TurnTrigger, UpstreamCursor,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// Largest accepted body, so a damaged length cannot ask for the whole memory.
const MAX_BODY: u32 = 64 << 20;

/// One [`lenticel_core::PlotStore`] call.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Request {
    Claim,
    VerifyGeneration(Generation),
    NextJob(Generation),
    OpenTurn {
        generation: Generation,
        expected_pos: InputPos,
        trigger: TurnTrigger,
    },
    SaveSessionBootstrap {
        generation: Generation,
        bootstrap: SessionBootstrap,
    },
    Receive {
        generation: Generation,
        arrival: Arrival,
    },
    AdvanceLevel0Cursor {
        generation: Generation,
        advance: Advance,
        cursor: UpstreamCursor,
    },
    Read(Vec<u8>),
    RecordIntent {
        generation: Generation,
        slot: EffectSlot,
    },
    PrepareAmbiguousRetry {
        generation: Generation,
        slot: EffectSlot,
    },
    RecordOutcome {
        generation: Generation,
        slot: EffectSlot,
        outcome: RecordedOutcome,
    },
    CommitTurn {
        generation: Generation,
        turn: TurnId,
        advance: Advance,
        origin: Origin,
        consumed: BTreeSet<(EffectKey, EffectOccurrence)>,
        draft: Draft,
    },
    SkipPoisonTurn {
        generation: Generation,
        turn: TurnId,
        advance: Advance,
        origin: Origin,
    },
    ExecuteFenced {
        generation: Generation,
        command: FencedCommand,
    },
    /// A call of [`lenticel_core::Board`] instead.
    Board(BoardRequest),
    /// A call of [`lenticel_core::Jobs`] instead.
    Jobs(JobRequest),
    /// A call of [`lenticel_core::Lease`] instead.
    Lease(LeaseRequest),
}

/// One [`lenticel_core::Lease`] call.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) enum LeaseRequest {
    Hold(Holder, Duration),
    Release(Holder),
}

/// One [`lenticel_core::Board`] call.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum BoardRequest {
    Known(Vec<[u8; 32]>),
    Leave(Offer),
    Offers,
    Remove([u8; 32]),
    Post(Vec<u8>),
    Notice,
}

/// One [`lenticel_core::Jobs`] call.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum JobRequest {
    Leave(Job),
    Find(JobId),
    Forget(JobId),
}

/// Ends of a [`lenticel_core::CursorAdvance`], which the daemon validates again.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub(crate) struct Advance {
    expected: InputPos,
    next: InputPos,
}

impl Advance {
    pub(crate) const fn new(expected: InputPos, next: InputPos) -> Self {
        Self { expected, next }
    }

    pub(crate) fn checked(self) -> Result<CursorAdvance, PlotError> {
        CursorAdvance::try_new(self.expected, self.next)
    }
}

/// Owned [`TurnOrigin`].
#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Origin {
    Upstream(UpstreamCursor),
    Internal,
    Job(JobId, JobEnd),
}

impl Origin {
    pub(crate) const fn borrowed(&self) -> TurnOrigin<'_> {
        match self {
            Self::Upstream(cursor) => TurnOrigin::Upstream(cursor),
            Self::Internal => TurnOrigin::Internal,
            Self::Job(id, end) => TurnOrigin::Job(id, end),
        }
    }
}

fn invalid(reason: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

pub(crate) fn send<T: Serialize>(mut to: impl Write, message: &T) -> io::Result<()> {
    let body = postcard::to_stdvec(message).map_err(invalid)?;
    let length = u32::try_from(body.len())
        .ok()
        .filter(|length| *length <= MAX_BODY)
        .ok_or_else(|| invalid("frame too large"))?;
    to.write_all(&length.to_be_bytes())?;
    to.write_all(&body)?;
    to.flush()
}

pub(crate) fn receive<T: DeserializeOwned>(mut from: impl Read) -> io::Result<T> {
    let mut length = [0; 4];
    from.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length);
    if length > MAX_BODY {
        return Err(invalid("frame too large"));
    }
    let mut body = vec![0; usize::try_from(length).map_err(invalid)?];
    from.read_exact(&mut body)?;
    postcard::from_bytes(&body).map_err(invalid)
}

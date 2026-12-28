//! Core state machine and storage boundary for Lenticel.
//!
//! Lenticel makes an unmodified container's boundary durable rather than
//! replicating its heap. Each container start claims a fresh monotonic
//! [`Generation`], durably opens one inbound event at a time as a turn
//! ([`TurnId`], [`TurnTrigger`]) before delivering it, stages database mutations in a
//! private [`Draft`], journals outbound requests by canonical fingerprint and
//! occurrence as [`EffectRecord`]s, and commits
//! `(draft, expected_pos -> next_pos, TurnOrigin)` atomically through
//! [`PlotStore`].

mod board;
mod draft;
mod effect;
mod fence;
mod inbox;
mod job;
mod lease;
mod memory;
mod moment;
mod plot;
mod state;
mod turn;

pub use board::{Board, BoardError, MOST_OFFERS, Offer};
pub use draft::{Draft, DraftArithError, DraftEntry, KeyExpiry, WriteOp, WriteOpRef};
pub use effect::{
    AmbiguousPolicy, EffectKey, EffectOccurrence, EffectRecord, EffectSlot, FailureKind,
    IntentOutcome, MismatchPolicy, RecordedOutcome, RecordedResponse, ReplayDecision,
    decide_turn_replay,
};
pub use fence::{
    Generation, GenerationOverflow, InputPos, ResumePoint, SessionBootstrap, TurnId, TurnOrigin,
    TurnOverflow, UpstreamCursor,
};
pub use inbox::{Arrival, Identity, KnownEvent, Receipt, ReceivedEvent, Reception};
pub use job::{Job, JobEnd, JobError, JobId, JobState, Jobs};
pub use lease::{Held, Holder, Lease, LeaseError, MemoryLease};
pub use memory::MemoryPlot;
pub use moment::without_now;
pub use plot::{
    CursorAdvance, FencedCommand, FencedReply, PlotError, PlotSnapshot, PlotStore, TurnCommit,
};
pub use state::PlotState;
pub use turn::{OpenTurn, OpenedTurn, TurnNumber, TurnTrigger};

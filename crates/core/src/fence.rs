//! Monotonic fencing tokens, logical cursors, turn IDs and split session state.

use std::fmt;
use std::num::NonZeroU64;

use crate::job::{JobEnd, JobId};

/// Error returned when a [`Generation`] reaches `u64::MAX` and cannot advance.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GenerationOverflow;

impl fmt::Display for GenerationOverflow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("worker generation counter overflowed u64::MAX")
    }
}

impl std::error::Error for GenerationOverflow {}

/// Error returned when a [`TurnId`] reaches `u64::MAX` and cannot advance.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnOverflow;

impl fmt::Display for TurnOverflow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("turn identifier counter overflowed u64::MAX")
    }
}

impl std::error::Error for TurnOverflow {}

/// Monotonic fencing token identifying a single container instance owning a Plot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Generation(NonZeroU64);

impl Generation {
    /// First generation assigned when a Plot is claimed for the first time.
    pub const INITIAL: Self = Self(NonZeroU64::MIN);

    /// Wraps a non-zero integer as a generation token.
    #[must_use]
    pub const fn new(raw: NonZeroU64) -> Self {
        Self(raw)
    }

    /// Wraps `raw` as a generation token, returning `None` when `raw` is zero.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Option<Self> {
        match NonZeroU64::new(raw) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// Underlying integer value of this generation.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Next consecutive generation token.
    ///
    /// # Errors
    ///
    /// Returns [`GenerationOverflow`] if this generation is `u64::MAX`.
    pub const fn next(self) -> Result<Self, GenerationOverflow> {
        match self.0.checked_add(1) {
            Some(next) => Ok(Self(next)),
            None => Err(GenerationOverflow),
        }
    }
}

impl fmt::Display for Generation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "gen:{}", self.0)
    }
}

/// Monotonic logical cursor over events committed by Lenticel's Connection port.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct InputPos(u64);

impl InputPos {
    /// Stream origin before any turn has committed.
    pub const ZERO: Self = Self(0);

    /// Wraps a raw monotonic logical stream position.
    #[must_use]
    pub const fn new(offset: u64) -> Self {
        Self(offset)
    }

    /// Raw cursor integer.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }

    /// Advances the cursor by `steps` (`None` on `u64::MAX` overflow).
    #[must_use]
    pub const fn advance(self, steps: NonZeroU64) -> Option<Self> {
        match self.0.checked_add(steps.get()) {
            Some(next) => Some(Self(next)),
            None => None,
        }
    }
}

impl fmt::Display for InputPos {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "pos:{}", self.0)
    }
}

/// Identifier of one recovery turn (an inbound event and everything it causes).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TurnId(NonZeroU64);

impl TurnId {
    /// Identifier of the first turn processed on a Plot.
    pub const FIRST: Self = Self(NonZeroU64::MIN);

    /// Wraps a non-zero integer as a turn identifier.
    #[must_use]
    pub const fn new(raw: NonZeroU64) -> Self {
        Self(raw)
    }

    /// Wraps `raw` as a turn identifier, returning `None` when `raw` is zero.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Option<Self> {
        match NonZeroU64::new(raw) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }

    /// Identifier of the turn that starts right after `committed`.
    ///
    /// # Errors
    ///
    /// Returns [`TurnOverflow`] if `committed` is `u64::MAX`.
    pub const fn after(committed: InputPos) -> Result<Self, TurnOverflow> {
        match NonZeroU64::MIN.checked_add(committed.get()) {
            Some(next) => Ok(Self(next)),
            None => Err(TurnOverflow),
        }
    }

    /// Underlying integer value of this turn identifier.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0.get()
    }

    /// Next consecutive turn identifier.
    ///
    /// # Errors
    ///
    /// Returns [`TurnOverflow`] if this turn identifier is `u64::MAX`.
    pub const fn next(self) -> Result<Self, TurnOverflow> {
        match self.0.checked_add(1) {
            Some(next) => Ok(Self(next)),
            None => Err(TurnOverflow),
        }
    }
}

impl fmt::Display for TurnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "turn:{}", self.0)
    }
}

/// Durable Connection-port session identity, session-start cursor and bootstrap cache frames.
///
/// `initial_cursor` records the upstream sequence position where this
/// `session_epoch` opened, and is immutable for the lifetime of `session_epoch`.
/// If the runner crashes before any turn in `session_epoch` commits, the next
/// runner resumes from `initial_cursor` rather than losing queued events or
/// sending a stale cursor from an earlier epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SessionBootstrap {
    session_epoch: u64,
    upstream_session_id: Vec<u8>,
    initial_cursor: Vec<u8>,
    bootstrap_frame_bundle: Vec<u8>,
}

impl SessionBootstrap {
    /// Creates durable session identity, starting cursor and bootstrap state for an external session.
    #[must_use]
    pub const fn new(
        session_epoch: u64,
        upstream_session_id: Vec<u8>,
        initial_cursor: Vec<u8>,
        bootstrap_frame_bundle: Vec<u8>,
    ) -> Self {
        Self {
            session_epoch,
            upstream_session_id,
            initial_cursor,
            bootstrap_frame_bundle,
        }
    }

    /// Monotonic epoch incremented whenever the upstream service establishes a fresh session.
    #[must_use]
    pub const fn session_epoch(&self) -> u64 {
        self.session_epoch
    }

    /// Protocol-specific session identifier (for example Discord `session_id`).
    #[must_use]
    pub fn upstream_session_id(&self) -> &[u8] {
        &self.upstream_session_id
    }

    /// Upstream cursor at the moment `session_epoch` opened (used before any turn in this epoch commits).
    #[must_use]
    pub fn initial_cursor(&self) -> &[u8] {
        &self.initial_cursor
    }

    /// Serialized bootstrap frames (or object-store key) replayed to warm a fresh container.
    #[must_use]
    pub fn bootstrap_frame_bundle(&self) -> &[u8] {
        &self.bootstrap_frame_bundle
    }
}

/// Upstream resume position of a committed event, tagged with its `session_epoch`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct UpstreamCursor {
    session_epoch: u64,
    cursor: Vec<u8>,
}

impl UpstreamCursor {
    /// Pairs an upstream resume token/sequence with the `session_epoch` it belongs to.
    #[must_use]
    pub const fn new(session_epoch: u64, cursor: Vec<u8>) -> Self {
        Self {
            session_epoch,
            cursor,
        }
    }

    /// Session epoch in which `cursor` is valid.
    #[must_use]
    pub const fn session_epoch(&self) -> u64 {
        self.session_epoch
    }

    /// Protocol-specific resume token or sequence bytes of the committed event.
    #[must_use]
    pub fn cursor(&self) -> &[u8] {
        &self.cursor
    }
}

/// Mandatory declaration of whether a committing turn came from an upstream session event.
///
/// Requiring `TurnOrigin` explicitly in [`crate::TurnCommit::new`] prevents callers
/// from accidentally omitting an [`UpstreamCursor`] and re-delivering an already
/// committed upstream event after a resume.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TurnOrigin<'a> {
    /// Turn came from an upstream session event; commit advances the stored [`UpstreamCursor`].
    Upstream(&'a UpstreamCursor),
    /// Turn came from an internal trigger (such as a local timer or HTTP webhook) with no upstream session cursor.
    Internal,
    /// Turn did a job that another program left; the write that ends the turn leaves this end of it.
    Job(&'a JobId, &'a JobEnd),
}

impl<'a> TurnOrigin<'a> {
    /// The job that the turn did, if it did one.
    #[must_use]
    pub const fn job(self) -> Option<&'a JobId> {
        match self {
            Self::Job(id, _) => Some(id),
            Self::Upstream(_) | Self::Internal => None,
        }
    }
}

/// Resolved upstream session resume coordinates computed from [`crate::PlotSnapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResumePoint<'a> {
    session_epoch: u64,
    upstream_session_id: &'a [u8],
    cursor: &'a [u8],
    bootstrap_frame_bundle: &'a [u8],
}

impl<'a> ResumePoint<'a> {
    /// Builds a resolved resume coordinate view.
    #[must_use]
    pub const fn new(
        session_epoch: u64,
        upstream_session_id: &'a [u8],
        cursor: &'a [u8],
        bootstrap_frame_bundle: &'a [u8],
    ) -> Self {
        Self {
            session_epoch,
            upstream_session_id,
            cursor,
            bootstrap_frame_bundle,
        }
    }

    /// Active upstream session epoch.
    #[must_use]
    pub const fn session_epoch(self) -> u64 {
        self.session_epoch
    }

    /// Session identifier to send in upstream `RESUME`.
    #[must_use]
    pub const fn upstream_session_id(self) -> &'a [u8] {
        self.upstream_session_id
    }

    /// Exact upstream cursor to resume from (`UpstreamCursor` if matching epoch, else `SessionBootstrap::initial_cursor`).
    #[must_use]
    pub const fn cursor(self) -> &'a [u8] {
        self.cursor
    }

    /// Bootstrap frames to warm the guest container before delivering resumed events.
    #[must_use]
    pub const fn bootstrap_frame_bundle(self) -> &'a [u8] {
        self.bootstrap_frame_bundle
    }
}

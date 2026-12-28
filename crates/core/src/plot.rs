//! Narrow storage contract (`PlotStore`) connecting Lenticel to a backing database.

use std::collections::BTreeSet;
use std::fmt;

use crate::draft::{Draft, DraftArithError, DraftEntry, WriteOp};
use crate::effect::{EffectKey, EffectOccurrence, EffectSlot, IntentOutcome, RecordedOutcome};
use crate::fence::{
    Generation, InputPos, ResumePoint, SessionBootstrap, TurnId, TurnOrigin, UpstreamCursor,
};
use crate::inbox::{Arrival, KnownEvent, ReceivedEvent, Reception};
use crate::job::{Job, JobId};
use crate::turn::{OpenTurn, OpenedTurn, TurnTrigger};

/// Atomic Level-0 command executed on the Plot behind the [`Generation`] fence.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum FencedCommand {
    /// Key-value put (with [`crate::KeyExpiry`]) or delete.
    Write(WriteOp),
    /// Atomic signed 64-bit decimal counter addition (`INCR` / `INCRBY` / `DECRBY`), preserving TTL.
    AddI64 {
        /// Key bytes within the Plot.
        key: Vec<u8>,
        /// Signed delta added to the current integer (0 if absent).
        delta: i64,
    },
    /// Protocol-native atomic command (such as RESP `HSET`, `ZADD`, `LPUSH`, `SET NX`)
    /// executed directly on the backing store behind the generation check.
    Native {
        /// Protocol identifier (for example `"resp"` or `"graph"`).
        protocol: String,
        /// Tokenized arguments or encoded command payload.
        args: Vec<Vec<u8>>,
    },
}

/// Result returned by [`PlotStore::execute_fenced`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum FencedReply {
    /// Mutation applied with no scalar return value.
    Applied,
    /// Atomic integer result (for example the post-increment sum of `AddI64`).
    Integer(i64),
    /// Optional value bytes returned by the command.
    Bytes(Option<Vec<u8>>),
    /// Protocol-encoded reply frame returned by `FencedCommand::Native`.
    Native(Vec<u8>),
}

/// Durable boundary state returned when a new worker container claims a Plot.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct PlotSnapshot {
    generation: Generation,
    input_pos: InputPos,
    open_turn: Option<OpenTurn>,
    session_bootstrap: Option<SessionBootstrap>,
    upstream_cursor: Option<UpstreamCursor>,
    inbox: Vec<ReceivedEvent>,
    known: Vec<KnownEvent>,
}

impl PlotSnapshot {
    /// Creates a snapshot of the Plot's control metadata after fencing a new generation.
    #[must_use]
    pub const fn new(
        generation: Generation,
        input_pos: InputPos,
        open_turn: Option<OpenTurn>,
    ) -> Self {
        Self {
            generation,
            input_pos,
            open_turn,
            session_bootstrap: None,
            upstream_cursor: None,
            inbox: Vec::new(),
            known: Vec::new(),
        }
    }

    /// Attaches durable Connection-port session bootstrap and committed upstream cursor state.
    #[must_use]
    pub fn with_session_state(
        mut self,
        session_bootstrap: Option<SessionBootstrap>,
        upstream_cursor: Option<UpstreamCursor>,
    ) -> Self {
        self.session_bootstrap = session_bootstrap;
        self.upstream_cursor = upstream_cursor;
        self
    }

    /// Attaches the received events whose turns have not ended, oldest first.
    #[must_use]
    pub fn with_inbox(mut self, inbox: Vec<ReceivedEvent>) -> Self {
        self.inbox = inbox;
        self
    }

    /// Attaches the events that upstream may send again, those to forget first at the front.
    #[must_use]
    pub fn with_known(mut self, known: Vec<KnownEvent>) -> Self {
        self.known = known;
        self
    }

    /// The events that upstream may send again, for the state that remembers them from now on.
    pub(crate) fn take_known(&mut self) -> Vec<KnownEvent> {
        std::mem::take(&mut self.known)
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        Generation,
        InputPos,
        Option<OpenTurn>,
        Option<SessionBootstrap>,
        Option<UpstreamCursor>,
        Vec<ReceivedEvent>,
    ) {
        (
            self.generation,
            self.input_pos,
            self.open_turn,
            self.session_bootstrap,
            self.upstream_cursor,
            self.inbox,
        )
    }

    /// Received events whose turns have not ended, oldest first. Upstream will not send them again.
    #[must_use]
    pub fn inbox(&self) -> &[ReceivedEvent] {
        &self.inbox
    }

    /// Newly granted fencing generation owned exclusively by this container lifecycle.
    #[must_use]
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// Last durably committed logical input stream position.
    #[must_use]
    pub const fn input_pos(&self) -> InputPos {
        self.input_pos
    }

    /// Turn an earlier container opened at `input_pos + 1` and did not finish, if any.
    ///
    /// Its effect journal is handed out only by [`PlotStore::open_turn`], after
    /// checking that the event being delivered is the same one.
    #[must_use]
    pub const fn open_turn(&self) -> Option<&OpenTurn> {
        self.open_turn.as_ref()
    }

    /// Durable upstream session identity, starting cursor and bootstrap frames, if any.
    #[must_use]
    pub const fn session_bootstrap(&self) -> Option<&SessionBootstrap> {
        self.session_bootstrap.as_ref()
    }

    /// Raw upstream resume cursor of the last committed turn, if any.
    #[must_use]
    pub const fn upstream_cursor(&self) -> Option<&UpstreamCursor> {
        self.upstream_cursor.as_ref()
    }

    /// Resolves the exact upstream session resume point: uses `upstream_cursor` when its
    /// `session_epoch` matches `session_bootstrap`, and falls back to
    /// `session_bootstrap.initial_cursor()` when no turn has committed in the active epoch yet.
    #[must_use]
    pub fn effective_resume_point(&self) -> Option<ResumePoint<'_>> {
        let boot = self.session_bootstrap.as_ref()?;
        let cursor = match self.upstream_cursor.as_ref() {
            Some(committed) if committed.session_epoch() == boot.session_epoch() => {
                committed.cursor()
            }
            Some(_) | None => boot.initial_cursor(),
        };
        Some(ResumePoint::new(
            boot.session_epoch(),
            boot.upstream_session_id(),
            cursor,
            boot.bootstrap_frame_bundle(),
        ))
    }
}

/// Strictly forward cursor transition (`expected_pos -> next_pos`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CursorAdvance {
    expected_pos: InputPos,
    next_pos: InputPos,
}

impl CursorAdvance {
    /// Validates that `next_pos` strictly advances past `expected_pos`.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::InvalidCursorAdvance`] if `next_pos <= expected_pos`.
    pub fn try_new(expected_pos: InputPos, next_pos: InputPos) -> Result<Self, PlotError> {
        if next_pos <= expected_pos {
            return Err(PlotError::InvalidCursorAdvance {
                expected_pos,
                next_pos,
            });
        }
        Ok(Self {
            expected_pos,
            next_pos,
        })
    }

    /// Exact [`InputPos`] the Plot must currently hold.
    #[must_use]
    pub const fn expected_pos(self) -> InputPos {
        self.expected_pos
    }

    /// Target [`InputPos`] after the advance applies (`next_pos > expected_pos`).
    #[must_use]
    pub const fn next_pos(self) -> InputPos {
        self.next_pos
    }
}

/// Validated parameters for an atomic end-of-turn Plot commit ([`PlotStore::commit_turn`]).
#[derive(Debug)]
pub struct TurnCommit<'a> {
    generation: Generation,
    turn: TurnId,
    advance: CursorAdvance,
    origin: TurnOrigin<'a>,
    consumed: &'a BTreeSet<(EffectKey, EffectOccurrence)>,
    draft: &'a Draft,
}

impl<'a> TurnCommit<'a> {
    /// Builds a turn commit for `turn` with an explicit [`TurnOrigin`]; attach consumed effects via [`TurnCommit::with_consumed`].
    #[must_use]
    pub const fn new(
        generation: Generation,
        turn: TurnId,
        advance: CursorAdvance,
        origin: TurnOrigin<'a>,
        draft: &'a Draft,
    ) -> Self {
        const EMPTY_SET: &BTreeSet<(EffectKey, EffectOccurrence)> = &BTreeSet::new();
        Self {
            generation,
            turn,
            advance,
            origin,
            consumed: EMPTY_SET,
            draft,
        }
    }

    /// Attaches the set of journaled effects consumed during this turn.
    #[must_use]
    pub const fn with_consumed(
        mut self,
        consumed: &'a BTreeSet<(EffectKey, EffectOccurrence)>,
    ) -> Self {
        self.consumed = consumed;
        self
    }

    /// Fencing generation of the committing worker.
    #[must_use]
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// Turn identifier being committed.
    #[must_use]
    pub const fn turn(&self) -> TurnId {
        self.turn
    }

    /// Exact [`InputPos`] the Plot must currently hold for this commit to apply.
    #[must_use]
    pub const fn expected_pos(&self) -> InputPos {
        self.advance.expected_pos()
    }

    /// New [`InputPos`] after this turn applies (`next_pos > expected_pos`).
    #[must_use]
    pub const fn next_pos(&self) -> InputPos {
        self.advance.next_pos()
    }

    /// Mandatory origin declaration (upstream event cursor vs. internal trigger).
    #[must_use]
    pub const fn origin(&self) -> TurnOrigin<'a> {
        self.origin
    }

    /// Journaled effects consumed (matched or newly completed) during this run of the turn.
    #[must_use]
    pub const fn consumed(&self) -> &'a BTreeSet<(EffectKey, EffectOccurrence)> {
        self.consumed
    }

    /// Staged key-value mutations to apply.
    #[must_use]
    pub const fn draft(&self) -> &'a Draft {
        self.draft
    }
}

/// Failures surfaced by [`PlotStore`] operations.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum PlotError {
    /// Caller's fencing token no longer owns the Plot; caller MUST fail-stop its container immediately.
    StaleGeneration {
        /// Generation presented by the rejected writer.
        attempted: Generation,
        /// Current generation stored in the Plot, if any owner has claimed it.
        current: Option<Generation>,
    },
    /// Stored [`InputPos`] did not match `expected_pos` (duplicate or out-of-order commit).
    PositionMismatch {
        /// Position required by the caller.
        expected: InputPos,
        /// Actual committed position in the Plot.
        actual: InputPos,
    },
    /// Caller attempted to construct a [`CursorAdvance`] where `next_pos <= expected_pos`.
    InvalidCursorAdvance {
        /// Starting position passed to [`CursorAdvance::try_new`].
        expected_pos: InputPos,
        /// Non-advancing target position.
        next_pos: InputPos,
    },
    /// Session epoch regressed, mismatched active bootstrap, or tried to mutate `initial_cursor` within the same epoch.
    SessionEpochViolation {
        /// Active session epoch stored in `SessionBootstrap`.
        active_epoch: u64,
        /// Epoch presented by the caller.
        attempted_epoch: u64,
    },
    /// Another event still holds the position: it is running, or upstream will deliver it again.
    TurnStillOpen {
        /// Turn that has to commit or be skipped first.
        turn: TurnId,
    },
    /// Operation names a turn that this generation did not open, or a different kind of event than the one that opened it.
    TurnNotOpen {
        /// Turn named by the caller.
        turn: TurnId,
    },
    /// Rerun attempted to commit without replaying/consuming a previously recorded effect for `turn`.
    UnconsumedEffect {
        /// Recorded effect slot that the rerun skipped.
        slot: EffectSlot,
    },
    /// An upstream event was to be handled before one that arrived earlier.
    NotNextEvent {
        /// Event whose turn is next.
        next: UpstreamCursor,
    },
    /// The job was not offered by [`PlotStore::next_job`] since the claim, or was withdrawn since.
    /// If the call was to end its turn, the container did work that cannot be kept, so the caller
    /// MUST kill it and claim again.
    JobGone {
        /// Job that does not wait.
        id: JobId,
    },
    /// Outcome was recorded for an [`EffectSlot`] that had no prior [`crate::EffectRecord::InFlight`] entry.
    MissingIntent {
        /// Effect slot missing its pre-send intent record.
        slot: EffectSlot,
    },
    /// `prepare_ambiguous_retry` was called for a slot that is not currently [`crate::EffectRecord::InFlight`].
    NotInFlight {
        /// Effect slot that was absent or already completed.
        slot: EffectSlot,
    },
    /// Integer counter arithmetic failed in [`FencedCommand::AddI64`].
    Arithmetic(DraftArithError),
    /// Backing store does not support the requested [`FencedCommand::Native`] protocol.
    UnsupportedNativeCommand {
        /// Protocol tag rejected by the backend.
        protocol: String,
    },
    /// Counter or generation exhausted integer bounds.
    GenerationOverflow,
    /// Underlying storage transport or serialization failure.
    Backend(String),
}

impl fmt::Display for PlotError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StaleGeneration { attempted, current } => match current {
                Some(active) => {
                    write!(
                        f,
                        "stale generation {attempted} rejected (current is {active})"
                    )
                }
                None => write!(f, "unclaimed plot rejected generation {attempted}"),
            },
            Self::PositionMismatch { expected, actual } => {
                write!(
                    f,
                    "plot input position mismatch: expected {expected}, found {actual}"
                )
            }
            Self::InvalidCursorAdvance {
                expected_pos,
                next_pos,
            } => {
                write!(
                    f,
                    "cursor advance must move past {expected_pos}, got {next_pos}"
                )
            }
            Self::SessionEpochViolation {
                active_epoch,
                attempted_epoch,
            } => {
                write!(
                    f,
                    "session epoch violation (active epoch {active_epoch}, attempted {attempted_epoch})"
                )
            }
            Self::TurnStillOpen { turn } => {
                write!(f, "{turn} is still held by another event")
            }
            Self::TurnNotOpen { turn } => {
                write!(f, "{turn} is not open for this event and generation")
            }
            Self::UnconsumedEffect { slot } => {
                write!(
                    f,
                    "cannot commit turn with unconsumed recorded effect {slot}"
                )
            }
            Self::NotNextEvent { next } => {
                write!(f, "another event is next: {next:?}")
            }
            Self::JobGone { id } => write!(f, "the job {id} does not wait"),
            Self::MissingIntent { slot } => {
                write!(
                    f,
                    "cannot record outcome for {slot} without recorded intent"
                )
            }
            Self::NotInFlight { slot } => {
                write!(f, "ambiguous retry requires an in-flight record at {slot}")
            }
            Self::Arithmetic(err) => write!(f, "fenced counter error: {err}"),
            Self::UnsupportedNativeCommand { protocol } => {
                write!(
                    f,
                    "plot backend does not support native protocol '{protocol}'"
                )
            }
            Self::GenerationOverflow => {
                f.write_str("plot generation or attempt counter overflowed")
            }
            Self::Backend(reason) => write!(f, "plot backend error: {reason}"),
        }
    }
}

impl std::error::Error for PlotError {}

/// Indivisible single-partition storage contract backing one Worker's durable boundary.
pub trait PlotStore {
    /// Atomically raises the Plot's generation (`g -> g + 1`) BEFORE reading, and returns the quiescent snapshot.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::GenerationOverflow`], [`PlotError::StaleGeneration`], or [`PlotError::Backend`].
    fn claim(&mut self) -> Result<PlotSnapshot, PlotError>;

    /// Best-effort pre-send generation check for unturned background HTTP requests.
    ///
    /// Narrows the zombie send window for background timers; unlike turned effects,
    /// unturned requests carry no `InFlight` slot and therefore do not receive an
    /// at-most-once send guarantee if the caller pauses between check and send.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`] or [`PlotError::Backend`].
    fn verify_generation(&self, generation: Generation) -> Result<(), PlotError>;

    /// Hands out the job whose turn is next, if any [waits](crate::Jobs).
    ///
    /// It is the one that an earlier container did not finish, and otherwise the oldest. If that
    /// unfinished one was withdrawn, its turn is discarded with its journal, which frees the
    /// position for any event. Until then, no event can open a turn.
    ///
    /// Whether a job or an upstream event comes first is the caller's choice. Call this between
    /// turns only. A store that nobody can leave jobs with has none.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::TurnStillOpen`], or [`PlotError::Backend`].
    fn next_job(&mut self, generation: Generation) -> Result<Option<Job>, PlotError>;

    /// Durably opens the turn at `expected_pos + 1` for `trigger`, BEFORE its event is delivered.
    ///
    /// - Same trigger as the stored open turn: raises its attempt count and
    ///   returns the journal of the earlier attempts.
    /// - Stored turn abandoned ([`OpenTurn::is_abandoned`]): discards its journal
    ///   and count in the same write and starts `trigger` at attempt 1.
    /// - Stored turn can still come back: refuses with
    ///   [`PlotError::TurnStillOpen`]. The caller holds `trigger` (for example a
    ///   timer firing during recovery) until that event has been delivered.
    ///
    /// Counting before delivery makes an event that crashes the runner itself
    /// still reach quarantine.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::PositionMismatch`],
    /// [`PlotError::SessionEpochViolation`], [`PlotError::NotNextEvent`], [`PlotError::JobGone`],
    /// [`PlotError::TurnStillOpen`], [`PlotError::GenerationOverflow`], or [`PlotError::Backend`].
    fn open_turn(
        &mut self,
        generation: Generation,
        expected_pos: InputPos,
        trigger: TurnTrigger,
    ) -> Result<OpenedTurn, PlotError>;

    /// Persists Connection-port [`SessionBootstrap`] (identity, epoch-open `initial_cursor`, and bootstrap frames).
    ///
    /// Within the same `session_epoch`, `initial_cursor` MUST remain identical
    /// (only `bootstrap_frame_bundle` may grow as guild metadata arrives), so
    /// `save_session_bootstrap` can never advance the resume point past queued events.
    ///
    /// A new `session_epoch` is refused while this generation has a turn open
    /// for an upstream event that was not [received](PlotStore::receive): that turn
    /// could no longer commit and its event would not return. Finish the turn first, or kill the container and claim again.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::SessionEpochViolation`],
    /// [`PlotError::TurnStillOpen`], or [`PlotError::Backend`].
    fn save_session_bootstrap(
        &mut self,
        generation: Generation,
        bootstrap: &SessionBootstrap,
    ) -> Result<(), PlotError>;

    /// Keeps what upstream sent, and moves the resume cursor past it.
    ///
    /// For an upstream that forgets an event once it has sent it again, or once it is told
    /// that the event arrived. Upstream MUST NOT be told so before this returns, and the
    /// turns of kept events are opened in the order of their arrival. They no longer depend
    /// on the session: it may end, and a new one may be saved, before their turns do.
    ///
    /// An upstream that keeps every event until it is acknowledged does not need this:
    /// its events go straight to [`PlotStore::open_turn`].
    ///
    /// Receiving the latest arrival, or an event that still waits, again changes nothing. Nor does
    /// an [`Arrival::Named`] event that the Plot knows, though its turn may be over. Upstream has
    /// to be told again that such an event arrived.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::SessionEpochViolation`], or
    /// [`PlotError::Backend`].
    fn receive(
        &mut self,
        generation: Generation,
        arrival: &Arrival,
    ) -> Result<Reception, PlotError>;

    /// Fenced cursor checkpoint for **Level-0 Workers** (where no `commit_turn` runs).
    ///
    /// Called only after events up to `advance.next_pos()` have been delivered to
    /// the Level-0 container, never for undelivered queued frames.
    /// Discards an abandoned open turn left from Level 1.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::PositionMismatch`],
    /// [`PlotError::SessionEpochViolation`], [`PlotError::NotNextEvent`],
    /// [`PlotError::TurnStillOpen`], or [`PlotError::Backend`].
    fn advance_level0_cursor(
        &mut self,
        generation: Generation,
        advance: CursorAdvance,
        cursor: &UpstreamCursor,
    ) -> Result<(), PlotError>;

    /// Reads the latest committed bytes of `key` from the worker's Plot data keyspace.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::Backend`] on storage failure.
    fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, PlotError>;

    /// Reads `key` as seen inside an open turn, consulting `draft` before committed storage.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::Backend`] on storage failure when `key` is untouched in `draft`.
    fn read_in_turn(&self, draft: &Draft, key: &[u8]) -> Result<Option<Vec<u8>>, PlotError> {
        match draft.lookup(key) {
            DraftEntry::Present { value, .. } => Ok(Some(value.to_vec())),
            DraftEntry::Deleted => Ok(None),
            DraftEntry::Untouched => self.read(key),
        }
    }

    /// Persists [`crate::EffectRecord::InFlight`] if `slot` is empty, or reports [`IntentOutcome::AlreadyRecorded`].
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::TurnNotOpen`], or [`PlotError::Backend`].
    fn record_intent(
        &mut self,
        generation: Generation,
        slot: EffectSlot,
    ) -> Result<IntentOutcome, PlotError>;

    /// Verifies `generation` ownership and confirms `slot` is [`crate::EffectRecord::InFlight`] before `RetrySend`.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::NotInFlight`], or [`PlotError::Backend`].
    fn prepare_ambiguous_retry(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
    ) -> Result<(), PlotError>;

    /// Upgrades `slot` from [`crate::EffectRecord::InFlight`] to [`crate::EffectRecord::Completed`].
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::MissingIntent`], or [`PlotError::Backend`].
    fn record_outcome(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
        outcome: RecordedOutcome,
    ) -> Result<(), PlotError>;

    /// Atomically commits `draft`, advances `input_pos` (and `upstream_cursor` per [`TurnOrigin`]),
    /// closes the open turn, and prunes its effects. The end of a job's turn replaces the job.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::PositionMismatch`], [`PlotError::TurnNotOpen`],
    /// [`PlotError::SessionEpochViolation`], [`PlotError::UnconsumedEffect`], [`PlotError::JobGone`],
    /// or [`PlotError::Backend`].
    fn commit_turn(&mut self, commit: &TurnCommit<'_>) -> Result<(), PlotError>;

    /// Advances past an event that failed too often, closing its turn and pruning its journal. Whoever
    /// left a job learns that it was given up.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::PositionMismatch`], [`PlotError::TurnNotOpen`],
    /// [`PlotError::SessionEpochViolation`], [`PlotError::JobGone`], or [`PlotError::Backend`].
    fn skip_poison_turn(
        &mut self,
        generation: Generation,
        turn: TurnId,
        advance: CursorAdvance,
        origin: TurnOrigin<'_>,
    ) -> Result<(), PlotError>;

    /// Atomically executes a Level-0 command on the Plot when no turn draft is open, guarded by `generation`.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::Arithmetic`],
    /// [`PlotError::UnsupportedNativeCommand`], or [`PlotError::Backend`].
    fn execute_fenced(
        &mut self,
        generation: Generation,
        command: &FencedCommand,
    ) -> Result<FencedReply, PlotError>;
}

//! Durable identity of an open turn: which event holds the position after the committed one.

use std::collections::BTreeMap;

use crate::effect::{EffectKey, EffectOccurrence, EffectRecord};
use crate::fence::{Generation, SessionBootstrap, TurnId, TurnOrigin, UpstreamCursor};
use crate::job::JobId;

/// Identity of the event that opens a turn.
///
/// A [`TurnId`] is only a position. If the event at that position dies and
/// another one takes its place, the effect journal and the attempt count belong
/// to the dead event; the trigger is what tells the two apart.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum TurnTrigger {
    /// Upstream session event, named by the cursor of the event itself (the first one of a batch).
    Upstream(UpstreamCursor),
    /// Internal trigger (timer firing, webhook request), named by an id unique to that occurrence.
    ///
    /// The id MUST NOT repeat across firings: a timer uses its schedule time or
    /// a fresh random id, a webhook its delivery id.
    Internal(Vec<u8>),
    /// Job that another program left, which waits until a turn for it ends.
    Job(JobId),
}

impl TurnTrigger {
    /// Whether a commit or skip declaring `origin` can end a turn opened by this trigger.
    pub(crate) fn matches_origin(&self, origin: TurnOrigin<'_>) -> bool {
        match (self, origin) {
            (Self::Upstream(event), TurnOrigin::Upstream(cursor)) => {
                event.session_epoch() == cursor.session_epoch()
            }
            (Self::Internal(_), TurnOrigin::Internal) => true,
            (Self::Job(id), TurnOrigin::Job(ended, _)) => id == ended,
            (Self::Upstream(_) | Self::Internal(_) | Self::Job(_), _) => false,
        }
    }
}

/// Name of a turn outside its Plot: every turn has a greater one than those opened before it.
///
/// A [`TurnId`] alone is not enough. A turn that is abandoned leaves its position to another event,
/// whose turn then has the same [`TurnId`]. The generation that first delivered the event tells them
/// apart. The number stays the same each time the event is delivered again, so that a service which
/// keeps its replies to a turn's requests knows a request that is sent again, and may forget the
/// replies once it hears of a later turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TurnNumber {
    turn: TurnId,
    since: Generation,
}

impl TurnNumber {
    /// Names the turn at `turn` whose event `since` was the first generation to deliver.
    #[must_use]
    pub const fn new(turn: TurnId, since: Generation) -> Self {
        Self { turn, since }
    }

    /// Position of the turn.
    #[must_use]
    pub const fn turn(self) -> TurnId {
        self.turn
    }

    /// Generation that first delivered the event.
    #[must_use]
    pub const fn since(self) -> Generation {
        self.since
    }
}

/// Durable record of the turn holding `input_pos + 1`, kept until it commits, is skipped or is abandoned.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OpenTurn {
    number: TurnNumber,
    trigger: TurnTrigger,
    opened_by: Generation,
    attempts: u32,
}

impl OpenTurn {
    /// Records that `generation` delivers `trigger` as `turn` for the first time.
    #[must_use]
    pub const fn first(turn: TurnId, trigger: TurnTrigger, generation: Generation) -> Self {
        Self {
            number: TurnNumber::new(turn, generation),
            trigger,
            opened_by: generation,
            attempts: 1,
        }
    }

    /// Records that `generation` delivers the event once more, or `None` if it cannot be counted.
    #[must_use]
    pub fn again(&self, generation: Generation) -> Option<Self> {
        Some(Self {
            number: self.number,
            trigger: self.trigger.clone(),
            opened_by: generation,
            attempts: self.attempts.checked_add(1)?,
        })
    }

    /// Position-derived identifier of the turn.
    #[must_use]
    pub const fn turn(&self) -> TurnId {
        self.number.turn()
    }

    /// Name of the turn outside the Plot.
    #[must_use]
    pub const fn number(&self) -> TurnNumber {
        self.number
    }

    /// Event the turn belongs to.
    #[must_use]
    pub const fn trigger(&self) -> &TurnTrigger {
        &self.trigger
    }

    /// Generation that last delivered the event.
    #[must_use]
    pub const fn opened_by(&self) -> Generation {
        self.opened_by
    }

    /// Delivery attempts started for this event, the current one included.
    #[must_use]
    pub const fn attempts(&self) -> u32 {
        self.attempts
    }

    /// Whether another event may take this turn's position without losing or repeating anything
    /// that can still come back.
    ///
    /// The container that ran the turn must be gone (`generation` is newer), and
    /// nothing may redeliver the event: an internal trigger is never redelivered,
    /// an upstream event only within its own `session_epoch`. A job waits until its turn
    /// ends; [`crate::PlotStore::next_job`] discards the turn of one that was withdrawn.
    #[must_use]
    pub fn is_abandoned(&self, generation: Generation, session: Option<&SessionBootstrap>) -> bool {
        self.opened_by < generation
            && match &self.trigger {
                TurnTrigger::Internal(_) => true,
                TurnTrigger::Job(_) => false,
                TurnTrigger::Upstream(event) => {
                    session.is_some_and(|active| active.session_epoch() != event.session_epoch())
                }
            }
    }
}

/// Result of [`crate::PlotStore::open_turn`]: the only valid source of a turn's prior effects.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct OpenedTurn {
    current: OpenTurn,
    prior_effects: BTreeMap<(EffectKey, EffectOccurrence), EffectRecord>,
    abandoned: Option<OpenTurn>,
}

impl OpenedTurn {
    /// Builds the view of a freshly opened turn.
    #[must_use]
    pub const fn new(
        current: OpenTurn,
        prior_effects: BTreeMap<(EffectKey, EffectOccurrence), EffectRecord>,
        abandoned: Option<OpenTurn>,
    ) -> Self {
        Self {
            current,
            prior_effects,
            abandoned,
        }
    }

    /// Identifier to address this turn's effects and commit with.
    #[must_use]
    pub const fn turn(&self) -> TurnId {
        self.current.turn()
    }

    /// Name of the turn outside the Plot.
    #[must_use]
    pub const fn number(&self) -> TurnNumber {
        self.current.number()
    }

    /// Delivery attempts of this event, this one included; above the limit the event MUST NOT be delivered.
    #[must_use]
    pub const fn attempts(&self) -> u32 {
        self.current.attempts()
    }

    /// Effects journaled by earlier attempts of the SAME event, for [`crate::decide_turn_replay`].
    #[must_use]
    pub const fn prior_effects(&self) -> &BTreeMap<(EffectKey, EffectOccurrence), EffectRecord> {
        &self.prior_effects
    }

    /// Dead turn whose journal was discarded to make room for this one, to be reported in an audit event.
    #[must_use]
    pub const fn abandoned(&self) -> Option<&OpenTurn> {
        self.abandoned.as_ref()
    }
}

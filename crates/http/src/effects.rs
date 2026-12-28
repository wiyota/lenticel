//! The outbound requests of one attempt at a turn.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use lenticel_core::{
    AmbiguousPolicy, EffectKey, EffectOccurrence, EffectRecord, EffectSlot, Generation,
    IntentOutcome, OpenedTurn, PlotError, PlotStore, RecordedOutcome, ReplayDecision, TurnNumber,
    decide_turn_replay,
};
use sha2::{Digest as _, Sha256};

use crate::service::RequestNumber;

/// One request of the container, in the order they arrived.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestId(u64);

/// Whether a request may have reached the service before.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Attempt {
    First,
    Repeated,
}

/// What the proxy has to do for one request.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    /// Send it, then report to [`TurnEffects::finished`]. The intent is already recorded.
    Send(RequestId),
    /// Answer it with the outcome of an earlier attempt; nothing goes out.
    Answer(RequestId, RecordedOutcome),
}

/// Why a turn cannot go on. The runner stops the container and claims a new generation.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EffectError {
    /// The Plot refused a write.
    Plot(PlotError),
    /// An earlier attempt may or may not have sent this request, and the policy forbids sending it again.
    Ambiguous(EffectSlot),
    /// The container finished while this request was still being sent.
    StillSending(EffectSlot),
    /// This attempt did not repeat a request that an earlier attempt sent.
    Diverged(EffectSlot),
    /// The request is unknown or was already finished.
    UnknownRequest(RequestId),
}

impl fmt::Display for EffectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Plot(error) => write!(f, "{error}"),
            Self::Ambiguous(slot) => write!(f, "{slot} may already have been sent"),
            Self::StillSending(slot) => write!(f, "{slot} has no outcome yet"),
            Self::Diverged(slot) => write!(f, "{slot} was sent before but not asked for again"),
            Self::UnknownRequest(id) => write!(f, "request {} is not being sent", id.0),
        }
    }
}

impl std::error::Error for EffectError {}

impl From<PlotError> for EffectError {
    fn from(error: PlotError) -> Self {
        Self::Plot(error)
    }
}

type Effect = (EffectKey, EffectOccurrence);

/// Tracks the requests of one attempt at a turn against the journal of the earlier ones.
///
/// Requests may arrive in another order than before, because a container runs
/// them in parallel. One that no earlier attempt sent waits until all the
/// journaled ones were asked for: until then it may be a sign that the
/// container took another path.
#[derive(Debug)]
pub struct TurnEffects {
    generation: Generation,
    turn: TurnNumber,
    policy: AmbiguousPolicy,
    prior: BTreeMap<Effect, EffectRecord>,
    consumed: BTreeSet<Effect>,
    next_occurrence: BTreeMap<EffectKey, EffectOccurrence>,
    next_request: u64,
    sending: BTreeMap<RequestId, EffectSlot>,
    held: BTreeMap<RequestId, Effect>,
    /// Digest of the event, if it is known.
    event: Option<[u8; 32]>,
}

impl TurnEffects {
    /// Starts an attempt at `opened`, which `generation` opened.
    #[must_use]
    pub fn new(generation: Generation, opened: &OpenedTurn, policy: AmbiguousPolicy) -> Self {
        Self {
            generation,
            turn: opened.number(),
            policy,
            prior: opened.prior_effects().clone(),
            consumed: BTreeSet::new(),
            next_occurrence: BTreeMap::new(),
            next_request: 0,
            sending: BTreeMap::new(),
            held: BTreeMap::new(),
            event: None,
        }
    }

    /// Names the event of the turn, so that a repeated request can be recognized.
    ///
    /// `event` has to be the same each time this event is delivered and unlike
    /// all others, also those of other programs with the same credentials. The
    /// whole event fits if it has an id.
    #[must_use]
    pub fn for_event(mut self, event: &[u8]) -> Self {
        self.event = Some(Sha256::digest(event).into());
        self
    }

    /// The event and the slot of a request that is being sent.
    pub(crate) fn origin(&self, request: RequestId) -> Option<(&[u8; 32], &EffectSlot)> {
        self.event.as_ref().zip(self.sending.get(&request))
    }

    /// The name of a request that is being sent.
    pub(crate) fn number(&self, request: RequestId) -> Option<RequestNumber> {
        let slot = self.sending.get(&request)?;
        Some(RequestNumber::new(self.turn, slot))
    }

    /// Whether an earlier attempt may have sent this request too.
    pub(crate) fn attempt(&self, request: RequestId) -> Attempt {
        let slot = self.sending.get(&request);
        let is_known = slot.is_some_and(|slot| {
            let effect = (slot.key().clone(), slot.occurrence());
            self.prior.contains_key(&effect)
        });
        if is_known {
            Attempt::Repeated
        } else {
            Attempt::First
        }
    }

    /// The container asks for `key`.
    ///
    /// The steps can include requests that were waiting for this one. If none
    /// names the returned id, the request waits.
    ///
    /// # Errors
    ///
    /// Returns [`EffectError::Ambiguous`] or [`EffectError::Plot`].
    pub fn ask(
        &mut self,
        store: &mut impl PlotStore,
        key: EffectKey,
    ) -> Result<(RequestId, Vec<Step>), EffectError> {
        let request = RequestId(self.next_request);
        self.next_request = self.next_request.saturating_add(1);
        let occurrence = self
            .next_occurrence
            .get(&key)
            .copied()
            .unwrap_or(EffectOccurrence::FIRST);
        let following = occurrence.next().ok_or(PlotError::GenerationOverflow)?;
        let _previous = self.next_occurrence.insert(key.clone(), following);
        let _absent = self.held.insert(request, (key, occurrence));
        Ok((request, self.settle(store)?))
    }

    /// The proxy received the outcome of a request it sent. After this returns, it may answer the container.
    ///
    /// # Errors
    ///
    /// Returns [`EffectError::UnknownRequest`] or [`EffectError::Plot`].
    pub fn finished(
        &mut self,
        store: &mut impl PlotStore,
        request: RequestId,
        outcome: RecordedOutcome,
    ) -> Result<(), EffectError> {
        let slot = self
            .sending
            .get(&request)
            .ok_or(EffectError::UnknownRequest(request))?;
        store.record_outcome(self.generation, slot, outcome)?;
        let _slot = self.sending.remove(&request);
        Ok(())
    }

    /// Whether a request has no outcome yet.
    #[must_use]
    pub fn is_sending(&self) -> bool {
        !self.sending.is_empty()
    }

    /// Whether a request waits for one that an earlier attempt sent and this one has not asked for.
    #[must_use]
    pub fn is_holding(&self) -> bool {
        !self.held.is_empty()
    }

    /// The container finished the turn: returns what [`lenticel_core::TurnCommit::with_consumed`] takes.
    ///
    /// # Errors
    ///
    /// Returns [`EffectError::Diverged`] or [`EffectError::StillSending`].
    pub fn close(self) -> Result<BTreeSet<(EffectKey, EffectOccurrence)>, EffectError> {
        if let Some(skipped) = self.prior.keys().find(|e| !self.consumed.contains(e)) {
            return Err(EffectError::Diverged(self.slot(skipped.clone())));
        }
        match self.sending.into_values().next() {
            Some(slot) => Err(EffectError::StillSending(slot)),
            None => Ok(self.consumed),
        }
    }

    /// Decides every request that no longer has to wait.
    fn settle(&mut self, store: &mut impl PlotStore) -> Result<Vec<Step>, EffectError> {
        let mut steps = Vec::new();
        while let Some(request) = self.next_ready() {
            if let Some(effect) = self.held.remove(&request) {
                steps.push(self.decide(store, request, &effect)?);
                let _new = self.consumed.insert(effect);
            }
        }
        Ok(steps)
    }

    fn next_ready(&self) -> Option<RequestId> {
        self.held.iter().find_map(|(request, effect)| {
            (self.replay(effect) != ReplayDecision::HoldUntilPriorConsumed).then_some(*request)
        })
    }

    fn replay(&self, (key, occurrence): &Effect) -> ReplayDecision<'_> {
        decide_turn_replay(&self.prior, &self.consumed, key, *occurrence)
    }

    fn decide(
        &mut self,
        store: &mut impl PlotStore,
        request: RequestId,
        effect: &Effect,
    ) -> Result<Step, EffectError> {
        let slot = self.slot(effect.clone());
        let may_send = match self.replay(effect) {
            ReplayDecision::Reuse(outcome) => return Ok(Step::Answer(request, outcome.clone())),
            ReplayDecision::SendNew => {
                store.record_intent(self.generation, slot.clone())? == IntentOutcome::RecordedNew
            }
            ReplayDecision::AmbiguousInFlight if self.policy == AmbiguousPolicy::RetrySend => {
                store.prepare_ambiguous_retry(self.generation, &slot)?;
                true
            }
            ReplayDecision::AmbiguousInFlight | ReplayDecision::HoldUntilPriorConsumed | _ => false,
        };
        if !may_send {
            return Err(EffectError::Ambiguous(slot));
        }
        let _absent = self.sending.insert(request, slot);
        Ok(Step::Send(request))
    }

    fn slot(&self, (key, occurrence): Effect) -> EffectSlot {
        EffectSlot::new(self.turn.turn(), key, occurrence)
    }
}

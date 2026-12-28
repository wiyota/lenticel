//! What a Plot holds beside the program's data, and the rules by which it changes.

use std::collections::BTreeMap;

use crate::effect::{EffectRecord, EffectSlot, IntentOutcome, RecordedOutcome};
use crate::fence::{Generation, InputPos, SessionBootstrap, TurnId, TurnOrigin, UpstreamCursor};
use crate::inbox::{Arrival, Inbox, Known, Receipt, ReceivedEvent, Reception};
use crate::job::JobId;
use crate::plot::{CursorAdvance, PlotError, PlotSnapshot, TurnCommit};
use crate::turn::{OpenTurn, OpenedTurn, TurnTrigger};

/// Generation, position, open turn with its journal, and upstream session of one Plot.
///
/// Every [`PlotStore`](crate::PlotStore) decides with this type, so that all of them
/// answer alike. It keeps nothing durable itself: a store applies a change here,
/// writes what changed, and answers only once that is durable. A refused change
/// leaves the state as it was.
#[derive(Debug, Clone, Default)]
pub struct PlotState {
    generation: Option<Generation>,
    input_pos: InputPos,
    open_turn: Option<OpenTurn>,
    session_bootstrap: Option<SessionBootstrap>,
    upstream_cursor: Option<UpstreamCursor>,
    inbox: Inbox,
    known: Known,
    /// Job that waited when [`PlotState::offer_job`] was last told so.
    offered: Option<JobId>,
    /// Journal of `open_turn`; empty when no turn is open.
    effects: BTreeMap<EffectSlot, EffectRecord>,
}

impl PlotState {
    /// State that a store read back after raising the generation to that of `snapshot`.
    ///
    /// `effects` is the journal of the snapshot's open turn.
    #[must_use]
    pub fn claimed(
        mut snapshot: PlotSnapshot,
        effects: BTreeMap<EffectSlot, EffectRecord>,
    ) -> Self {
        let known = snapshot.take_known().into();
        let (generation, input_pos, open_turn, session_bootstrap, upstream_cursor, inbox) =
            snapshot.into_parts();
        Self {
            generation: Some(generation),
            input_pos,
            open_turn,
            session_bootstrap,
            upstream_cursor,
            inbox: inbox.into(),
            known,
            offered: None,
            effects,
        }
    }

    /// Generation that owns the Plot, or `None` before the first claim.
    #[must_use]
    pub const fn generation(&self) -> Option<Generation> {
        self.generation
    }

    /// Last committed logical input stream position.
    #[must_use]
    pub const fn input_pos(&self) -> InputPos {
        self.input_pos
    }

    /// Turn that holds the next position, if any.
    #[must_use]
    pub const fn open_turn_record(&self) -> Option<&OpenTurn> {
        self.open_turn.as_ref()
    }

    /// Upstream resume cursor: the last arrival, or the last committed turn if events are not kept.
    #[must_use]
    pub const fn upstream_cursor(&self) -> Option<&UpstreamCursor> {
        self.upstream_cursor.as_ref()
    }

    /// Received events whose turns have not ended, oldest first.
    #[must_use]
    pub fn inbox(&self) -> impl ExactSizeIterator<Item = &ReceivedEvent> {
        self.inbox.iter()
    }

    /// Raises the generation and shows the state its owner starts from.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::GenerationOverflow`].
    pub fn claim(&mut self) -> Result<PlotSnapshot, PlotError> {
        let next_gen = match self.generation {
            None => Generation::INITIAL,
            Some(current) => current.next().map_err(|_| PlotError::GenerationOverflow)?,
        };
        // Fence FIRST, then snapshot state.
        self.generation = Some(next_gen);
        // The job was handed to the owner before.
        self.offered = None;
        Ok(
            PlotSnapshot::new(next_gen, self.input_pos, self.open_turn.clone())
                .with_session_state(self.session_bootstrap.clone(), self.upstream_cursor.clone())
                .with_inbox(self.inbox.iter().cloned().collect())
                .with_known(self.known.iter().copied().collect()),
        )
    }

    /// Checks that `attempted` owns the Plot.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`].
    pub fn verify_owner(&self, attempted: Generation) -> Result<(), PlotError> {
        if self.generation == Some(attempted) {
            Ok(())
        } else {
            Err(PlotError::StaleGeneration {
                attempted,
                current: self.generation,
            })
        }
    }

    fn verify_position(&self, attempted: Generation, expected: InputPos) -> Result<(), PlotError> {
        self.verify_owner(attempted)?;
        if self.input_pos == expected {
            Ok(())
        } else {
            Err(PlotError::PositionMismatch {
                expected,
                actual: self.input_pos,
            })
        }
    }

    /// Checks that `turn` is the turn `generation` itself opened, so its journal was handed over.
    fn verify_opened(&self, generation: Generation, turn: TurnId) -> Result<&OpenTurn, PlotError> {
        self.open_turn
            .as_ref()
            .filter(|open| open.turn() == turn && open.opened_by() == generation)
            .ok_or(PlotError::TurnNotOpen { turn })
    }

    /// Frees the position after `input_pos`, returning the dead turn that held it.
    fn discard_abandoned(&mut self, generation: Generation) -> Result<Option<OpenTurn>, PlotError> {
        if let Some(open) = &self.open_turn
            && (self.holds_event_of(open)
                || !open.is_abandoned(generation, self.session_bootstrap.as_ref()))
        {
            return Err(PlotError::TurnStillOpen { turn: open.turn() });
        }
        Ok(self.close_turn())
    }

    /// Whether the event of `open` waits in the inbox, so that it needs no upstream to come back.
    fn holds_event_of(&self, open: &OpenTurn) -> bool {
        match open.trigger() {
            TurnTrigger::Upstream(event) => self.inbox.contains(event),
            TurnTrigger::Internal(_) | TurnTrigger::Job(_) => false,
        }
    }

    /// Checks that no event which arrived earlier waits, or that upstream can send this one.
    fn verify_next_event(&self, event: &UpstreamCursor) -> Result<(), PlotError> {
        match self.inbox.next() {
            Some(next) if next == event => Ok(()),
            Some(next) => Err(PlotError::NotNextEvent { next: next.clone() }),
            None => self.validate_cursor_epoch(event),
        }
    }

    /// Checks that the turn of `open` can end at `origin`.
    fn verify_end(&self, open: &OpenTurn, origin: TurnOrigin<'_>) -> Result<(), PlotError> {
        let ends_here = match origin {
            TurnOrigin::Upstream(cursor) if self.holds_event_of(open) => {
                self.inbox.contains(cursor)
            }
            TurnOrigin::Upstream(_) | TurnOrigin::Internal | TurnOrigin::Job(..) => true,
        };
        if !ends_here || !open.trigger().matches_origin(origin) {
            return Err(PlotError::TurnNotOpen { turn: open.turn() });
        }
        match origin {
            TurnOrigin::Upstream(cursor) if !self.holds_event_of(open) => {
                self.validate_cursor_epoch(cursor)
            }
            TurnOrigin::Upstream(_) | TurnOrigin::Internal | TurnOrigin::Job(..) => Ok(()),
        }
    }

    /// Leaves the event of a turn that ended behind.
    fn finish_event(&mut self, origin: TurnOrigin<'_>) {
        if let TurnOrigin::Upstream(cursor) = origin {
            if self.inbox.contains(cursor) {
                self.inbox.finish(cursor);
            } else if self.inbox.next().is_none() {
                self.upstream_cursor = Some(cursor.clone());
            }
        }
    }

    fn close_turn(&mut self) -> Option<OpenTurn> {
        self.effects.clear();
        self.offered = None;
        self.open_turn.take()
    }

    /// The job that an earlier container did not finish. It comes before all others if it still
    /// waits.
    #[must_use]
    pub fn unfinished_job(&self) -> Option<&JobId> {
        match self.open_turn.as_ref()?.trigger() {
            TurnTrigger::Job(id) => Some(id),
            TurnTrigger::Upstream(_) | TurnTrigger::Internal(_) => None,
        }
    }

    /// Notes the job that a store hands out: the [unfinished](Self::unfinished_job) one if it
    /// waits, else the oldest one, if any. Only a job that was offered can open a turn.
    ///
    /// If the unfinished job no longer waits, it was withdrawn. Then its turn is discarded, with
    /// its journal, and returned, for the store to write that.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], or [`PlotError::TurnStillOpen`] if the turn of a job
    /// is one of `generation` itself.
    pub fn offer_job(
        &mut self,
        generation: Generation,
        job: Option<&JobId>,
    ) -> Result<Option<OpenTurn>, PlotError> {
        self.verify_owner(generation)?;
        let discarded = match (&self.open_turn, self.unfinished_job()) {
            (Some(open), Some(unfinished)) if job != Some(unfinished) => {
                if open.opened_by() == generation {
                    return Err(PlotError::TurnStillOpen { turn: open.turn() });
                }
                self.close_turn()
            }
            _ => None,
        };
        self.offered = job.cloned();
        Ok(discarded)
    }

    const fn validate_cursor_epoch(&self, cursor: &UpstreamCursor) -> Result<(), PlotError> {
        if let Some(boot) = &self.session_bootstrap
            && cursor.session_epoch() != boot.session_epoch()
        {
            return Err(PlotError::SessionEpochViolation {
                active_epoch: boot.session_epoch(),
                attempted_epoch: cursor.session_epoch(),
            });
        }
        Ok(())
    }

    /// Opens the turn at `expected_pos + 1` for `trigger`; see [`PlotStore::open_turn`](crate::PlotStore::open_turn).
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::PositionMismatch`],
    /// [`PlotError::SessionEpochViolation`], [`PlotError::NotNextEvent`], [`PlotError::JobGone`],
    /// [`PlotError::TurnStillOpen`] or [`PlotError::GenerationOverflow`].
    pub fn open_turn(
        &mut self,
        generation: Generation,
        expected_pos: InputPos,
        trigger: TurnTrigger,
    ) -> Result<OpenedTurn, PlotError> {
        self.verify_position(generation, expected_pos)?;
        if let TurnTrigger::Upstream(event) = &trigger {
            self.verify_next_event(event)?;
        }
        if let TurnTrigger::Job(id) = &trigger
            && self.offered.as_ref() != Some(id)
        {
            return Err(PlotError::JobGone { id: id.clone() });
        }
        let turn = TurnId::after(expected_pos).map_err(|_| PlotError::GenerationOverflow)?;
        let same_event = self
            .open_turn
            .as_ref()
            .filter(|open| *open.trigger() == trigger);
        let (current, abandoned) = if let Some(open) = same_event {
            let again = open.again(generation);
            (again.ok_or(PlotError::GenerationOverflow)?, None)
        } else {
            let abandoned = self.discard_abandoned(generation)?;
            (OpenTurn::first(turn, trigger, generation), abandoned)
        };
        self.open_turn = Some(current.clone());
        let prior_effects = self
            .effects
            .iter()
            .map(|(slot, record)| ((slot.key().clone(), slot.occurrence()), record.clone()))
            .collect();
        Ok(OpenedTurn::new(current, prior_effects, abandoned))
    }

    /// Replaces the session; see [`PlotStore::save_session_bootstrap`](crate::PlotStore::save_session_bootstrap).
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::SessionEpochViolation`] or
    /// [`PlotError::TurnStillOpen`].
    pub fn save_session_bootstrap(
        &mut self,
        generation: Generation,
        bootstrap: &SessionBootstrap,
    ) -> Result<(), PlotError> {
        self.verify_owner(generation)?;
        if let Some(existing) = &self.session_bootstrap {
            if bootstrap.session_epoch() < existing.session_epoch() {
                return Err(PlotError::SessionEpochViolation {
                    active_epoch: existing.session_epoch(),
                    attempted_epoch: bootstrap.session_epoch(),
                });
            }
            if bootstrap.session_epoch() == existing.session_epoch()
                && bootstrap.initial_cursor() != existing.initial_cursor()
            {
                return Err(PlotError::SessionEpochViolation {
                    active_epoch: existing.session_epoch(),
                    attempted_epoch: bootstrap.session_epoch(),
                });
            }
        }
        if let Some(open) = &self.open_turn
            && open.opened_by() == generation
            && !self.holds_event_of(open)
            && let TurnTrigger::Upstream(event) = open.trigger()
            && event.session_epoch() != bootstrap.session_epoch()
        {
            return Err(PlotError::TurnStillOpen { turn: open.turn() });
        }
        self.session_bootstrap = Some(bootstrap.clone());
        Ok(())
    }

    /// Whether an event that arrived as [`Arrival::Named`] is recognized by `digest`.
    #[must_use]
    pub fn knows(&self, digest: &[u8; 32]) -> bool {
        self.known.contains(digest)
    }

    /// Keeps what upstream sent; see [`PlotStore::receive`](crate::PlotStore::receive).
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`] or [`PlotError::SessionEpochViolation`].
    pub fn receive(
        &mut self,
        generation: Generation,
        arrival: &Arrival,
    ) -> Result<Receipt, PlotError> {
        self.verify_owner(generation)?;
        self.validate_cursor_epoch(arrival.cursor())?;
        if self.upstream_cursor.as_ref() == Some(arrival.cursor())
            || self.inbox.contains(arrival.cursor())
        {
            return Ok(Receipt::KNOWN);
        }
        let forgotten = match arrival.identity() {
            None => Vec::new(),
            Some(identity) => match self.known.add(identity) {
                None => return Ok(Receipt::KNOWN),
                Some(forgotten) => forgotten,
            },
        };
        if let Some(event) = arrival.event() {
            self.inbox.push(event.clone());
        }
        self.upstream_cursor = Some(arrival.cursor().clone());
        Ok(Receipt::new(Reception::New, forgotten))
    }

    /// Moves the cursor without a turn; see [`PlotStore::advance_level0_cursor`](crate::PlotStore::advance_level0_cursor).
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::PositionMismatch`],
    /// [`PlotError::SessionEpochViolation`], [`PlotError::NotNextEvent`] or
    /// [`PlotError::TurnStillOpen`].
    pub fn advance_level0_cursor(
        &mut self,
        generation: Generation,
        advance: CursorAdvance,
        cursor: &UpstreamCursor,
    ) -> Result<(), PlotError> {
        self.verify_position(generation, advance.expected_pos())?;
        self.validate_cursor_epoch(cursor)?;
        if let Some(next) = self.inbox.next() {
            return Err(PlotError::NotNextEvent { next: next.clone() });
        }
        let _abandoned = self.discard_abandoned(generation)?;
        self.upstream_cursor = Some(cursor.clone());
        self.input_pos = advance.next_pos();
        Ok(())
    }

    /// Journals `slot` as in flight if it is new; see [`PlotStore::record_intent`](crate::PlotStore::record_intent).
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`] or [`PlotError::TurnNotOpen`].
    pub fn record_intent(
        &mut self,
        generation: Generation,
        slot: EffectSlot,
    ) -> Result<IntentOutcome, PlotError> {
        self.verify_owner(generation)?;
        let _open = self.verify_opened(generation, slot.turn())?;
        if let Some(existing) = self.effects.get(&slot) {
            return Ok(IntentOutcome::AlreadyRecorded(existing.clone()));
        }
        let _previous = self.effects.insert(slot, EffectRecord::InFlight);
        Ok(IntentOutcome::RecordedNew)
    }

    /// Checks that `slot` is in flight; see [`PlotStore::prepare_ambiguous_retry`](crate::PlotStore::prepare_ambiguous_retry).
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`] or [`PlotError::NotInFlight`].
    pub fn prepare_ambiguous_retry(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
    ) -> Result<(), PlotError> {
        self.verify_owner(generation)?;
        match self.effects.get(slot) {
            Some(EffectRecord::InFlight) => Ok(()),
            Some(EffectRecord::Completed { .. }) | None => {
                Err(PlotError::NotInFlight { slot: slot.clone() })
            }
        }
    }

    /// Completes `slot`; see [`PlotStore::record_outcome`](crate::PlotStore::record_outcome).
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`] or [`PlotError::MissingIntent`].
    pub fn record_outcome(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
        outcome: RecordedOutcome,
    ) -> Result<(), PlotError> {
        self.verify_owner(generation)?;
        if !self.effects.contains_key(slot) {
            return Err(PlotError::MissingIntent { slot: slot.clone() });
        }
        let _previous = self
            .effects
            .insert(slot.clone(), EffectRecord::Completed { outcome });
        Ok(())
    }

    /// Closes the turn and moves the position; see [`PlotStore::commit_turn`](crate::PlotStore::commit_turn).
    ///
    /// The turn's draft is the caller's to apply, once this has accepted the commit.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::PositionMismatch`],
    /// [`PlotError::TurnNotOpen`], [`PlotError::SessionEpochViolation`] or
    /// [`PlotError::UnconsumedEffect`].
    pub fn commit_turn(&mut self, commit: &TurnCommit<'_>) -> Result<(), PlotError> {
        self.verify_position(commit.generation(), commit.expected_pos())?;
        let open = self.verify_opened(commit.generation(), commit.turn())?;
        self.verify_end(open, commit.origin())?;
        if let Some(unconsumed) = self.effects.keys().find(|slot| {
            let probe = (slot.key().clone(), slot.occurrence());
            !commit.consumed().contains(&probe)
        }) {
            return Err(PlotError::UnconsumedEffect {
                slot: unconsumed.clone(),
            });
        }
        self.finish_event(commit.origin());
        self.input_pos = commit.next_pos();
        let _committed = self.close_turn();
        Ok(())
    }

    /// Closes a quarantined turn; see [`PlotStore::skip_poison_turn`](crate::PlotStore::skip_poison_turn).
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::PositionMismatch`],
    /// [`PlotError::TurnNotOpen`] or [`PlotError::SessionEpochViolation`].
    pub fn skip_poison_turn(
        &mut self,
        generation: Generation,
        turn: TurnId,
        advance: CursorAdvance,
        origin: TurnOrigin<'_>,
    ) -> Result<(), PlotError> {
        self.verify_position(generation, advance.expected_pos())?;
        let open = self
            .open_turn
            .as_ref()
            .filter(|open| open.turn() == turn)
            .ok_or(PlotError::TurnNotOpen { turn })?;
        self.verify_end(open, origin)?;
        self.finish_event(origin);
        self.input_pos = advance.next_pos();
        let _skipped = self.close_turn();
        Ok(())
    }
}

//! What a Plot holds beside the program's data, and the rules by which it changes.

use std::collections::BTreeMap;

use crate::effect::{EffectRecord, EffectSlot, IntentOutcome, RecordedOutcome};
use crate::fence::{Generation, InputPos, SessionBootstrap, TurnId, TurnOrigin, UpstreamCursor};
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
    /// Journal of `open_turn`; empty when no turn is open.
    effects: BTreeMap<EffectSlot, EffectRecord>,
}

impl PlotState {
    /// State that a store read back after raising the generation to that of `snapshot`.
    ///
    /// `effects` is the journal of the snapshot's open turn.
    #[must_use]
    pub fn claimed(snapshot: PlotSnapshot, effects: BTreeMap<EffectSlot, EffectRecord>) -> Self {
        let (generation, input_pos, open_turn, session_bootstrap, upstream_cursor) =
            snapshot.into_parts();
        Self {
            generation: Some(generation),
            input_pos,
            open_turn,
            session_bootstrap,
            upstream_cursor,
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

    /// Upstream resume cursor of the last committed turn, if any.
    #[must_use]
    pub const fn upstream_cursor(&self) -> Option<&UpstreamCursor> {
        self.upstream_cursor.as_ref()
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
        Ok(
            PlotSnapshot::new(next_gen, self.input_pos, self.open_turn.clone())
                .with_session_state(self.session_bootstrap.clone(), self.upstream_cursor.clone()),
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
            && !open.is_abandoned(generation, self.session_bootstrap.as_ref())
        {
            return Err(PlotError::TurnStillOpen { turn: open.turn() });
        }
        Ok(self.close_turn())
    }

    fn close_turn(&mut self) -> Option<OpenTurn> {
        self.effects.clear();
        self.open_turn.take()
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
    /// [`PlotError::SessionEpochViolation`], [`PlotError::TurnStillOpen`] or
    /// [`PlotError::GenerationOverflow`].
    pub fn open_turn(
        &mut self,
        generation: Generation,
        expected_pos: InputPos,
        trigger: TurnTrigger,
    ) -> Result<OpenedTurn, PlotError> {
        self.verify_position(generation, expected_pos)?;
        if let TurnTrigger::Upstream(event) = &trigger {
            self.validate_cursor_epoch(event)?;
        }
        let turn = TurnId::after(expected_pos).map_err(|_| PlotError::GenerationOverflow)?;
        let same_event = self
            .open_turn
            .as_ref()
            .filter(|open| *open.trigger() == trigger)
            .map(OpenTurn::attempts);
        let (earlier, abandoned) = match same_event {
            Some(attempts) => (attempts, None),
            None => (0, self.discard_abandoned(generation)?),
        };
        let attempts = earlier
            .checked_add(1)
            .ok_or(PlotError::GenerationOverflow)?;
        let current = OpenTurn::new(turn, trigger, generation, attempts);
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
            && let TurnTrigger::Upstream(event) = open.trigger()
            && event.session_epoch() != bootstrap.session_epoch()
        {
            return Err(PlotError::TurnStillOpen { turn: open.turn() });
        }
        self.session_bootstrap = Some(bootstrap.clone());
        Ok(())
    }

    /// Moves the cursor without a turn; see [`PlotStore::advance_level0_cursor`](crate::PlotStore::advance_level0_cursor).
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::StaleGeneration`], [`PlotError::PositionMismatch`],
    /// [`PlotError::SessionEpochViolation`] or [`PlotError::TurnStillOpen`].
    pub fn advance_level0_cursor(
        &mut self,
        generation: Generation,
        advance: CursorAdvance,
        cursor: &UpstreamCursor,
    ) -> Result<(), PlotError> {
        self.verify_position(generation, advance.expected_pos())?;
        self.validate_cursor_epoch(cursor)?;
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
        if !open.trigger().matches_origin(commit.origin()) {
            return Err(PlotError::TurnNotOpen {
                turn: commit.turn(),
            });
        }
        if let TurnOrigin::Upstream(cursor) = commit.origin() {
            self.validate_cursor_epoch(cursor)?;
        }
        if let Some(unconsumed) = self.effects.keys().find(|slot| {
            let probe = (slot.key().clone(), slot.occurrence());
            !commit.consumed().contains(&probe)
        }) {
            return Err(PlotError::UnconsumedEffect {
                slot: unconsumed.clone(),
            });
        }
        match commit.origin() {
            TurnOrigin::Upstream(cursor) => {
                self.upstream_cursor = Some(cursor.clone());
            }
            TurnOrigin::Internal => {}
        }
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
        if !self
            .open_turn
            .as_ref()
            .is_some_and(|open| open.turn() == turn && open.trigger().matches_origin(origin))
        {
            return Err(PlotError::TurnNotOpen { turn });
        }
        if let TurnOrigin::Upstream(cursor) = origin {
            self.validate_cursor_epoch(cursor)?;
            self.upstream_cursor = Some(cursor.clone());
        }
        self.input_pos = advance.next_pos();
        let _skipped = self.close_turn();
        Ok(())
    }
}

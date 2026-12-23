//! Reference in-memory [`PlotStore`] implementation for unit tests and falsification harnesses.

use std::collections::BTreeMap;

use crate::draft::{DraftArithError, KeyExpiry, WriteOp, WriteOpRef, parse_decimal_i64};
use crate::effect::{EffectRecord, EffectSlot, IntentOutcome, RecordedOutcome};
use crate::fence::{Generation, InputPos, SessionBootstrap, TurnId, TurnOrigin, UpstreamCursor};
use crate::plot::{
    CursorAdvance, FencedCommand, FencedReply, PlotError, PlotSnapshot, PlotStore, TurnCommit,
};
use crate::turn::{OpenTurn, OpenedTurn, TurnTrigger};

#[derive(Debug, Clone, PartialEq, Eq)]
struct StoredValue {
    bytes: Vec<u8>,
    expiry: KeyExpiry,
}

/// Reference single-Plot store kept entirely in memory.
///
/// For Experiment 1b (full runner kill), `lenticel-harness` hosts `MemoryPlot` in
/// a separate store process over a local Unix socket so `MemoryPlot` outlives
/// killed runner processes.
#[derive(Debug, Clone, Default)]
pub struct MemoryPlot {
    generation: Option<Generation>,
    input_pos: InputPos,
    open_turn: Option<OpenTurn>,
    session_bootstrap: Option<SessionBootstrap>,
    upstream_cursor: Option<UpstreamCursor>,
    data: BTreeMap<Vec<u8>, StoredValue>,
    /// Journal of `open_turn`; empty when no turn is open.
    effects: BTreeMap<EffectSlot, EffectRecord>,
}

impl MemoryPlot {
    /// Creates an unclaimed empty Plot at [`InputPos::ZERO`].
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Current generation of the Plot, or `None` before the first [`PlotStore::claim`].
    #[must_use]
    pub const fn current_generation(&self) -> Option<Generation> {
        self.generation
    }

    /// Last durably committed logical input stream position.
    #[must_use]
    pub const fn committed_pos(&self) -> InputPos {
        self.input_pos
    }

    /// Recorded [`KeyExpiry`] of `key` in committed storage.
    #[must_use]
    pub fn committed_expiry(&self, key: &[u8]) -> Option<KeyExpiry> {
        self.data.get(key).map(|entry| entry.expiry)
    }

    fn verify_owner(&self, attempted: Generation) -> Result<(), PlotError> {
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

    fn resolve_expiry(&self, key: &[u8], requested: KeyExpiry) -> KeyExpiry {
        match requested {
            KeyExpiry::PreserveExisting => self
                .data
                .get(key)
                .map_or(KeyExpiry::Persistent, |entry| entry.expiry),
            KeyExpiry::Persistent | KeyExpiry::AfterMs(_) | KeyExpiry::AtUnixMs(_) => requested,
        }
    }

    fn put_resolved(&mut self, key: Vec<u8>, value: Vec<u8>, requested: KeyExpiry) {
        let expiry = self.resolve_expiry(&key, requested);
        let _previous = self.data.insert(
            key,
            StoredValue {
                bytes: value,
                expiry,
            },
        );
    }
}

impl PlotStore for MemoryPlot {
    fn claim(&mut self) -> Result<PlotSnapshot, PlotError> {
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

    fn verify_generation(&self, generation: Generation) -> Result<(), PlotError> {
        self.verify_owner(generation)
    }

    fn open_turn(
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

    fn save_session_bootstrap(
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

    fn advance_level0_cursor(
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

    fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, PlotError> {
        Ok(self.data.get(key).map(|entry| entry.bytes.clone()))
    }

    fn record_intent(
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

    fn prepare_ambiguous_retry(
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

    fn record_outcome(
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

    fn commit_turn(&mut self, commit: &TurnCommit<'_>) -> Result<(), PlotError> {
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
        for op in commit.draft().ops() {
            match op {
                WriteOpRef::Put { key, value, expiry } => {
                    self.put_resolved(key.to_vec(), value.to_vec(), expiry);
                }
                WriteOpRef::Delete { key } => {
                    let _removed = self.data.remove(key);
                }
            }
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

    fn skip_poison_turn(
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

    fn execute_fenced(
        &mut self,
        generation: Generation,
        command: &FencedCommand,
    ) -> Result<FencedReply, PlotError> {
        self.verify_owner(generation)?;
        match command {
            FencedCommand::Write(WriteOp::Put { key, value, expiry }) => {
                self.put_resolved(key.clone(), value.clone(), *expiry);
                Ok(FencedReply::Applied)
            }
            FencedCommand::Write(WriteOp::Delete { key }) => {
                let _removed = self.data.remove(key.as_slice());
                Ok(FencedReply::Applied)
            }
            FencedCommand::AddI64 { key, delta } => {
                let base = match self.data.get(key.as_slice()) {
                    None => 0_i64,
                    Some(entry) => {
                        parse_decimal_i64(&entry.bytes).map_err(PlotError::Arithmetic)?
                    }
                };
                let sum = base
                    .checked_add(*delta)
                    .ok_or(PlotError::Arithmetic(DraftArithError::Overflow))?;
                self.put_resolved(
                    key.clone(),
                    sum.to_string().into_bytes(),
                    KeyExpiry::PreserveExisting,
                );
                Ok(FencedReply::Integer(sum))
            }
            FencedCommand::Native { protocol, .. } => Err(PlotError::UnsupportedNativeCommand {
                protocol: protocol.clone(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;
    use crate::draft::Draft;
    use crate::effect::{
        EffectKey, EffectOccurrence, FailureKind, RecordedResponse, ReplayDecision,
        decide_turn_replay,
    };

    fn sample_key(path: &str, tag: u8) -> EffectKey {
        EffectKey::new("POST", path, [tag; 32])
    }

    fn timer(tag: u8) -> TurnTrigger {
        TurnTrigger::Internal(vec![tag])
    }

    fn seq(epoch: u64, cursor: &[u8]) -> UpstreamCursor {
        UpstreamCursor::new(epoch, cursor.to_vec())
    }

    fn session(epoch: u64, cursor: &[u8]) -> SessionBootstrap {
        SessionBootstrap::new(epoch, b"s".to_vec(), cursor.to_vec(), Vec::new())
    }

    /// Opens `trigger` at position 1, completes one request in it, then loses the runner.
    fn die_after_one_request(plot: &mut MemoryPlot, trigger: TurnTrigger) -> Generation {
        let g = plot.claim().expect("claim").generation();
        let turn = plot
            .open_turn(g, InputPos::ZERO, trigger)
            .expect("open")
            .turn();
        let slot = EffectSlot::new(turn, sample_key("/send", 7), EffectOccurrence::FIRST);
        let _new = plot.record_intent(g, slot.clone()).expect("intent");
        let reply = RecordedOutcome::Response(RecordedResponse::new(200, Vec::new(), Vec::new()));
        plot.record_outcome(g, &slot, reply).expect("outcome");
        plot.claim().expect("take over").generation()
    }

    fn advance(from: u64, to: u64) -> CursorAdvance {
        CursorAdvance::try_new(InputPos::new(from), InputPos::new(to)).expect("valid advance")
    }

    #[test]
    fn new_and_reset_sessions_resume_from_initial_cursor_before_first_turn_commits() {
        // Reproduces v0.3 Review Item 1: fresh session & epoch-2 reset before any epoch-2 turn commits.
        let mut plot = MemoryPlot::new();
        let g1 = plot.claim().expect("g1").generation();

        let boot_e1 = SessionBootstrap::new(
            1,
            b"sess-e1".to_vec(),
            b"seq:10".to_vec(),
            b"READY-1".to_vec(),
        );
        plot.save_session_bootstrap(g1, &boot_e1)
            .expect("save epoch 1 bootstrap");

        // Trying to move initial_cursor inside the same epoch 1 is forbidden!
        let forged_e1 = SessionBootstrap::new(
            1,
            b"sess-e1".to_vec(),
            b"seq:13".to_vec(),
            b"READY-1+GUILD".to_vec(),
        );
        assert_eq!(
            plot.save_session_bootstrap(g1, &forged_e1),
            Err(PlotError::SessionEpochViolation {
                active_epoch: 1,
                attempted_epoch: 1,
            }),
            "save_session_bootstrap must never move initial_cursor within the same epoch"
        );

        // Runner dies before Turn 1 commits -> g2 resumes from epoch 1's initial_cursor ("seq:10")!
        let snap2 = plot.claim().expect("g2");
        let resume2 = snap2
            .effective_resume_point()
            .expect("resume point available immediately on new session");
        assert_eq!(resume2.session_epoch(), 1, "epoch 1");
        assert_eq!(
            resume2.cursor(),
            b"seq:10",
            "must resume from session-open initial_cursor before first turn commits"
        );

        // Turn 1 commits at seq:11 in epoch 1.
        let g2 = snap2.generation();
        let cur_e1 = UpstreamCursor::new(1, b"seq:11".to_vec());
        let _opened = plot
            .open_turn(g2, InputPos::ZERO, TurnTrigger::Upstream(cur_e1.clone()))
            .expect("open turn 1");
        let draft = Draft::new();
        let commit1 = TurnCommit::new(
            g2,
            TurnId::FIRST,
            advance(0, 1),
            TurnOrigin::Upstream(&cur_e1),
            &draft,
        );
        plot.commit_turn(&commit1).expect("commit turn 1");

        // Upstream session expires and resets to epoch 2 starting at seq:500; runner dies immediately!
        let boot_e2 = SessionBootstrap::new(
            2,
            b"sess-e2".to_vec(),
            b"seq:500".to_vec(),
            b"READY-2".to_vec(),
        );
        plot.save_session_bootstrap(g2, &boot_e2)
            .expect("save epoch 2 bootstrap");

        let snap3 = plot.claim().expect("g3 after runner crash");
        let resume3 = snap3
            .effective_resume_point()
            .expect("resume point for epoch 2");
        assert_eq!(resume3.session_epoch(), 2, "epoch 2");
        assert_eq!(
            resume3.cursor(),
            b"seq:500",
            "must resume from epoch 2 initial_cursor, ignoring stale epoch 1 committed cursor"
        );
    }

    #[test]
    fn committed_counter_lifetime_survives_next_turn_incr_by_and_level0_cursor_advances() {
        // Reproduces v0.3 Review: stored rate-limit counter TTL preserved across turns + Level-0 cursor save.
        let mut plot = MemoryPlot::new();
        let g1 = plot.claim().expect("g1").generation();

        let _opened1 = plot
            .open_turn(g1, InputPos::ZERO, timer(1))
            .expect("open turn 1");
        // Turn 1 creates a rate-limit counter with a 30s TTL.
        let mut draft1 = Draft::new();
        draft1.put_with_expiry(
            b"rate:user1".to_vec(),
            b"1".to_vec(),
            KeyExpiry::AfterMs(30_000),
        );
        let commit1 = TurnCommit::new(
            g1,
            TurnId::FIRST,
            advance(0, 1),
            TurnOrigin::Internal,
            &draft1,
        );
        plot.commit_turn(&commit1).expect("commit turn 1");
        assert_eq!(
            plot.committed_expiry(b"rate:user1"),
            Some(KeyExpiry::AfterMs(30_000)),
            "initial 30s TTL stored"
        );

        // Turn 2 increments the existing counter without touching its TTL in Turn 2.
        let mut draft2 = Draft::new();
        let base = plot.read(b"rate:user1").expect("read");
        let updated = draft2
            .incr_by(b"rate:user1".to_vec(), 1, base.as_deref())
            .expect("incr_by");
        assert_eq!(updated, 2, "1 + 1 = 2");

        let turn2 = plot
            .open_turn(g1, InputPos::new(1), timer(2))
            .expect("open turn 2")
            .turn();
        let commit2 = TurnCommit::new(g1, turn2, advance(1, 2), TurnOrigin::Internal, &draft2);
        plot.commit_turn(&commit2).expect("commit turn 2");

        assert_eq!(
            plot.read(b"rate:user1").expect("read"),
            Some(b"2".to_vec()),
            "counter incremented to 2"
        );
        assert_eq!(
            plot.committed_expiry(b"rate:user1"),
            Some(KeyExpiry::AfterMs(30_000)),
            "KeyExpiry::PreserveExisting must keep stored 30s TTL across turns"
        );

        // Level-0 cursor checkpoint advances cleanly under generation fence.
        let boot = SessionBootstrap::new(1, b"s1".to_vec(), b"0".to_vec(), Vec::new());
        plot.save_session_bootstrap(g1, &boot).expect("boot");
        let l0_cur = UpstreamCursor::new(1, b"99".to_vec());
        plot.advance_level0_cursor(g1, advance(2, 5), &l0_cur)
            .expect("level-0 cursor advance");
        assert_eq!(plot.committed_pos(), InputPos::new(5), "pos at 5");
    }

    #[test]
    fn attempts_of_one_event_survive_runner_crashes_until_it_is_skipped() {
        let mut plot = MemoryPlot::new();
        let g0 = plot.claim().expect("g0").generation();
        plot.save_session_bootstrap(g0, &session(1, b"100"))
            .expect("session");
        let event = seq(1, b"101");

        for attempt in 1..=3 {
            let g = plot.claim().expect("claim").generation();
            let opened = plot
                .open_turn(g, InputPos::ZERO, TurnTrigger::Upstream(event.clone()))
                .expect("open");
            assert_eq!(opened.attempts(), attempt, "one more per delivery");
        }

        let snap = plot.claim().expect("operator's claim");
        assert_eq!(
            snap.open_turn().map(OpenTurn::attempts),
            Some(3),
            "a new runner sees the count"
        );
        let (g, step) = (snap.generation(), advance(0, 1));
        assert_eq!(
            plot.skip_poison_turn(g, TurnId::FIRST, step, TurnOrigin::Internal),
            Err(PlotError::TurnNotOpen {
                turn: TurnId::FIRST
            }),
            "a skip cannot leave the upstream cursor behind"
        );
        plot.skip_poison_turn(g, TurnId::FIRST, step, TurnOrigin::Upstream(&event))
            .expect("skip");
        let after = plot.claim().expect("claim");
        assert_eq!(after.open_turn(), None, "nothing left open");
        assert_eq!(
            after.upstream_cursor(),
            Some(&event),
            "cursor moved past it"
        );
    }

    #[test]
    fn an_event_does_not_inherit_a_lost_timer_turn() {
        let mut plot = MemoryPlot::new();
        let g0 = plot.claim().expect("g0").generation();
        plot.save_session_bootstrap(g0, &session(1, b"100"))
            .expect("session");
        let g = die_after_one_request(&mut plot, timer(1));

        let event = seq(1, b"101");
        let opened = plot
            .open_turn(g, InputPos::ZERO, TurnTrigger::Upstream(event.clone()))
            .expect("open");
        assert_eq!(opened.attempts(), 1, "first delivery of this event");
        assert!(opened.prior_effects().is_empty(), "no foreign journal");
        assert_eq!(
            opened.abandoned().map(OpenTurn::trigger),
            Some(&timer(1)),
            "the lost turn is reported"
        );
        let draft = Draft::new();
        let origin = TurnOrigin::Upstream(&event);
        plot.commit_turn(&TurnCommit::new(
            g,
            opened.turn(),
            advance(0, 1),
            origin,
            &draft,
        ))
        .expect("the event commits");
    }

    #[test]
    fn a_new_epoch_does_not_inherit_the_turn_of_the_old_one() {
        let mut plot = MemoryPlot::new();
        let g0 = plot.claim().expect("g0").generation();
        plot.save_session_bootstrap(g0, &session(1, b"100"))
            .expect("epoch 1");
        let g = die_after_one_request(&mut plot, TurnTrigger::Upstream(seq(1, b"101")));
        plot.save_session_bootstrap(g, &session(2, b"0"))
            .expect("epoch 2");
        let opened = plot
            .open_turn(g, InputPos::ZERO, TurnTrigger::Upstream(seq(2, b"1")))
            .expect("open");
        assert_eq!(opened.attempts(), 1, "first delivery of this event");
        assert!(opened.prior_effects().is_empty(), "no foreign journal");
    }

    #[test]
    fn a_timer_cannot_displace_an_event_that_will_be_delivered_again() {
        let mut plot = MemoryPlot::new();
        let g0 = plot.claim().expect("g0").generation();
        plot.save_session_bootstrap(g0, &session(1, b"100"))
            .expect("session");
        let event = TurnTrigger::Upstream(seq(1, b"101"));
        let g = die_after_one_request(&mut plot, event.clone());
        let held = PlotError::TurnStillOpen {
            turn: TurnId::FIRST,
        };

        assert_eq!(
            plot.open_turn(g, InputPos::ZERO, timer(1)),
            Err(held.clone()),
            "the timer waits"
        );
        assert_eq!(
            plot.advance_level0_cursor(g, advance(0, 1), &seq(1, b"101")),
            Err(held),
            "Level 0 cannot drop the journal either"
        );
        let opened = plot
            .open_turn(g, InputPos::ZERO, event)
            .expect("redelivery");
        assert_eq!(opened.attempts(), 2, "second delivery");
        assert_eq!(opened.prior_effects().len(), 1, "its journal is intact");
    }

    #[test]
    fn a_session_reset_waits_for_the_running_turn() {
        let mut plot = MemoryPlot::new();
        let g = plot.claim().expect("claim").generation();
        plot.save_session_bootstrap(g, &session(1, b"100"))
            .expect("epoch 1");
        let event = seq(1, b"101");
        let turn = plot
            .open_turn(g, InputPos::ZERO, TurnTrigger::Upstream(event.clone()))
            .expect("open")
            .turn();
        assert_eq!(
            plot.save_session_bootstrap(g, &session(2, b"0")),
            Err(PlotError::TurnStillOpen { turn }),
            "the running turn could no longer commit"
        );
        assert_eq!(
            plot.open_turn(g, InputPos::ZERO, timer(1)),
            Err(PlotError::TurnStillOpen { turn }),
            "one turn at a time"
        );
        let draft = Draft::new();
        let origin = TurnOrigin::Upstream(&event);
        plot.commit_turn(&TurnCommit::new(g, turn, advance(0, 1), origin, &draft))
            .expect("commit");
        plot.save_session_bootstrap(g, &session(2, b"0"))
            .expect("epoch 2 after the commit");
    }

    #[test]
    fn effects_and_commits_need_the_turn_opened_by_this_generation() {
        let mut plot = MemoryPlot::new();
        let g = die_after_one_request(&mut plot, timer(1));
        let turn = TurnId::FIRST;
        let not_open = PlotError::TurnNotOpen { turn };
        let slot = EffectSlot::new(turn, sample_key("/send", 8), EffectOccurrence::FIRST);
        assert_eq!(
            plot.record_intent(g, slot),
            Err(not_open.clone()),
            "intent before open_turn"
        );
        let draft = Draft::new();
        let commit = TurnCommit::new(g, turn, advance(0, 1), TurnOrigin::Internal, &draft);
        assert_eq!(
            plot.commit_turn(&commit),
            Err(not_open),
            "commit before open_turn"
        );
    }

    #[test]
    fn partial_parallel_crash_holds_unknown_request_and_replays_transport_failure() {
        let mut plot = MemoryPlot::new();
        let g1 = plot.claim().expect("g1").generation();
        let turn = plot
            .open_turn(g1, InputPos::ZERO, timer(1))
            .expect("open")
            .turn();
        let fx_a = sample_key("https://api.example/a", 1);
        let fx_b = sample_key("https://api.example/b", 2);
        let slot_a = EffectSlot::new(turn, fx_a.clone(), EffectOccurrence::FIRST);
        let slot_b = EffectSlot::new(turn, fx_b.clone(), EffectOccurrence::FIRST);

        assert_eq!(
            plot.record_intent(g1, slot_a.clone()).expect("intent a"),
            IntentOutcome::RecordedNew,
            "record A"
        );
        let out_a =
            RecordedOutcome::Response(RecordedResponse::new(200, Vec::new(), b"A".to_vec()));
        plot.record_outcome(g1, &slot_a, out_a.clone())
            .expect("complete A");

        let g2 = plot.claim().expect("g2").generation();
        let reopened = plot
            .open_turn(g2, InputPos::ZERO, timer(1))
            .expect("reopen");
        let prior = reopened.prior_effects();
        let mut consumed = BTreeSet::new();

        assert_eq!(
            decide_turn_replay(prior, &consumed, &fx_b, EffectOccurrence::FIRST),
            ReplayDecision::HoldUntilPriorConsumed,
            "B held while A unconsumed"
        );
        assert_eq!(
            decide_turn_replay(prior, &consumed, &fx_a, EffectOccurrence::FIRST),
            ReplayDecision::Reuse(&out_a),
            "A reuses response"
        );
        let _a_done = consumed.insert((fx_a, EffectOccurrence::FIRST));
        assert_eq!(
            decide_turn_replay(prior, &consumed, &fx_b, EffectOccurrence::FIRST),
            ReplayDecision::SendNew,
            "B released once A consumed"
        );

        let _b_intent = plot.record_intent(g2, slot_b.clone()).expect("intent b");
        let out_b = RecordedOutcome::TransportFailure {
            kind: FailureKind::TimedOut,
            detail: "timeout".to_owned(),
        };
        plot.record_outcome(g2, &slot_b, out_b)
            .expect("record failure");
        let _b_done = consumed.insert((fx_b, EffectOccurrence::FIRST));

        let draft = Draft::new();
        let commit = TurnCommit::new(g2, turn, advance(0, 1), TurnOrigin::Internal, &draft)
            .with_consumed(&consumed);
        plot.commit_turn(&commit)
            .expect("turn commits once both consumed");
    }
}

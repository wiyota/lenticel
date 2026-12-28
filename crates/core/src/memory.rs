//! Reference in-memory [`PlotStore`] implementation for unit tests and falsification harnesses.

use std::collections::{BTreeMap, BTreeSet};

use crate::board::{Board, BoardError, Offer, Offers};
use crate::draft::{DraftArithError, KeyExpiry, WriteOp, WriteOpRef, parse_decimal_i64};
use crate::effect::{EffectSlot, IntentOutcome, RecordedOutcome};
use crate::fence::{Generation, InputPos, SessionBootstrap, TurnId, TurnOrigin, UpstreamCursor};
use crate::inbox::{Arrival, Reception};
use crate::job::{Desk, Job, JobError, JobId, JobState, Jobs};
use crate::plot::{
    CursorAdvance, FencedCommand, FencedReply, PlotError, PlotSnapshot, PlotStore, TurnCommit,
};
use crate::state::PlotState;
use crate::turn::{OpenedTurn, TurnTrigger};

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
    state: PlotState,
    data: BTreeMap<Vec<u8>, StoredValue>,
    offers: Offers,
    desk: Desk,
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
        self.state.generation()
    }

    /// Last durably committed logical input stream position.
    #[must_use]
    pub const fn committed_pos(&self) -> InputPos {
        self.state.input_pos()
    }

    /// Recorded [`KeyExpiry`] of `key` in committed storage.
    #[must_use]
    pub fn committed_expiry(&self, key: &[u8]) -> Option<KeyExpiry> {
        self.data.get(key).map(|entry| entry.expiry)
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

    /// Changes the state for `job`, unless it does not wait.
    fn change_for<T>(
        &mut self,
        job: Option<&JobId>,
        change: impl FnOnce(&mut PlotState) -> Result<T, PlotError>,
    ) -> Result<T, PlotError> {
        let mut state = self.state.clone();
        let answer = change(&mut state)?;
        if let Some(id) = job.filter(|id| self.desk.waiting(id).is_none()) {
            return Err(PlotError::JobGone { id: id.clone() });
        }
        self.state = state;
        Ok(answer)
    }

    fn finish_job(&mut self, origin: TurnOrigin<'_>) {
        if let TurnOrigin::Job(id, end) = origin {
            self.desk.end(id, end);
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

impl Board for MemoryPlot {
    fn known(&mut self, digests: &[[u8; 32]]) -> Result<BTreeSet<[u8; 32]>, BoardError> {
        let known = digests.iter().filter(|digest| self.state.knows(digest));
        Ok(known.copied().collect())
    }

    fn leave(&mut self, offer: &Offer) -> Result<(), BoardError> {
        self.offers.leave(offer);
        Ok(())
    }

    fn offers(&mut self) -> Result<Vec<Offer>, BoardError> {
        Ok(self.offers.all())
    }

    fn remove(&mut self, digest: &[u8; 32]) -> Result<(), BoardError> {
        self.offers.remove(digest);
        Ok(())
    }

    fn post(&mut self, notice: &[u8]) -> Result<(), BoardError> {
        self.offers.post(notice);
        Ok(())
    }

    fn notice(&mut self) -> Result<Option<Vec<u8>>, BoardError> {
        Ok(self.offers.notice())
    }
}

impl Jobs for MemoryPlot {
    fn leave_job(&mut self, job: &Job) -> Result<JobState, JobError> {
        Ok(self.desk.leave(job))
    }

    fn job(&mut self, id: &JobId) -> Result<Option<JobState>, JobError> {
        Ok(self.desk.state(id))
    }

    fn forget_job(&mut self, id: &JobId) -> Result<Option<JobState>, JobError> {
        Ok(self.desk.forget(id))
    }
}

impl PlotStore for MemoryPlot {
    fn claim(&mut self) -> Result<PlotSnapshot, PlotError> {
        self.state.claim()
    }

    fn verify_generation(&self, generation: Generation) -> Result<(), PlotError> {
        self.state.verify_owner(generation)
    }

    fn next_job(&mut self, generation: Generation) -> Result<Option<Job>, PlotError> {
        let job = self.desk.next(self.state.unfinished_job()).cloned();
        let _discarded = self
            .state
            .offer_job(generation, job.as_ref().map(Job::id))?;
        Ok(job)
    }

    fn open_turn(
        &mut self,
        generation: Generation,
        expected_pos: InputPos,
        trigger: TurnTrigger,
    ) -> Result<OpenedTurn, PlotError> {
        let job = match &trigger {
            TurnTrigger::Job(id) => Some(id.clone()),
            TurnTrigger::Upstream(_) | TurnTrigger::Internal(_) => None,
        };
        self.change_for(job.as_ref(), |state| {
            state.open_turn(generation, expected_pos, trigger)
        })
    }

    fn save_session_bootstrap(
        &mut self,
        generation: Generation,
        bootstrap: &SessionBootstrap,
    ) -> Result<(), PlotError> {
        self.state.save_session_bootstrap(generation, bootstrap)
    }

    fn receive(
        &mut self,
        generation: Generation,
        arrival: &Arrival,
    ) -> Result<Reception, PlotError> {
        self.state
            .receive(generation, arrival)
            .map(|receipt| receipt.reception())
    }

    fn advance_level0_cursor(
        &mut self,
        generation: Generation,
        advance: CursorAdvance,
        cursor: &UpstreamCursor,
    ) -> Result<(), PlotError> {
        self.state
            .advance_level0_cursor(generation, advance, cursor)
    }

    fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, PlotError> {
        Ok(self.data.get(key).map(|entry| entry.bytes.clone()))
    }

    fn record_intent(
        &mut self,
        generation: Generation,
        slot: EffectSlot,
    ) -> Result<IntentOutcome, PlotError> {
        self.state.record_intent(generation, slot)
    }

    fn prepare_ambiguous_retry(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
    ) -> Result<(), PlotError> {
        self.state.prepare_ambiguous_retry(generation, slot)
    }

    fn record_outcome(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
        outcome: RecordedOutcome,
    ) -> Result<(), PlotError> {
        self.state.record_outcome(generation, slot, outcome)
    }

    fn commit_turn(&mut self, commit: &TurnCommit<'_>) -> Result<(), PlotError> {
        self.change_for(commit.origin().job(), |state| state.commit_turn(commit))?;
        self.finish_job(commit.origin());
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
        Ok(())
    }

    fn skip_poison_turn(
        &mut self,
        generation: Generation,
        turn: TurnId,
        advance: CursorAdvance,
        origin: TurnOrigin<'_>,
    ) -> Result<(), PlotError> {
        self.change_for(origin.job(), |state| {
            state.skip_poison_turn(generation, turn, advance, origin)
        })?;
        self.finish_job(origin);
        Ok(())
    }

    fn execute_fenced(
        &mut self,
        generation: Generation,
        command: &FencedCommand,
    ) -> Result<FencedReply, PlotError> {
        self.state.verify_owner(generation)?;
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
    use crate::inbox::ReceivedEvent;
    use crate::job::JobEnd;
    use crate::turn::OpenTurn;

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
        if matches!(trigger, TurnTrigger::Job(_)) {
            assert!(next(plot, g).is_some(), "offered");
        }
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

        let mut number = None;
        for attempt in 1..=3 {
            let g = plot.claim().expect("claim").generation();
            let opened = plot
                .open_turn(g, InputPos::ZERO, TurnTrigger::Upstream(event.clone()))
                .expect("open");
            assert_eq!(opened.attempts(), attempt, "one more per delivery");
            let number = *number.get_or_insert_with(|| opened.number());
            assert_eq!(opened.number(), number, "the event keeps its number");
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
        let lost = opened.abandoned().map(OpenTurn::number);
        assert!(lost < Some(opened.number()), "same position, later number");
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
    fn a_received_event_outlives_its_runner_and_its_session() {
        let event = |at: &[u8]| Arrival::Event(ReceivedEvent::new(seq(1, at), at.to_vec()));
        let mut plot = MemoryPlot::new();
        let g = plot.claim().expect("claim").generation();
        plot.save_session_bootstrap(g, &session(1, b"100"))
            .expect("epoch 1");
        for arrival in [
            event(b"101"),
            event(b"101"),
            event(b"102"),
            Arrival::Passed(seq(1, b"103")),
        ] {
            let _reception = plot.receive(g, &arrival).expect("receive");
        }
        let point = plot.claim().expect("claim");
        let resume = point.effective_resume_point().expect("session");
        assert_eq!(resume.cursor(), b"103", "upstream forgot what is before");
        assert_eq!(point.inbox().len(), 2, "one event came twice");

        let first = TurnTrigger::Upstream(seq(1, b"101"));
        let heir = die_after_one_request(&mut plot, first.clone());
        plot.save_session_bootstrap(heir, &session(2, b"0"))
            .expect("a new session need not wait");
        for trigger in [timer(1), TurnTrigger::Upstream(seq(1, b"102"))] {
            let refused = plot.open_turn(heir, InputPos::ZERO, trigger);
            assert!(refused.is_err(), "the first event is next: {refused:?}");
        }
        let opened = plot.open_turn(heir, InputPos::ZERO, first).expect("open");
        assert_eq!(opened.prior_effects().len(), 1, "its journal is intact");
        let consumed = opened.prior_effects().keys().cloned().collect();
        let (draft, cursor) = (Draft::new(), seq(1, b"101"));
        let origin = TurnOrigin::Upstream(&cursor);
        let commit = TurnCommit::new(heir, opened.turn(), advance(0, 1), origin, &draft);
        plot.commit_turn(&commit.with_consumed(&consumed))
            .expect("commit");

        let after = plot.claim().expect("claim");
        let left: Vec<_> = after.inbox().iter().map(ReceivedEvent::payload).collect();
        assert_eq!(left, [b"102"], "only the handled event is gone");
        let fresh = after.effective_resume_point().expect("session");
        assert_eq!(fresh.cursor(), b"0", "the new session starts at its start");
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

    fn leave(plot: &mut MemoryPlot, name: u8) -> JobId {
        let job = Job::new(JobId::new(vec![name]), vec![name]);
        assert_eq!(plot.leave_job(&job), Ok(JobState::Waiting), "left");
        job.id().clone()
    }

    /// The job that `plot` hands out next.
    fn next(plot: &mut MemoryPlot, g: Generation) -> Option<JobId> {
        plot.next_job(g).expect("owner").map(|job| job.id().clone())
    }

    fn reply() -> JobEnd {
        JobEnd::Reply(b"done".to_vec())
    }

    #[test]
    fn an_unfinished_job_comes_first_and_keeps_its_journal() {
        let mut plot = MemoryPlot::new();
        let first = leave(&mut plot, 9);
        // It dies after a request, and the next one is there before another job comes.
        let g = die_after_one_request(&mut plot, TurnTrigger::Job(first.clone()));
        let _later = leave(&mut plot, 1);

        let refused = plot.open_turn(g, InputPos::ZERO, timer(1));
        let still = PlotError::TurnStillOpen {
            turn: TurnId::FIRST,
        };
        assert_eq!(refused, Err(still), "a timer waits for the job");
        let job = TurnTrigger::Job(first.clone());
        let unasked = plot.open_turn(g, InputPos::ZERO, job.clone());
        let gone = PlotError::JobGone { id: first.clone() };
        assert_eq!(unasked, Err(gone), "it was offered to the owner before");
        assert_eq!(next(&mut plot, g), Some(first), "the same again");
        let opened = plot.open_turn(g, InputPos::ZERO, job).expect("open");
        assert_eq!(opened.attempts(), 2, "the second try");
        assert_eq!(opened.prior_effects().len(), 1, "knows its request");
    }

    #[test]
    fn a_job_ends_once_with_the_turn_that_did_it() {
        let mut plot = MemoryPlot::new();
        let (first, second) = (leave(&mut plot, 1), leave(&mut plot, 2));
        let g = plot.claim().expect("claim").generation();
        let unoffered = plot.open_turn(g, InputPos::ZERO, TurnTrigger::Job(first.clone()));
        let gone = PlotError::JobGone { id: first.clone() };
        assert_eq!(unoffered, Err(gone), "nobody asked for it");

        assert_eq!(next(&mut plot, g), Some(first.clone()), "the oldest");
        let _opened = plot
            .open_turn(g, InputPos::ZERO, TurnTrigger::Job(first.clone()))
            .expect("open");
        let (draft, end) = (Draft::new(), reply());
        let commit = |id| {
            let origin = TurnOrigin::Job(id, &end);
            TurnCommit::new(g, TurnId::FIRST, advance(0, 1), origin, &draft)
        };
        let not_open = PlotError::TurnNotOpen {
            turn: TurnId::FIRST,
        };
        assert_eq!(plot.commit_turn(&commit(&second)), Err(not_open), "not its");
        plot.commit_turn(&commit(&first)).expect("commit");

        let ended = Ok(Some(JobState::Ended(reply())));
        assert_eq!(plot.job(&first), ended, "whoever left it learns so");
        let again = plot.leave_job(&Job::new(first.clone(), Vec::new()));
        assert_eq!(again, Ok(JobState::Ended(reply())), "it is not done again");
        assert_eq!(next(&mut plot, g), Some(second), "then the other");
        assert_eq!(plot.forget_job(&first), ended, "taken");
        assert_eq!(plot.job(&first), Ok(None), "gone");
    }

    #[test]
    fn the_turn_of_a_withdrawn_job_cannot_end_and_makes_room() {
        let mut plot = MemoryPlot::new();
        let job = leave(&mut plot, 1);
        let g2 = die_after_one_request(&mut plot, TurnTrigger::Job(job.clone()));
        assert!(next(&mut plot, g2).is_some(), "offered again");
        let _opened = plot
            .open_turn(g2, InputPos::ZERO, TurnTrigger::Job(job.clone()))
            .expect("open");
        assert_eq!(
            plot.forget_job(&job),
            Ok(Some(JobState::Waiting)),
            "withdrawn"
        );

        let gone = Err(PlotError::JobGone { id: job.clone() });
        let (draft, end) = (Draft::new(), reply());
        let origin = TurnOrigin::Job(&job, &end);
        let commit = TurnCommit::new(g2, TurnId::FIRST, advance(0, 1), origin, &draft);
        let slot = (sample_key("/send", 7), EffectOccurrence::FIRST);
        let consumed = BTreeSet::from([slot]);
        assert_eq!(
            plot.commit_turn(&commit.with_consumed(&consumed)),
            gone,
            "commit"
        );
        let skip = plot.skip_poison_turn(g2, TurnId::FIRST, advance(0, 1), origin);
        assert_eq!(skip, gone, "skip");
        assert_eq!(plot.committed_pos(), InputPos::ZERO, "nothing changed");
        let still = PlotError::TurnStillOpen {
            turn: TurnId::FIRST,
        };
        assert_eq!(plot.next_job(g2), Err(still), "its program still runs");

        let g3 = plot.claim().expect("claim").generation();
        assert_eq!(next(&mut plot, g3), None, "no other job");
        let opened = plot
            .open_turn(g3, InputPos::ZERO, timer(1))
            .expect("room for a timer");
        assert_eq!((opened.attempts(), opened.prior_effects().len()), (1, 0));
    }
}

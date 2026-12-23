//! Reruns one turn over [`TurnEffects`] while its runner dies at random points.

#![cfg(test)]

use std::collections::{BTreeMap, VecDeque};

use lenticel_core::{
    AmbiguousPolicy, CursorAdvance, Draft, EffectKey, FailureKind, InputPos, MemoryPlot,
    PlotStore as _, RecordedOutcome, RecordedResponse, TurnCommit, TurnOrigin, TurnTrigger,
};
use lenticel_http::{EffectError, RequestId, Step, TurnEffects};
use proptest::prelude::*;

fn key(name: u8) -> EffectKey {
    EffectKey::new("POST", "https://example.com/", [name; 32])
}

/// The world outside: each request it receives gets a new answer.
#[derive(Debug, Default)]
struct World {
    received: Vec<u8>,
}

impl World {
    fn receive(&mut self, name: u8) -> RecordedOutcome {
        self.received.push(name);
        let nth = u16::try_from(self.received.len()).expect("few requests");
        RecordedOutcome::Response(RecordedResponse::new(nth, Vec::new(), vec![name]))
    }

    /// Two units bring back an outcome, one gets the request out, none does nothing.
    fn exchange(&mut self, name: u8, fuel: &mut u32) -> Option<RecordedOutcome> {
        let before = *fuel;
        *fuel = before.saturating_sub(2);
        (before >= 1)
            .then(|| self.receive(name))
            .filter(|_| before >= 2)
    }
}

/// The order in which the requests of a batch reach Lenticel.
#[derive(Debug, Clone, Copy)]
enum Arrival {
    InOrder,
    Reversed,
}

/// How one attempt ended.
#[derive(Debug, PartialEq, Eq)]
enum Attempt {
    /// Answers the container saw, by request name. Repeats of a name are interchangeable.
    Committed(BTreeMap<u8, Vec<RecordedOutcome>>),
    Died,
    Failed(EffectError),
}

/// Runs the turn's `batches` one after another, the requests of a batch in parallel.
///
/// The runner dies when `fuel` runs out; one unit is one recorded or external step.
fn attempt(
    plot: &mut MemoryPlot,
    world: &mut World,
    policy: AmbiguousPolicy,
    batches: &[Vec<u8>],
    mut fuel: u32,
) -> Attempt {
    let generation = plot.claim().expect("claim").generation();
    let trigger = TurnTrigger::Internal(b"timer".to_vec());
    let opened = plot
        .open_turn(generation, InputPos::new(0), trigger)
        .expect("open");
    let mut effects = TurnEffects::new(generation, &opened, policy);
    let mut answers: BTreeMap<u8, Vec<RecordedOutcome>> = BTreeMap::new();
    for batch in batches {
        let mut names: BTreeMap<RequestId, u8> = BTreeMap::new();
        let mut todo = VecDeque::new();
        for name in batch {
            let (request, steps) = match effects.ask(plot, key(*name)) {
                Ok(asked) => asked,
                Err(error) => return Attempt::Failed(error),
            };
            let _absent = names.insert(request, *name);
            todo.extend(steps);
        }
        while let Some(step) = todo.pop_front() {
            let carried = match step.clone() {
                Step::Answer(request, outcome) => Some((request, outcome)),
                Step::Send(request) => world
                    .exchange(names[&request], &mut fuel)
                    .map(|outcome| (request, outcome)),
                other => panic!("unknown step {other:?}"),
            };
            let Some((request, outcome)) = carried else {
                return Attempt::Died;
            };
            if step == Step::Send(request) {
                let recorded = effects.finished(plot, request, outcome.clone());
                recorded.expect("record");
            }
            let name = names.remove(&request).expect("answered once");
            answers.entry(name).or_default().push(outcome);
        }
        assert!(names.is_empty(), "a request waits forever: {names:?}");
    }
    if fuel == 0 {
        return Attempt::Died;
    }
    let consumed = match effects.close() {
        Ok(consumed) => consumed,
        Err(error) => return Attempt::Failed(error),
    };
    let (from, draft) = (InputPos::new(0), Draft::new());
    let step = CursorAdvance::try_new(from, InputPos::new(1)).expect("forward");
    let commit = TurnCommit::new(
        generation,
        opened.turn(),
        step,
        TurnOrigin::Internal,
        &draft,
    );
    plot.commit_turn(&commit.with_consumed(&consumed))
        .expect("commit");
    for outcomes in answers.values_mut() {
        outcomes.sort_by_key(|outcome| format!("{outcome:?}"));
    }
    Attempt::Committed(answers)
}

/// Batches of requests, and for each attempt the point where the runner dies.
fn turns() -> impl Strategy<Value = (Vec<Vec<u8>>, Vec<(u32, Arrival)>)> {
    (
        prop::collection::vec(prop::collection::vec(0_u8..4, 0..5), 0..4),
        prop::collection::vec(
            (
                0_u32..24,
                prop_oneof![Just(Arrival::InOrder), Just(Arrival::Reversed)],
            ),
            0..5,
        ),
    )
}

/// The same turn with the requests of each batch arriving as `arrival` says.
fn arriving(batches: &[Vec<u8>], arrival: Arrival) -> Vec<Vec<u8>> {
    match arrival {
        Arrival::InOrder => batches.to_vec(),
        Arrival::Reversed => batches
            .iter()
            .map(|batch| batch.iter().rev().copied().collect())
            .collect(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    /// Retrying, each death repeats at most the one request that had no outcome yet.
    #[test]
    fn a_death_repeats_only_the_request_in_flight((batches, deaths) in turns()) {
        let (mut plot, mut world) = (MemoryPlot::new(), World::default());
        let policy = AmbiguousPolicy::RetrySend;
        let mut died = 0_usize;
        for (fuel, arrival) in deaths {
            let batches = arriving(&batches, arrival);
            match attempt(&mut plot, &mut world, policy, &batches, fuel) {
                Attempt::Died => died = died.checked_add(1).expect("few"),
                Attempt::Committed(_) => return Ok(()),
                Attempt::Failed(error) => prop_assert!(false, "{error}"),
            }
        }
        let end = attempt(&mut plot, &mut world, policy, &batches, u32::MAX);
        prop_assert!(matches!(end, Attempt::Committed(_)), "{end:?}");
        let wanted: usize = batches.iter().map(Vec::len).sum();
        prop_assert!(world.received.len() >= wanted, "something was not sent");
        prop_assert!(world.received.len().saturating_sub(wanted) <= died, "{:?}", world.received);
    }

    /// Halting, nothing is ever sent twice.
    #[test]
    fn nothing_is_repeated_when_ambiguity_halts((batches, deaths) in turns()) {
        let (mut plot, mut world) = (MemoryPlot::new(), World::default());
        for (fuel, arrival) in deaths {
            let batches = arriving(&batches, arrival);
            match attempt(&mut plot, &mut world, AmbiguousPolicy::Halt, &batches, fuel) {
                Attempt::Died | Attempt::Failed(EffectError::Ambiguous(_)) => {}
                Attempt::Committed(_) => break,
                Attempt::Failed(error) => prop_assert!(false, "{error}"),
            }
        }
        let mut wanted: Vec<u8> = batches.concat();
        for name in &world.received {
            let at = wanted.iter().position(|other| other == name);
            prop_assert!(at.is_some(), "{name} was sent too often: {:?}", world.received);
            let _sent = wanted.swap_remove(at.expect("checked"));
        }
    }
}

#[test]
fn a_rerun_sees_the_answers_of_the_first_attempt() {
    let (mut plot, mut world) = (MemoryPlot::new(), World::default());
    let batches = [vec![1, 2], vec![1]];
    let policy = AmbiguousPolicy::Halt;
    // Two sends take two units each; the third has none left.
    let died = attempt(&mut plot, &mut world, policy, &batches, 4);
    assert_eq!(died, Attempt::Died, "after the first batch");
    // The last intent is on record without an outcome, so only its outcome is missing.
    let halted = attempt(&mut plot, &mut world, policy, &batches, u32::MAX);
    assert!(
        matches!(halted, Attempt::Failed(EffectError::Ambiguous(_))),
        "{halted:?}"
    );
    let retry = AmbiguousPolicy::RetrySend;
    let done = attempt(&mut plot, &mut world, retry, &batches, u32::MAX);
    let Attempt::Committed(answers) = done else {
        panic!("{done:?}");
    };
    assert_eq!(world.received, [1, 2, 1], "each sent once");
    assert_eq!(answers[&2].len(), 1, "from the journal");
}

#[test]
fn a_rerun_that_takes_another_path_cannot_commit() {
    let (mut plot, mut world) = (MemoryPlot::new(), World::default());
    let policy = AmbiguousPolicy::RetrySend;
    let died = attempt(&mut plot, &mut world, policy, &[vec![1], vec![2]], 2);
    assert_eq!(died, Attempt::Died, "after the first request");
    let other = attempt(&mut plot, &mut world, policy, &[], u32::MAX);
    assert!(
        matches!(other, Attempt::Failed(EffectError::Diverged(_))),
        "{other:?}"
    );
    assert_eq!(world.received, [1], "nothing new went out");
}

#[test]
fn a_new_request_waits_for_the_journaled_ones() {
    let mut plot = MemoryPlot::new();
    let trigger = TurnTrigger::Internal(b"timer".to_vec());
    let failure = RecordedOutcome::TransportFailure {
        kind: FailureKind::TimedOut,
        detail: "slow".to_owned(),
    };
    let first = plot.claim().expect("claim").generation();
    let opened = plot.open_turn(first, InputPos::new(0), trigger.clone());
    let mut effects = TurnEffects::new(first, &opened.expect("open"), AmbiguousPolicy::Halt);
    let (old, _send) = effects.ask(&mut plot, key(1)).expect("ask");
    let recorded = effects.finished(&mut plot, old, failure.clone());
    recorded.expect("record");
    assert_eq!(
        effects.finished(&mut plot, old, failure.clone()),
        Err(EffectError::UnknownRequest(old)),
        "only once"
    );

    let second = plot.claim().expect("claim").generation();
    let reopened = plot.open_turn(second, InputPos::new(0), trigger);
    let mut rerun = TurnEffects::new(second, &reopened.expect("open"), AmbiguousPolicy::Halt);
    let (new, steps) = rerun.ask(&mut plot, key(2)).expect("ask");
    assert_eq!(steps, [], "held");
    let (old_again, released) = rerun.ask(&mut plot, key(1)).expect("ask");
    let wanted = [Step::Answer(old_again, failure), Step::Send(new)];
    assert_eq!(released, wanted, "the journal is complete");
    assert!(
        matches!(rerun.close(), Err(EffectError::StillSending(_))),
        "an answer is still missing"
    );
}

//! Random store calls, and the check that a store answers them as a [`MemoryPlot`] does.
//!
//! Every [`PlotStore`], in this repository or in that of a database, tests itself with these:
//!
//! ```
//! use lenticel_conformance::{answers_like_memory, calls};
//! use lenticel_core::MemoryPlot;
//! use proptest::prelude::*;
//!
//! proptest!(|(calls in prop::collection::vec(calls(), 1..60))| {
//!     answers_like_memory(&mut MemoryPlot::new(), &calls);
//! });
//! ```
//!
//! A [`Lease`](lenticel_core::Lease) has [`keeps_a_lease`], and a [`Board`](lenticel_core::Board)
//! has [`passes_on_offers`]. A store that also takes [`Jobs`](lenticel_core::Jobs) has
//! [`does_jobs_like_memory`].

#![expect(clippy::expect_used, reason = "a failure here is a failed test")]

use std::collections::BTreeSet;
use std::fmt::Debug;

use lenticel_core::{
    Arrival, CursorAdvance, Draft, EffectKey, EffectOccurrence, EffectSlot, FailureKind,
    FencedCommand, Generation, Identity, InputPos, JobEnd, KeyExpiry, MemoryPlot, PlotStore,
    ReceivedEvent, RecordedOutcome, RecordedResponse, SessionBootstrap, TurnCommit, TurnId,
    TurnOrigin, TurnTrigger, UpstreamCursor, WriteOp,
};
use proptest::prelude::*;

mod board;
mod jobs;
mod lease;

pub use board::{claim_and_keep, passes_on_offers};
pub use jobs::{JobCall, does_jobs_like_memory, job_calls};
pub use lease::keeps_a_lease;

/// A store call in small numbers, so that random sequences often agree with the Plot's state.
///
/// An event is an epoch and a cursor in it, a request is the number in its path.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum Call {
    /// [`PlotStore::claim`].
    Claim,
    /// [`PlotStore::verify_generation`].
    Verify,
    /// [`PlotStore::next_job`].
    NextJob,
    /// [`PlotStore::open_turn`] for an event, or for a timer.
    Open(Option<(u8, u8)>),
    /// [`PlotStore::open_turn`] for a job, whether or not one was left.
    OpenJob(u8),
    /// [`PlotStore::save_session_bootstrap`] of an epoch and its first cursor.
    Session(u8, u8),
    /// [`PlotStore::receive`] of an event with a payload, or of one passed over.
    Receive(u8, u8, Option<u8>),
    /// [`PlotStore::receive`] of an event with a name, which arrived at this time.
    Named(u8, u8, u8, u8),
    /// [`PlotStore::advance_level0_cursor`] to an event.
    Level0(u8, u8),
    /// [`PlotStore::read`] of a key.
    Read(u8),
    /// [`PlotStore::record_intent`] of a request.
    Intent(u8),
    /// [`PlotStore::prepare_ambiguous_retry`] of a request.
    Retry(u8),
    /// [`PlotStore::record_outcome`] of a request, with a status.
    Outcome(u8, u16),
    /// [`PlotStore::commit_turn`] with the consumed requests, and with keys to write or delete.
    Commit(BTreeSet<u8>, Vec<(u8, Option<i8>)>),
    /// [`PlotStore::skip_poison_turn`].
    Skip,
    /// [`FencedCommand::AddI64`] to a key.
    Add(u8, i64),
    /// [`FencedCommand::Write`] of a key and a value, which lives until millisecond 5 of 1970.
    Put(u8, u8),
    /// [`FencedCommand::Native`] in a protocol that no store speaks yet.
    Native,
}

/// Calls that a [`Vec`] strategy can put in any order.
pub fn calls() -> impl Strategy<Value = Call> {
    let small = 0..3_u8;
    let origin = prop::option::of((prop_oneof![4 => Just(1_u8), 1 => Just(2)], 0..3_u8));
    let consumed = prop_oneof![
        Just(BTreeSet::from([0, 1, 2])),
        prop::collection::btree_set(small.clone(), 0..3),
    ];
    let draft = prop::collection::vec((small.clone(), prop::option::of(any::<i8>())), 0..4);
    prop_oneof![
        1 => Just(Call::Claim),
        1 => Just(Call::Verify),
        1 => Just(Call::NextJob),
        5 => origin.prop_map(Call::Open),
        1 => small.clone().prop_map(Call::OpenJob),
        2 => (1..3_u8, Just(0_u8)).prop_map(|(e, c)| Call::Session(e, c)),
        4 => (1..3_u8, small.clone(), prop::option::weighted(0.8, any::<u8>()))
            .prop_map(|(e, c, p)| Call::Receive(e, c, p)),
        3 => (1..3_u8, small.clone(), small.clone(), 0..8_u8)
            .prop_map(|(e, c, name, time)| Call::Named(e, c, name, time)),
        1 => (1..3_u8, small.clone()).prop_map(|(e, c)| Call::Level0(e, c)),
        1 => small.clone().prop_map(Call::Read),
        4 => small.clone().prop_map(Call::Intent),
        1 => small.clone().prop_map(Call::Retry),
        3 => (small.clone(), any::<u16>()).prop_map(|(k, s)| Call::Outcome(k, s)),
        5 => (consumed, draft).prop_map(|(c, d)| Call::Commit(c, d)),
        1 => Just(Call::Skip),
        1 => (small.clone(), any::<i64>()).prop_map(|(k, by)| Call::Add(k, by)),
        1 => (small, any::<u8>()).prop_map(|(k, v)| Call::Put(k, v)),
        1 => Just(Call::Native),
    ]
}

fn cursor((epoch, at): (u8, u8)) -> UpstreamCursor {
    UpstreamCursor::new(epoch.into(), vec![at])
}

fn effect(tag: u8) -> (EffectKey, EffectOccurrence) {
    let key = EffectKey::new("POST", format!("/{tag}"), [tag; 32]);
    (key, EffectOccurrence::new(tag.into()))
}

/// The event of a turn.
#[derive(Debug, Clone, Copy)]
enum Opened {
    Timer,
    Upstream((u8, u8)),
    Job(u8),
}

impl Opened {
    fn trigger(self) -> TurnTrigger {
        match self {
            Self::Timer => TurnTrigger::Internal(b"timer".to_vec()),
            Self::Upstream(at) => TurnTrigger::Upstream(cursor(at)),
            Self::Job(job) => TurnTrigger::Job(jobs::id(job)),
        }
    }

    /// Calls `end` with the origin of a turn for this, which ends as `how` if it is a job.
    fn ends<T>(self, how: &JobEnd, end: impl FnOnce(TurnOrigin<'_>) -> T) -> T {
        match self {
            Self::Timer => end(TurnOrigin::Internal),
            Self::Upstream(at) => end(TurnOrigin::Upstream(&cursor(at))),
            Self::Job(job) => end(TurnOrigin::Job(&jobs::id(job), how)),
        }
    }
}

impl From<Option<(u8, u8)>> for Opened {
    fn from(event: Option<(u8, u8)>) -> Self {
        event.map_or(Self::Timer, Self::Upstream)
    }
}

/// Caller's view of the Plot, advanced by a [`MemoryPlot`]'s own answers.
#[derive(Debug, Clone, Copy)]
struct Caller {
    generation: Generation,
    pos: InputPos,
    /// Event of the last turn, so that commits often match it.
    opened: Opened,
}

impl Caller {
    fn step(self) -> CursorAdvance {
        CursorAdvance::try_new(self.pos, InputPos::new(self.turn().get())).expect("forward")
    }

    fn slot(self, tag: u8) -> EffectSlot {
        let (key, occurrence) = effect(tag);
        EffectSlot::new(self.turn(), key, occurrence)
    }

    fn turn(self) -> TurnId {
        TurnId::after(self.pos).expect("small position")
    }

    /// Makes `call` on `plot` and shows everything it answered.
    fn make(self, plot: &mut impl PlotStore, call: &Call) -> String {
        let g = self.generation;
        match call {
            Call::Claim => format!("{:?}", plot.claim()),
            Call::Verify => format!("{:?}", plot.verify_generation(g)),
            Call::NextJob => format!("{:?}", plot.next_job(g)),
            Call::Open(event) => {
                let trigger = Opened::from(*event).trigger();
                format!("{:?}", plot.open_turn(g, self.pos, trigger))
            }
            Call::OpenJob(job) => {
                let trigger = Opened::Job(*job).trigger();
                format!("{:?}", plot.open_turn(g, self.pos, trigger))
            }
            Call::Session(epoch, at) => {
                let session =
                    SessionBootstrap::new((*epoch).into(), vec![1], vec![*at], vec![2; 300]);
                format!("{:?}", plot.save_session_bootstrap(g, &session))
            }
            Call::Receive(epoch, at, payload) => {
                let at = cursor((*epoch, *at));
                let arrival = match payload {
                    Some(byte) => Arrival::Event(ReceivedEvent::new(at, vec![*byte])),
                    None => Arrival::Passed(at),
                };
                format!("{:?}", plot.receive(g, &arrival))
            }
            Call::Named(epoch, at, name, time) => {
                let event = ReceivedEvent::new(cursor((*epoch, *at)), vec![*name]);
                let time = u64::from(*time);
                let identity = Identity::new([*name; 32], time, time.saturating_add(3));
                format!("{:?}", plot.receive(g, &Arrival::Named(event, identity)))
            }
            Call::Level0(epoch, at) => {
                let to = cursor((*epoch, *at));
                format!("{:?}", plot.advance_level0_cursor(g, self.step(), &to))
            }
            Call::Read(key) => format!("{:?}", plot.read(&[*key])),
            Call::Intent(tag) => format!("{:?}", plot.record_intent(g, self.slot(*tag))),
            Call::Retry(tag) => {
                format!("{:?}", plot.prepare_ambiguous_retry(g, &self.slot(*tag)))
            }
            Call::Outcome(tag, status) => {
                let outcome = if *status < 100 {
                    RecordedOutcome::TransportFailure {
                        kind: FailureKind::TimedOut,
                        detail: "slow".to_owned(),
                    }
                } else {
                    let headers = vec![("a".to_owned(), vec![*tag])];
                    RecordedOutcome::Response(RecordedResponse::new(*status, headers, vec![0; 9]))
                };
                format!("{:?}", plot.record_outcome(g, &self.slot(*tag), outcome))
            }
            Call::Commit(consumed, writes) => {
                let mut draft = Draft::new();
                for (key, value) in writes {
                    match value {
                        None => draft.delete(vec![*key]),
                        Some(value) => draft.put_with_expiry(
                            vec![*key],
                            value.to_string().into_bytes(),
                            KeyExpiry::PreserveExisting,
                        ),
                    }
                }
                let consumed = consumed.iter().copied().map(effect).collect();
                let reply = JobEnd::Reply(self.pos.get().to_be_bytes().to_vec());
                self.opened.ends(&reply, |origin| {
                    let commit = TurnCommit::new(g, self.turn(), self.step(), origin, &draft)
                        .with_consumed(&consumed);
                    format!("{:?}", plot.commit_turn(&commit))
                })
            }
            Call::Skip => self.opened.ends(&JobEnd::GivenUp, |origin| {
                let skipped = plot.skip_poison_turn(g, self.turn(), self.step(), origin);
                format!("{skipped:?}")
            }),
            Call::Add(key, delta) => {
                let key = vec![*key];
                let add = FencedCommand::AddI64 { key, delta: *delta };
                format!("{:?}", plot.execute_fenced(g, &add))
            }
            Call::Put(key, value) => {
                let expiry = KeyExpiry::AtUnixMs(5);
                let put = WriteOp::put_with_expiry(vec![*key], vec![*value], expiry);
                format!("{:?}", plot.execute_fenced(g, &FencedCommand::Write(put)))
            }
            Call::Native => {
                let native = FencedCommand::Native {
                    protocol: "resp".to_owned(),
                    args: vec![vec![1]],
                };
                format!("{:?}", plot.execute_fenced(g, &native))
            }
        }
    }
}

/// A store and a [`MemoryPlot`], which have to answer alike.
#[derive(Debug)]
struct Sides<'a, S> {
    store: &'a mut S,
    local: MemoryPlot,
    caller: Caller,
}

impl<'a, S: PlotStore> Sides<'a, S> {
    fn claim(store: &'a mut S) -> Self {
        let mut local = MemoryPlot::new();
        let first = local.claim();
        assert_eq!(&store.claim(), &first, "same answer");
        let caller = Caller {
            generation: first.expect("claim").generation(),
            pos: InputPos::ZERO,
            opened: Opened::Timer,
        };
        Self {
            store,
            local,
            caller,
        }
    }

    fn make(&mut self, call: &Call) {
        assert_eq!(
            self.caller.make(self.store, call),
            self.caller.make(&mut self.local, call),
            "same answer"
        );
        self.caller = Caller {
            generation: self.local.current_generation().expect("claimed"),
            pos: self.local.committed_pos(),
            opened: if let Call::Open(event) = call {
                (*event).into()
            } else if let Call::OpenJob(job) = call {
                Opened::Job(*job)
            } else {
                self.caller.opened
            },
        };
    }

    fn ask<T: PartialEq + Debug>(
        &mut self,
        store: impl FnOnce(&mut S) -> T,
        local: impl FnOnce(&mut MemoryPlot) -> T,
    ) {
        assert_eq!(store(self.store), local(&mut self.local), "same answer");
    }

    fn end(&mut self) {
        assert_eq!(self.store.claim(), self.local.claim(), "same answer");
    }
}

/// Makes `calls` on `store`, which nobody has claimed yet, and on a [`MemoryPlot`].
///
/// # Panics
///
/// Panics if the answers differ.
pub fn answers_like_memory(store: &mut impl PlotStore, calls: &[Call]) {
    let mut sides = Sides::claim(store);
    for call in calls {
        sides.make(call);
    }
    sides.end();
}

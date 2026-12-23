//! Runs against the server that `LENTICEL_TEST_POSTGRES` names, in its schema `lenticel`.

#![cfg(test)]

#[path = "../../harness/tests/same_as_memory/calls.rs"]
mod calls;

use std::collections::BTreeSet;
use std::env;
use std::process;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread;

use calls::Call;
use lenticel_core::{
    CursorAdvance, Draft, EffectKey, EffectOccurrence, EffectRecord, EffectSlot, Generation,
    InputPos, PlotError, PlotStore as _, TurnCommit, TurnId, TurnOrigin, TurnTrigger,
    UpstreamCursor,
};
use lenticel_postgres::PostgresPlot;
use postgres::{Client, Config, NoTls};
use proptest::prelude::*;

/// A Plot of this test alone; its rows are deleted at the end.
struct Scratch {
    config: Config,
    name: String,
}

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let url = env::var("LENTICEL_TEST_POSTGRES")
            .expect("LENTICEL_TEST_POSTGRES names a PostgreSQL server for tests");
        let number = NEXT.fetch_add(1, Ordering::Relaxed);
        Self {
            config: url.parse().expect("connection string"),
            name: format!("test-{}-{number}", process::id()),
        }
    }

    fn plot(&self) -> PostgresPlot {
        PostgresPlot::new(self.config.clone(), self.name.as_str()).expect("plot")
    }

    fn client(&self) -> Client {
        self.config.connect(NoTls).expect("connect")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let delete = "DELETE FROM lenticel.plots WHERE name = $1";
        let _rows = self
            .client()
            .execute(delete, &[&self.name])
            .expect("delete");
    }
}

/// The program's data are tables of its own, so the Plot refuses key-value data.
fn without_key_values(call: Call) -> Call {
    if let Call::Commit(consumed, _) = call {
        Call::Commit(consumed, Vec::new())
    } else if matches!(call, Call::Read(_) | Call::Add(..) | Call::Put(..)) {
        Call::Verify
    } else {
        call
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn answers_like_a_memory_plot(
        calls in prop::collection::vec(calls::calls().prop_map(without_key_values), 1..60)
    ) {
        let scratch = Scratch::new();
        calls::answers_like_memory(&mut scratch.plot(), &calls);
    }
}

fn event(at: u8) -> UpstreamCursor {
    UpstreamCursor::new(1, vec![at])
}

fn long_request() -> EffectSlot {
    let key = EffectKey::new("GET", format!("/{}", "long".repeat(5_000)), [0; 32]);
    EffectSlot::new(TurnId::FIRST, key, EffectOccurrence::FIRST)
}

#[test]
fn an_older_owner_can_write_nothing() {
    let scratch = Scratch::new();
    let (mut old, mut new) = (scratch.plot(), scratch.plot());
    let g1 = old.claim().expect("first claim").generation();
    let _opened = old
        .open_turn(g1, InputPos::ZERO, TurnTrigger::Upstream(event(1)))
        .expect("open");
    let _new = old.record_intent(g1, long_request()).expect("intent");

    let taken = new.claim().expect("second claim");
    let stale = PlotError::StaleGeneration {
        attempted: g1,
        current: Some(taken.generation()),
    };
    assert_eq!(old.verify_generation(g1), Err(stale.clone()), "check");
    assert_eq!(
        old.record_intent(g1, long_request()),
        Err(stale.clone()),
        "an answer from memory needs the fence too"
    );
    let advance = CursorAdvance::try_new(InputPos::ZERO, InputPos::new(1)).expect("forward");
    let (draft, cursor) = (Draft::new(), event(1));
    let consumed = BTreeSet::from([(long_request().key().clone(), EffectOccurrence::FIRST)]);
    let origin = TurnOrigin::Upstream(&cursor);
    let commit =
        TurnCommit::new(g1, TurnId::FIRST, advance, origin, &draft).with_consumed(&consumed);
    assert_eq!(old.commit_turn(&commit), Err(stale), "commit");

    let opened = new
        .open_turn(
            taken.generation(),
            InputPos::ZERO,
            TurnTrigger::Upstream(event(1)),
        )
        .expect("the turn is still there");
    assert_eq!(opened.attempts(), 2, "second attempt");
    let records: Vec<_> = opened.prior_effects().values().collect();
    assert_eq!(records, [&EffectRecord::InFlight], "journal handed over");
}

#[test]
fn a_lost_connection_ends_the_ownership() {
    let scratch = Scratch::new();
    let mut plot = scratch.plot();
    let g1 = plot.claim().expect("claim").generation();
    let killed = scratch
        .client()
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE pid <> pg_backend_pid() AND application_name = $1",
            &[&scratch.name],
        )
        .expect("terminate");
    assert_eq!(killed, 1, "the session carries the Plot's name");
    let lost = plot.save_session_bootstrap(
        g1,
        &lenticel_core::SessionBootstrap::new(1, vec![1], vec![1], vec![1]),
    );
    assert!(matches!(lost, Err(PlotError::Backend(_))), "{lost:?}");
    assert!(
        matches!(plot.verify_generation(g1), Err(PlotError::Backend(_))),
        "no reconnection behind the runner's back"
    );
    let again = plot.claim().expect("claim again");
    assert_eq!(Some(again.generation()), Generation::from_raw(2), "fenced");
    assert_eq!(again.session_bootstrap(), None, "the lost write is absent");
}

#[test]
fn runners_that_start_together_get_different_generations() {
    let scratch = Scratch::new();
    let mut plots: Vec<_> = (0..8).map(|_| scratch.plot()).collect();
    let owners: BTreeSet<_> = thread::scope(|scope| {
        let mut claims = Vec::new();
        for plot in &mut plots {
            claims.push(scope.spawn(|| plot.claim().expect("claim").generation().get()));
        }
        claims
            .into_iter()
            .map(|claim| claim.join().expect("no panic"))
            .collect()
    });
    assert_eq!(owners, (1..=8).collect(), "each owner once");
}

//! What a program sees through the Data port, and what stays of it.
//!
//! Runs against the server that `LENTICEL_TEST_POSTGRES` names.

#![cfg(test)]

#[path = "shared/scratch.rs"]
mod scratch;

use std::collections::BTreeSet;
use std::io::{BufRead as _, Read as _, Write as _};
use std::net::TcpListener;
use std::thread;
use std::time::Duration;

use lenticel_core::{
    Arrival, CursorAdvance, Draft, EffectKey, EffectOccurrence, EffectSlot, Generation, InputPos,
    PlotError, PlotStore as _, ReceivedEvent, TurnCommit, TurnId, TurnOrigin, TurnTrigger,
    UpstreamCursor,
};
use lenticel_postgres::PostgresPlot;
use postgres::{Client, Config, NoTls, SimpleQueryMessage};
use proptest::prelude::*;
use scratch::Scratch;

/// A Plot with its Data port, and a table `notes` in a schema of its own.
struct Bench {
    plot: PostgresPlot,
    /// Dropped after the Plot, whose locks would hold up the clean-up.
    scratch: Scratch,
    /// How the program connects.
    program: Config,
    generation: Generation,
    pos: InputPos,
}

impl Bench {
    fn new() -> Self {
        let scratch = Scratch::new();
        scratch
            .client()
            .batch_execute(&format!(
                "CREATE SCHEMA \"{0}\"; CREATE TABLE \"{0}\".notes (id int PRIMARY KEY, body text)",
                scratch.name()
            ))
            .expect("table");
        let (plot, program) = Self::plot(&scratch);
        let mut bench = Self {
            scratch,
            plot,
            program,
            generation: Generation::INITIAL,
            pos: InputPos::ZERO,
        };
        bench.claim();
        bench
    }

    fn plot(scratch: &Scratch) -> (PostgresPlot, Config) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("listen");
        let mut program = Config::new();
        let _config = program
            .host("127.0.0.1")
            .port(listener.local_addr().expect("address").port())
            .user("anyone")
            .options(&format!("-c search_path={}", scratch.name()))
            .connect_timeout(Duration::from_secs(5));
        let plot = scratch.plot().with_data_port(listener).expect("port");
        (plot, program)
    }

    /// Starts over, as after a crash of the program.
    fn claim(&mut self) {
        let snapshot = self.plot.claim().expect("claim");
        self.generation = snapshot.generation();
        self.pos = snapshot.input_pos();
    }

    /// A connection of the program.
    fn connect(&self) -> Client {
        self.program.connect(NoTls).expect("connect to the port")
    }

    fn open(&mut self) {
        let trigger = TurnTrigger::Internal(b"event".to_vec());
        let _opened = self
            .plot
            .open_turn(self.generation, self.pos, trigger)
            .expect("open");
    }

    fn commit(&mut self) {
        self.try_commit().expect("commit");
    }

    fn try_commit(&mut self) -> Result<(), PlotError> {
        self.commit_with(&BTreeSet::new())
    }

    fn commit_with(
        &mut self,
        consumed: &BTreeSet<(EffectKey, EffectOccurrence)>,
    ) -> Result<(), PlotError> {
        let turn = TurnId::after(self.pos).map_err(|_| PlotError::GenerationOverflow)?;
        let next = InputPos::new(turn.get());
        let advance = CursorAdvance::try_new(self.pos, next)?;
        let draft = Draft::new();
        let origin = TurnOrigin::Internal;
        let commit =
            TurnCommit::new(self.generation, turn, advance, origin, &draft).with_consumed(consumed);
        self.plot.commit_turn(&commit)?;
        self.pos = next;
        Ok(())
    }

    /// Notes and position that everyone else sees.
    fn outside(&self) -> (Vec<String>, i64) {
        let mut client = self.scratch.client();
        let notes = format!(
            "SELECT id || '=' || body FROM \"{}\".notes ORDER BY id",
            self.scratch.name()
        );
        let rows = client.query(&notes, &[]).expect("notes");
        let pos = client
            .query_one(
                "SELECT input_pos FROM lenticel.plots WHERE name = $1",
                &[&self.scratch.name()],
            )
            .expect("plot");
        (rows.iter().map(|row| row.get(0)).collect(), pos.get(0))
    }
}

fn seen(notes: &[&str], pos: i64) -> (Vec<String>, i64) {
    (notes.iter().map(|note| (*note).to_owned()).collect(), pos)
}

#[test]
fn a_turn_becomes_visible_with_its_position() {
    let mut bench = Bench::new();
    let mut program = bench.connect();
    bench.open();
    let _rows = program
        .execute("INSERT INTO notes VALUES (1, $1)", &[&"a"])
        .expect("insert");
    let own: i64 = program
        .query_one("SELECT count(*) FROM notes", &[])
        .expect("count")
        .get(0);
    assert_eq!(own, 1, "the program sees its own write");
    assert_eq!(bench.outside(), seen(&[], 0), "nobody else does");
    bench.commit();
    assert_eq!(bench.outside(), seen(&["1=a"], 1), "both at once");

    program
        .batch_execute("INSERT INTO notes VALUES (2, 'between turns')")
        .expect("insert");
    assert_eq!(
        bench.outside(),
        seen(&["1=a", "2=between turns"], 1),
        "outside a turn a write is final at once"
    );
}

#[test]
fn events_that_arrive_do_not_disturb_the_transaction_of_a_turn() {
    let mut bench = Bench::new();
    let event = |at: u8| {
        let cursor = UpstreamCursor::new(1, vec![at]);
        Arrival::Event(ReceivedEvent::new(cursor, vec![at]))
    };
    let mut program = bench.connect();
    let _new = bench
        .plot
        .receive(bench.generation, &event(1))
        .expect("receive");
    bench.open();
    program
        .batch_execute(
            "SET default_transaction_isolation = 'repeatable read';
            BEGIN ISOLATION LEVEL REPEATABLE READ;
            INSERT INTO notes VALUES (1, 'a')",
        )
        .expect("a snapshot from before the next event");
    let _also_new = bench
        .plot
        .receive(bench.generation, &event(2))
        .expect("receive during the turn");
    program.batch_execute("COMMIT").expect("commit");
    bench.commit();
    assert_eq!(bench.outside(), seen(&["1=a"], 1), "the turn counts");
    let inbox = bench.plot.claim().expect("claim").inbox().len();
    assert_eq!(inbox, 2, "a turn of a timer leaves the events");
}

#[test]
fn an_unfinished_turn_leaves_nothing() {
    let mut bench = Bench::new();
    for attempt in 1..=3 {
        let mut program = bench.connect();
        bench.open();
        let mut work = program.transaction().expect("begin");
        let _rows = work
            .execute("INSERT INTO notes VALUES (1, 'once')", &[])
            .expect("the last attempt left no such row");
        work.commit().expect("commit of the program");
        if attempt == 3 {
            bench.commit();
        } else {
            bench.claim();
            assert_eq!(bench.outside(), seen(&[], 0), "attempt {attempt}");
        }
    }
    assert_eq!(bench.outside(), seen(&["1=once"], 1), "one attempt counts");
}

#[test]
fn a_replaced_owner_commits_nothing_and_holds_no_lock() {
    let mut bench = Bench::new();
    let mut program = bench.connect();
    bench.open();
    program
        .batch_execute("INSERT INTO notes VALUES (1, 'old')")
        .expect("insert");

    let (mut successor, config) = Bench::plot(&bench.scratch);
    let taken = successor.claim().expect("claim");
    let mut new_program = config.connect(NoTls).expect("connect");
    new_program
        .batch_execute("INSERT INTO notes VALUES (1, 'new')")
        .expect("the old row is gone, and so is its lock");

    let lost = bench.try_commit();
    assert!(lost.is_err(), "{lost:?}");
    assert_eq!(
        bench.outside(),
        seen(&["1=new"], 0),
        "position and rows are the successor's"
    );
    assert_eq!(taken.generation().get(), 2, "second owner");
}

#[test]
fn a_transaction_on_one_connection_holds_the_others_back() {
    let mut bench = Bench::new();
    let (mut one, mut two) = (bench.connect(), bench.connect());
    bench.open();
    let mut work = one.transaction().expect("begin");
    let _rows = work
        .execute("INSERT INTO notes VALUES (1, 'undone')", &[])
        .expect("insert");
    let other = thread::spawn(move || {
        two.execute("INSERT INTO notes VALUES (2, 'kept')", &[])
            .expect("insert")
    });
    thread::sleep(Duration::from_millis(100));
    assert!(!other.is_finished(), "it waits");
    work.rollback().expect("rollback");
    assert_eq!(other.join().expect("no panic"), 1, "one row");
    drop(one);
    bench.commit();
    assert_eq!(bench.outside(), seen(&["2=kept"], 1), "only the rollback");
}

#[test]
fn a_connection_closed_in_a_transaction_undoes_it() {
    let mut bench = Bench::new();
    bench.open();
    for (id, end) in [(1, "COMMIT"), (2, "SELECT 1")] {
        let mut program = bench.connect();
        let _statement = program.prepare("SELECT $1::int").expect("prepare");
        program
            .batch_execute(&format!(
                "BEGIN; INSERT INTO notes VALUES ({id}, 'x'); {end}"
            ))
            .expect("insert");
    }
    bench.commit();
    assert_eq!(bench.outside(), seen(&["1=x"], 1), "only the committed one");
    let left: i64 = bench
        .connect()
        .query_one("SELECT count(*) FROM pg_prepared_statements", &[])
        .expect("count")
        .get(0);
    assert_eq!(left, 1, "only the one that counts");
}

#[test]
fn a_long_statement_can_be_cancelled() {
    let mut bench = Bench::new();
    let mut program = bench.connect();
    bench.open();
    let cancel = program.cancel_token();
    let running = thread::spawn(move || {
        let ended = program.batch_execute("SELECT pg_sleep(20)");
        (program, ended)
    });
    thread::sleep(Duration::from_millis(200));
    cancel.cancel_query(NoTls).expect("cancel");
    let (mut same, ended) = running.join().expect("no panic");
    let code = ended.expect_err("cancelled").code().cloned();
    assert_eq!(
        code,
        Some(postgres::error::SqlState::QUERY_CANCELED),
        "code"
    );
    same.batch_execute("INSERT INTO notes VALUES (1, 'after')")
        .expect("the turn goes on");
    bench.commit();
    assert_eq!(bench.outside(), seen(&["1=after"], 1), "committed");
}

#[test]
fn bulk_data_passes_in_both_directions() {
    let mut bench = Bench::new();
    let mut program = bench.connect();
    bench.open();
    let mut copy = program.copy_in("COPY notes FROM STDIN").expect("copy in");
    for id in 0..20_000 {
        writeln!(copy, "{id}\t{}", "x".repeat(200)).expect("row");
    }
    assert_eq!(copy.finish().expect("finish"), 20_000, "rows");
    drop(program.copy_in("COPY notes FROM STDIN").expect("copy in"));
    let mut back = Vec::new();
    let _bytes = program
        .copy_out("COPY notes TO STDOUT")
        .expect("copy out")
        .read_to_end(&mut back)
        .expect("read");
    assert_eq!(back.lines().count(), 20_000, "rows");
    bench.commit();
    assert_eq!(bench.outside().0.len(), 20_000, "rows");
}

#[test]
fn what_cannot_work_is_refused() {
    let mut bench = Bench::new();
    let mut program = bench.connect();
    for sql in ["LISTEN jobs", "COMMIT AND CHAIN", "COMMIT PREPARED 'x'"] {
        let simple = program.batch_execute(sql).expect_err("refused");
        let extended = program.execute(sql, &[]).expect_err("refused");
        for error in [simple, extended] {
            assert!(
                format!("{error:?}").contains("Lenticel"),
                "{sql}: {error:?}"
            );
        }
    }
    bench.open();
    program
        .batch_execute("INSERT INTO notes VALUES (1, 'x'); UNLISTEN *; DISCARD ALL")
        .expect("what a pool runs between uses");
    bench.commit();
    assert_eq!(bench.outside(), seen(&["1=x"], 1), "committed");
}

/// Statements in small numbers, so that they often meet each other's rows and errors.
///
/// The last three only run alone: outside of a transaction the server refuses them, and in a
/// turn they do nothing.
const STATEMENTS: [&str; 16] = [
    "BEGIN",
    "COMMIT",
    "ROLLBACK",
    "INSERT INTO notes VALUES (1, 'a')",
    "INSERT INTO notes VALUES (2, 'b')",
    "DELETE FROM notes WHERE id = 1",
    "UPDATE notes SET body = body || '+'",
    "SELECT * FROM notes ORDER BY id",
    "SELECT 1 / 0",
    "nonsense",
    "",
    "INSERT INTO notes VALUES (3, 'c'), (1, 'd')",
    "SELECT ';COMMIT' -- ;COMMIT",
    "SAVEPOINT s",
    "ROLLBACK TO s",
    "RELEASE s",
];

/// Answer to a savepoint outside of a transaction.
const NO_TRANSACTION: &str = "Some(SqlState(E25P01))";

#[derive(Debug, Clone)]
enum Step {
    /// All in one simple query.
    Simple(Vec<usize>),
    Extended(usize),
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let step = prop_oneof![
        prop::collection::vec(0..13_usize, 1..5).prop_map(Step::Simple),
        (0..STATEMENTS.len()).prop_map(Step::Extended),
    ];
    prop::collection::vec(step, 1..25)
}

/// Runs `step` and shows what the program can tell of it.
fn run(client: &mut Client, step: &Step) -> String {
    let texts = |found: &[usize]| {
        let texts = found.iter().filter_map(|at| STATEMENTS.get(*at));
        texts.copied().collect::<Vec<_>>().join("\n;")
    };
    let answer = match step {
        Step::Simple(found) => client.simple_query(&texts(found)).map(|messages| {
            messages
                .iter()
                .map(|message| match message {
                    SimpleQueryMessage::Row(row) => {
                        format!("{:?} {:?}", row.get(0), row.try_get(1))
                    }
                    SimpleQueryMessage::CommandComplete(rows) => rows.to_string(),
                    SimpleQueryMessage::RowDescription(_) | _ => "columns".to_owned(),
                })
                .collect::<Vec<_>>()
                .join(",")
        }),
        Step::Extended(at) => client
            .execute(texts(&[*at]).as_str(), &[])
            .map(|rows| rows.to_string()),
    };
    match answer {
        Ok(shown) => shown,
        Err(error) => format!("{:?}", error.code()),
    }
}

#[test]
fn a_repeated_turn_gets_the_same_numbers() {
    let mut bench = Bench::new();
    let schema = bench.scratch.name().to_owned();
    let mut other = bench.scratch.client();
    other
        .batch_execute(&format!(
            "CREATE SEQUENCE \"{schema}\".used; CREATE SEQUENCE \"{schema}\".fresh START 10;
             SELECT nextval('\"{schema}\".used')"
        ))
        .expect("sequences");
    let numbers = "SELECT nextval('used'), nextval('fresh'), nextval('used')";
    let mut drawn = Vec::new();
    for attempt in 1..=3 {
        let mut program = bench.connect();
        bench.open();
        let row = program.query_one(numbers, &[]).expect("numbers");
        drawn.push([0, 1, 2].map(|at| row.get::<_, i64>(at)));
        let key = EffectKey::new("POST", "/reply", [0; 32]);
        let slot = EffectSlot::new(TurnId::FIRST, key, EffectOccurrence::FIRST);
        let _known = bench
            .plot
            .record_intent(bench.generation, slot)
            .expect("intent");
        if attempt < 3 {
            bench.claim();
            let elsewhere = format!("SELECT nextval('\"{schema}\".used')");
            let _row = other.query_one(&elsewhere, &[]).expect("someone else");
        }
    }
    assert_eq!(drawn, [[2, 10, 3]; 3], "the same in each attempt");
    let consumed = [(
        EffectKey::new("POST", "/reply", [0; 32]),
        EffectOccurrence::FIRST,
    )];
    bench.commit_with(&consumed.into()).expect("commit");
    let after: i64 = other
        .query_one(&format!("SELECT nextval('\"{schema}\".used')"), &[])
        .expect("number")
        .get(0);
    assert_eq!(after, 6, "after the two that someone else drew");
}

#[test]
fn a_query_can_end_a_failed_transaction_and_go_on() {
    let mut bench = Bench::new();
    let mut program = bench.connect();
    bench.open();
    program.batch_execute("BEGIN").expect("begin");
    let _error = program.batch_execute("SELECT 1 / 0").expect_err("fails");
    program
        .batch_execute("COMMIT; INSERT INTO notes VALUES (1, 'a'); COMMIT")
        .expect("the first COMMIT rolls back, the second does not");
    bench.commit();
    assert_eq!(bench.outside(), seen(&["1=a"], 1), "kept");
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    /// In a turn as between turns, a connection answers as one to the server itself does.
    #[test]
    fn answers_like_the_server(before in steps(), during in steps()) {
        let mut bench = Bench::new();
        let plain = Bench::new();
        let mut direct = plain.scratch.client();
        direct
            .batch_execute(&format!("SET search_path TO \"{}\"", plain.scratch.name()))
            .expect("search path");
        let mut program = bench.connect();
        for step in &before {
            prop_assert_eq!(run(&mut program, step), run(&mut direct, step), "{:?}", step);
        }
        for client in [&mut program, &mut direct] {
            client.batch_execute("ROLLBACK").expect("rollback");
        }
        bench.open();
        for step in &during {
            let (shown, expected) = (run(&mut program, step), run(&mut direct, step));
            if expected != NO_TRANSACTION {
                prop_assert_eq!(shown, expected, "{:?}", step);
            }
        }
        drop((program, direct));
        bench.commit();
        prop_assert_eq!(bench.outside().0, plain.outside().0, "same rows");
    }
}

#[test]
fn a_program_that_never_writes_leaves_the_position_to_the_journal() {
    let mut bench = Bench::new();
    for _ in 0..3 {
        bench.open();
        bench.commit();
    }
    assert_eq!(bench.outside(), seen(&[], 3), "position");
}

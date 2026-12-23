//! Kills real runner processes with `SIGKILL` and checks what their successor finds.
//!
//! A runner here is this test binary run again as `runner_child`: it connects to
//! `lenticel-plotd`, works up to a [`Stage`], reports it and waits to be killed.

#![cfg(test)]

use std::env;
use std::ffi::OsStr;
use std::io::{self, BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use lenticel_core::{
    CursorAdvance, Draft, EffectKey, EffectOccurrence, EffectRecord, EffectSlot, InputPos,
    IntentOutcome, OpenTurn, PlotError, PlotStore as _, RecordedOutcome, RecordedResponse,
    ResumePoint, SessionBootstrap, TurnCommit, TurnId, TurnOrigin, TurnTrigger, UpstreamCursor,
};
use lenticel_harness::RemotePlot;
use tempfile::TempDir;

const SOCKET: &str = "LENTICEL_TEST_SOCKET";
const STAGE: &str = "LENTICEL_TEST_STAGE";
const REACHED: &str = "stage reached";

/// How far a runner gets before it is killed.
#[derive(Debug, Clone, Copy)]
enum Stage {
    SessionOpen,
    IntentRecorded,
    OutcomeRecorded,
    TimerSent,
}

impl Stage {
    const ALL: [Self; 4] = [
        Self::SessionOpen,
        Self::IntentRecorded,
        Self::OutcomeRecorded,
        Self::TimerSent,
    ];

    const fn name(self) -> &'static str {
        match self {
            Self::SessionOpen => "session-open",
            Self::IntentRecorded => "intent-recorded",
            Self::OutcomeRecorded => "outcome-recorded",
            Self::TimerSent => "timer-sent",
        }
    }
}

/// A process that is killed, not asked to stop, when it goes out of scope.
#[derive(Debug)]
struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        self.0.kill().expect("SIGKILL");
        let _status = self.0.wait().expect("reap");
    }
}

/// A running `lenticel-plotd` and the directory of its socket.
#[derive(Debug)]
struct Store {
    _daemon: Killed,
    dir: TempDir,
}

impl Store {
    fn start() -> Self {
        let dir = TempDir::new().expect("temp dir");
        let daemon = Command::new(env!("CARGO_BIN_EXE_lenticel-plotd"))
            .arg(dir.path().join("plot.sock"))
            .spawn()
            .expect("start lenticel-plotd");
        Self {
            _daemon: Killed(daemon),
            dir,
        }
    }

    fn socket(&self) -> PathBuf {
        self.dir.path().join("plot.sock")
    }

    fn connect(&self) -> RemotePlot {
        let started = Instant::now();
        loop {
            match RemotePlot::connect(self.socket()) {
                Ok(plot) => return plot,
                Err(error) => assert!(
                    started.elapsed() < Duration::from_secs(10),
                    "no daemon: {error}"
                ),
            }
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// Runs a runner up to `stage`, then kills it.
    fn kill_runner_at(&self, stage: Stage) {
        drop(self.connect());
        let mut child = Command::new(env::current_exe().expect("this binary"))
            .args(["runner_child", "--exact", "--ignored", "--nocapture"])
            .env(SOCKET, self.socket())
            .env(STAGE, stage.name())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start a runner");
        let output = child.stdout.take().expect("piped stdout");
        let _runner = Killed(child);
        let reached = BufReader::new(output)
            .lines()
            .map_while(Result::ok)
            .any(|line| line.ends_with(REACHED));
        assert!(reached, "the runner died before {stage:?}");
    }
}

fn event() -> UpstreamCursor {
    UpstreamCursor::new(1, b"101".to_vec())
}

fn message() -> (EffectKey, EffectOccurrence) {
    let key = EffectKey::new("POST", "/channels/1/messages", [7; 32]);
    (key, EffectOccurrence::FIRST)
}

fn sent() -> RecordedOutcome {
    RecordedOutcome::Response(RecordedResponse::new(
        200,
        vec![("x-id".to_owned(), b"9".to_vec())],
        b"sent".to_vec(),
    ))
}

fn first_step() -> CursorAdvance {
    CursorAdvance::try_new(InputPos::ZERO, InputPos::new(1)).expect("forward")
}

/// Claims, opens a session and works up to `stage`.
fn work(socket: &Path, stage: Stage) {
    let mut plot = RemotePlot::connect(socket).expect("connect");
    let generation = plot.claim().expect("claim").generation();
    let session = SessionBootstrap::new(1, b"s".to_vec(), b"100".to_vec(), b"READY".to_vec());
    plot.save_session_bootstrap(generation, &session)
        .expect("save session");
    let trigger = match stage {
        Stage::SessionOpen => return,
        Stage::IntentRecorded | Stage::OutcomeRecorded => TurnTrigger::Upstream(event()),
        Stage::TimerSent => TurnTrigger::Internal(b"timer 1".to_vec()),
    };
    let turn = plot
        .open_turn(generation, InputPos::ZERO, trigger)
        .expect("open turn")
        .turn();
    let (key, occurrence) = message();
    let slot = EffectSlot::new(turn, key, occurrence);
    let intent = plot
        .record_intent(generation, slot.clone())
        .expect("record intent");
    assert_eq!(intent, IntentOutcome::RecordedNew, "first send");
    match stage {
        Stage::SessionOpen | Stage::IntentRecorded => {}
        Stage::OutcomeRecorded | Stage::TimerSent => plot
            .record_outcome(generation, &slot, sent())
            .expect("record outcome"),
    }
}

#[test]
#[ignore = "the runner process started by the other tests"]
fn runner_child() {
    let (Some(socket), Some(wanted)) = (env::var_os(SOCKET), env::var_os(STAGE)) else {
        return;
    };
    let stage = Stage::ALL
        .into_iter()
        .find(|stage| wanted == OsStr::new(stage.name()))
        .expect("known stage");
    work(Path::new(&socket), stage);
    writeln!(io::stdout(), "{REACHED}").expect("report");
    loop {
        thread::park();
    }
}

#[test]
fn a_session_without_commits_resumes_from_where_it_opened() {
    let store = Store::start();
    store.kill_runner_at(Stage::SessionOpen);
    let snapshot = store.connect().claim().expect("claim");
    assert_eq!(
        snapshot.effective_resume_point(),
        Some(ResumePoint::new(1, b"s", b"100", b"READY")),
        "the session survived its runner"
    );
    assert_eq!(snapshot.open_turn(), None, "nothing was delivered");
}

#[test]
fn a_kill_between_intent_and_outcome_is_seen_as_ambiguous() {
    let store = Store::start();
    store.kill_runner_at(Stage::IntentRecorded);
    let mut plot = store.connect();
    let generation = plot.claim().expect("claim").generation();
    let opened = plot
        .open_turn(generation, InputPos::ZERO, TurnTrigger::Upstream(event()))
        .expect("redelivery");
    assert_eq!(opened.attempts(), 2, "the killed delivery counts");
    assert_eq!(
        opened.prior_effects().get(&message()),
        Some(&EffectRecord::InFlight),
        "it may have been sent"
    );
}

#[test]
fn a_recorded_reply_is_reused_and_the_turn_commits_once() {
    let store = Store::start();
    store.kill_runner_at(Stage::OutcomeRecorded);
    let mut plot = store.connect();
    let generation = plot.claim().expect("claim").generation();
    let opened = plot
        .open_turn(generation, InputPos::ZERO, TurnTrigger::Upstream(event()))
        .expect("redelivery");
    assert_eq!(
        opened.prior_effects().get(&message()),
        Some(&EffectRecord::Completed { outcome: sent() }),
        "the reply came back whole"
    );

    let cursor = event();
    let mut draft = Draft::new();
    draft.put(b"seen".to_vec(), b"1".to_vec());
    let consumed = [message()].into();
    let origin = TurnOrigin::Upstream(&cursor);
    let commit = TurnCommit::new(generation, opened.turn(), first_step(), origin, &draft)
        .with_consumed(&consumed);
    plot.commit_turn(&commit).expect("commit");
    assert_eq!(
        plot.commit_turn(&commit),
        Err(PlotError::PositionMismatch {
            expected: InputPos::ZERO,
            actual: InputPos::new(1),
        }),
        "a second commit is refused"
    );
    assert_eq!(
        plot.read(b"seen").expect("read"),
        Some(b"1".to_vec()),
        "the draft was applied"
    );
}

#[test]
fn an_event_starts_clean_after_a_timer_turn_was_killed() {
    let store = Store::start();
    store.kill_runner_at(Stage::TimerSent);
    let mut plot = store.connect();
    let generation = plot.claim().expect("claim").generation();
    let opened = plot
        .open_turn(generation, InputPos::ZERO, TurnTrigger::Upstream(event()))
        .expect("open");
    assert_eq!(opened.attempts(), 1, "first delivery of this event");
    assert!(opened.prior_effects().is_empty(), "no foreign journal");
    assert_eq!(
        opened.abandoned().map(OpenTurn::turn),
        Some(TurnId::FIRST),
        "the lost timer turn is reported"
    );
}

#[test]
fn a_runner_that_was_only_paused_is_fenced_out() {
    let store = Store::start();
    let mut paused = store.connect();
    let old = paused.claim().expect("first claim").generation();
    let trigger = TurnTrigger::Internal(b"timer 1".to_vec());
    let turn = paused
        .open_turn(old, InputPos::ZERO, trigger)
        .expect("open")
        .turn();
    let current = store.connect().claim().expect("take over").generation();

    let draft = Draft::new();
    let commit = TurnCommit::new(old, turn, first_step(), TurnOrigin::Internal, &draft);
    assert_eq!(
        paused.commit_turn(&commit),
        Err(PlotError::StaleGeneration {
            attempted: old,
            current: Some(current),
        }),
        "its connection still works, its generation does not"
    );
}

#[test]
fn a_lost_daemon_fails_this_call_and_every_later_one() {
    let store = Store::start();
    let mut plot = store.connect();
    let generation = plot.claim().expect("claim").generation();
    drop(store);
    for _ in 0..2 {
        assert!(
            matches!(
                plot.verify_generation(generation),
                Err(PlotError::Backend(_))
            ),
            "no answer is never success"
        );
    }
}

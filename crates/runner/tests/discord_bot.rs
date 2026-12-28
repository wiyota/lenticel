//! Runs a small Node.js bot under the runner, against a scripted Discord on this machine.

#![cfg(test)]

use std::future::pending;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use lenticel_core::{
    AmbiguousPolicy, Arrival, CursorAdvance, EffectSlot, FencedCommand, FencedReply, Generation,
    Held, Holder, InputPos, IntentOutcome, Job, Lease, LeaseError, MemoryLease, MemoryPlot,
    OpenedTurn, PlotError, PlotSnapshot, PlotStore, Reception, RecordedOutcome, SessionBootstrap,
    TurnCommit, TurnId, TurnOrigin, TurnTrigger, UpstreamCursor,
};
use lenticel_runner::{FailedEvent, Hooks, Program, Stopped, Worker, keep, run};
use rustix::process::{Pid, test_kill_process};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

const LIMIT: Duration = Duration::from_secs(60);

/// What Discord knows: the events of its session, and the messages it was sent.
#[derive(Debug, Default)]
struct State {
    log: Vec<String>,
    /// How many of the events it sent again after a `Resume`, which it does only once.
    forgotten: usize,
    identifies: u32,
    received: Vec<String>,
}

#[derive(Debug, Clone)]
struct Discord {
    gateway: SocketAddr,
    api: SocketAddr,
    state: Arc<Mutex<State>>,
}

impl Discord {
    /// A Discord whose session has these messages from the start.
    async fn start(messages: &[&str]) -> Self {
        let gateway = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let api = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let discord = Self {
            gateway: gateway.local_addr().expect("address"),
            api: api.local_addr().expect("address"),
            state: Arc::default(),
        };
        let mut log = vec![format!(
            r#"{{"op":0,"t":"READY","s":1,"d":{{"session_id":"a","resume_gateway_url":"ws://{}","guilds":[]}}}}"#,
            discord.gateway
        )];
        for (seq, content) in (2..).zip(messages) {
            log.push(format!(
                r#"{{"op":0,"t":"MESSAGE_CREATE","s":{seq},"d":{{"content":"{content}"}}}}"#
            ));
        }
        discord.state.lock().expect("lock").log = log;
        drop(tokio::spawn(discord.clone().serve_gateway(gateway)));
        drop(tokio::spawn(discord.clone().serve_api(api)));
        discord
    }

    async fn serve_gateway(self, listener: TcpListener) {
        while let Ok((stream, _)) = listener.accept().await {
            drop(tokio::spawn(self.clone().gateway_connection(stream)));
        }
    }

    async fn gateway_connection(self, stream: TcpStream) {
        // A runner that only looks whether Discord is there hangs up at once.
        let Ok(mut socket) = accept_async(stream).await else {
            return;
        };
        let hello = r#"{"op":10,"d":{"heartbeat_interval":45000}}"#;
        socket.send(Message::text(hello)).await.expect("hello");
        // How many events of the session it was sent, once it has one.
        let mut sent = None;
        loop {
            let events = tokio::select! {
                frame = socket.next() => {
                    let Some(Ok(frame)) = frame else { return };
                    let (events, seen) = self.answer(frame.to_text().unwrap_or_default());
                    sent = seen.or(sent);
                    events
                }
                () = sleep(Duration::from_millis(10)) => {
                    let state = self.state.lock().expect("lock");
                    let news = sent.map_or_else(Vec::new, |sent| state.log[sent..].to_vec());
                    sent = sent.and(Some(state.log.len()));
                    news
                }
            };
            let mut frames =
                futures_util::stream::iter(events).map(|event| Ok(Message::text(event)));
            if socket.send_all(&mut frames).await.is_err() {
                return;
            }
        }
    }

    /// What it sends then, and how many events of the session the bot has after that.
    fn answer(&self, frame: &str) -> (Vec<String>, Option<usize>) {
        let mut state = self.state.lock().expect("lock");
        if frame.starts_with(r#"{"op":2"#) {
            assert!(frame.contains(r#""token":"real""#), "{frame}");
            state.identifies = state.identifies.saturating_add(1);
            (state.log.clone(), Some(state.log.len()))
        } else if frame.starts_with(r#"{"op":6"#) {
            let seen = frame.rsplit_once(r#""seq":"#).expect("seq").1;
            let seen: usize = seen.trim_end_matches('}').parse().expect("number");
            assert!(seen >= state.forgotten, "Discord ends the session: {frame}");
            state.forgotten = state.log.len();
            let missed = state.log.iter().skip(seen).cloned().collect();
            (missed, Some(state.log.len()))
        } else {
            (Vec::new(), None)
        }
    }

    async fn serve_api(self, listener: TcpListener) {
        while let Ok((mut stream, _)) = listener.accept().await {
            if matches!(stream.peek(&mut [0]).await, Ok(0) | Err(_)) {
                continue;
            }
            let mut text = String::new();
            while !text.ends_with('}') {
                let mut buffer = [0; 4096];
                let read = stream.read(&mut buffer).await.expect("read");
                assert_ne!(read, 0, "cut off after {text:?}");
                text.push_str(std::str::from_utf8(&buffer[..read]).expect("text"));
            }
            assert!(text.contains("authorization: Bot real\r\n"), "{text}");
            let content = text.rsplit_once(r#""content":""#).expect("content").1;
            let content = content.split_once('"').expect("end").0.to_owned();
            self.state
                .lock()
                .expect("lock")
                .received
                .push(content.clone());
            if content == "slow" {
                sleep(Duration::from_millis(100)).await;
            }
            let answer = "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 2\r\n\r\n{}";
            stream.write_all(answer.as_bytes()).await.expect("answer");
        }
    }

    /// Another message.
    fn say(&self, content: &str) {
        let log = &mut self.state.lock().expect("lock").log;
        let seq = log.len().saturating_add(1);
        log.push(format!(
            r#"{{"op":0,"t":"MESSAGE_CREATE","s":{seq},"d":{{"content":"{content}"}}}}"#
        ));
    }

    fn received(&self) -> Vec<String> {
        self.state.lock().expect("lock").received.clone()
    }
}

/// The bot, with a directory where it remembers which deaths are done.
fn worker(discord: &Discord, marks: &TempDir) -> Worker {
    worker_at(discord.gateway, discord.api, marks)
}

fn worker_at(gateway: SocketAddr, api: SocketAddr, marks: &TempDir) -> Worker {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let hooks = Hooks::unpack(&marks.path().join("hooks")).expect("hooks");
    let program = Program::new("node")
        .arg(here.join("tests/bot.mjs"))
        .env("MARKS", marks.path())
        .hooked(&hooks)
        .expect("hooked");
    let bot = lenticel_runner::Discord::new("real")
        .at(format!("ws://{gateway}"), format!("http://{api}"));
    Worker::new(program, bot)
}

/// Runs the worker until Discord has `count` messages and the turns had time to commit.
async fn run_until(plot: &mut MemoryPlot, worker: &Worker, discord: &Discord, count: usize) {
    let enough = async {
        while discord.received().len() < count {
            sleep(Duration::from_millis(10)).await;
        }
        sleep(Duration::from_millis(300)).await;
    };
    tokio::select! {
        stopped = run(plot, worker) => panic!("stopped: {stopped:?}"),
        done = timeout(LIMIT, enough) => done.expect("in time"),
    }
}

#[tokio::test]
async fn a_bot_that_keeps_dying_answers_everything_once() {
    let messages = [
        "say a",
        "die-before b",
        "die-after c",
        "twice d",
        "die-after e",
        "die-during slow",
        "say f",
    ];
    let discord = Discord::start(&messages).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&discord, &marks);
    let mut plot = MemoryPlot::new();
    run_until(&mut plot, &worker, &discord, 8).await;
    let wanted = ["a", "b", "c", "d", "d", "e", "slow", "f"];
    assert_eq!(discord.received(), wanted, "once each, in order");
    let committed = InputPos::new(7);
    assert_eq!(plot.committed_pos(), committed, "one turn per message");

    // Another runner takes over and finds nothing left to do.
    let deaths = plot.claim().expect("claim").generation();
    assert!(deaths.get() >= 5, "four deaths and this claim: {deaths:?}");
    let again = timeout(Duration::from_secs(2), run(&mut plot, &worker)).await;
    assert!(again.is_err(), "still running: {again:?}");
    assert_eq!(discord.received(), wanted, "nothing was repeated");
    let identifies = discord.state.lock().expect("lock").identifies;
    assert_eq!(identifies, 1, "one session for all of it");
}

#[tokio::test]
async fn an_event_that_always_kills_the_bot_is_quarantined() {
    let discord = Discord::start(&["say a", "poison", "say b"]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&discord, &marks)
        .max_attempts(2)
        .on_failure(FailedEvent::Stop);
    let mut plot = MemoryPlot::new();
    let stopped = timeout(LIMIT, run(&mut plot, &worker)).await;
    let Ok(Stopped::Quarantined(turn)) = stopped else {
        panic!("{stopped:?}");
    };
    assert_eq!(turn.get(), 2, "the poisonous turn");
    assert_eq!(discord.received(), ["a"], "nothing after it");
}

#[tokio::test]
async fn a_turn_that_hangs_is_tried_again() {
    let discord = Discord::start(&["hang"]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&discord, &marks)
        .max_attempts(2)
        .on_failure(FailedEvent::Stop)
        .on_ambiguity(AmbiguousPolicy::RetrySend)
        .turn_timeout(Duration::from_millis(200));
    let stopped = timeout(LIMIT, run(&mut MemoryPlot::new(), &worker)).await;
    assert!(
        matches!(stopped, Ok(Stopped::Quarantined(_))),
        "{stopped:?}"
    );
}

#[tokio::test]
async fn a_turn_that_takes_another_path_is_noticed_soon() {
    let discord = Discord::start(&["differ a"]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&discord, &marks)
        .max_attempts(2)
        .on_failure(FailedEvent::Stop)
        .hold_timeout(Duration::from_millis(300));
    // The turn itself may be silent for much longer than this test takes.
    let stopped = timeout(LIMIT, run(&mut MemoryPlot::new(), &worker)).await;
    assert!(
        matches!(stopped, Ok(Stopped::Quarantined(_))),
        "{stopped:?}"
    );
    assert_eq!(discord.received(), ["a"], "the other answer is not sent");
}

#[tokio::test]
async fn an_event_that_failed_too_often_is_skipped() {
    let discord = Discord::start(&["say a", "poison", "say b"]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&discord, &marks).max_attempts(2);
    let mut plot = MemoryPlot::new();
    run_until(&mut plot, &worker, &discord, 2).await;
    assert_eq!(discord.received(), ["a", "b"], "the bot goes on");
    assert_eq!(plot.committed_pos(), InputPos::new(3), "no event is left");
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Bot {
    Running,
    Gone,
}

/// What the bot that started last does.
fn bot(marks: &TempDir) -> Bot {
    std::fs::read_to_string(marks.path().join("pid"))
        .ok()
        .and_then(|pid| Pid::from_raw(pid.parse().ok()?))
        .filter(|pid| test_kill_process(*pid).is_ok())
        .map_or(Bot::Gone, |_| Bot::Running)
}

/// Waits until the bot does what is wanted.
async fn becomes(marks: &TempDir, wanted: Bot) {
    let reached = async {
        while bot(marks) != wanted {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(LIMIT, reached).await.expect("in time");
}

/// A lease that the test gives and takes.
#[derive(Debug, Clone)]
struct Given(Arc<Mutex<Option<Held>>>);

impl Given {
    fn set(&self, held: Option<Held>) {
        *self.0.lock().expect("lock") = held;
    }
}

impl Lease for Given {
    fn hold(&mut self, _: Holder, _: Duration) -> Result<Held, LeaseError> {
        let held = self.0.lock().map_or(None, |held| *held);
        held.ok_or_else(|| LeaseError::new("away"))
    }

    fn release(&mut self, _: Holder) -> Result<(), LeaseError> {
        self.set(Some(Held::ByAnother));
        Ok(())
    }
}

#[tokio::test]
async fn a_bot_runs_only_while_its_runner_holds_the_lease() {
    const TERM: Duration = Duration::from_millis(600);
    let discord = Discord::start(&["say a"]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&discord, &marks);
    let lease = Given(Arc::new(Mutex::new(Some(Held::ByAnother))));
    let mut plot = MemoryPlot::new();
    let script = async {
        sleep(TERM).await;
        assert_eq!(bot(&marks), Bot::Gone, "another runs it");
        for lost in [Some(Held::ByAnother), None] {
            lease.set(Some(Held::ByCaller));
            becomes(&marks, Bot::Running).await;
            sleep(TERM * 2).await;
            assert_eq!(bot(&marks), Bot::Running, "the lease is renewed");
            lease.set(lost);
            becomes(&marks, Bot::Gone).await;
        }
    };
    tokio::select! {
        stopped = keep(&mut plot, &worker, lease.clone(), TERM, pending()) => panic!("{stopped:?}"),
        () = script => {}
    }
    assert_eq!(discord.received(), ["a"], "answered once");
}

#[tokio::test]
async fn a_runner_that_is_asked_to_stop_leaves_nothing_in_doubt() {
    const TERM: Duration = Duration::from_secs(6);
    let discord = Discord::start(&["say slow", "say b"]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&discord, &marks);
    let mut plot = MemoryPlot::new();
    let lease = MemoryLease::new();
    let sending = async {
        while discord.received().is_empty() {
            sleep(Duration::from_millis(5)).await;
        }
    };
    let kept = keep(&mut plot, &worker, lease.clone(), TERM, sending);
    let stopped = timeout(LIMIT, kept).await.expect("in time");
    assert_eq!(stopped, Stopped::Asked);
    assert_eq!(bot(&marks), Bot::Gone, "killed with its runner");
    let freed = lease.clone().hold(Holder::random(), TERM);
    assert_eq!(freed, Ok(Held::ByCaller), "the lease is free at once");

    // The next one would stop if it did not know whether the answer was sent.
    run_until(&mut plot, &worker, &discord, 2).await;
    assert_eq!(discord.received(), ["slow", "b"], "once each");
}

/// A Plot that several runners reach.
#[derive(Debug, Clone, Default)]
struct Shared(Arc<Mutex<MemoryPlot>>);

impl Shared {
    fn plot(&self) -> std::sync::MutexGuard<'_, MemoryPlot> {
        self.0.lock().expect("lock")
    }
}

impl PlotStore for Shared {
    fn claim(&mut self) -> Result<PlotSnapshot, PlotError> {
        self.plot().claim()
    }
    fn verify_generation(&self, generation: Generation) -> Result<(), PlotError> {
        self.plot().verify_generation(generation)
    }
    fn next_job(&mut self, generation: Generation) -> Result<Option<Job>, PlotError> {
        self.plot().next_job(generation)
    }
    fn open_turn(
        &mut self,
        generation: Generation,
        expected_pos: InputPos,
        trigger: TurnTrigger,
    ) -> Result<OpenedTurn, PlotError> {
        self.plot().open_turn(generation, expected_pos, trigger)
    }
    fn save_session_bootstrap(
        &mut self,
        generation: Generation,
        bootstrap: &SessionBootstrap,
    ) -> Result<(), PlotError> {
        self.plot().save_session_bootstrap(generation, bootstrap)
    }
    fn receive(
        &mut self,
        generation: Generation,
        arrival: &Arrival,
    ) -> Result<Reception, PlotError> {
        self.plot().receive(generation, arrival)
    }
    fn advance_level0_cursor(
        &mut self,
        generation: Generation,
        advance: CursorAdvance,
        cursor: &UpstreamCursor,
    ) -> Result<(), PlotError> {
        self.plot()
            .advance_level0_cursor(generation, advance, cursor)
    }
    fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, PlotError> {
        self.plot().read(key)
    }
    fn record_intent(
        &mut self,
        generation: Generation,
        slot: EffectSlot,
    ) -> Result<IntentOutcome, PlotError> {
        self.plot().record_intent(generation, slot)
    }
    fn prepare_ambiguous_retry(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
    ) -> Result<(), PlotError> {
        self.plot().prepare_ambiguous_retry(generation, slot)
    }
    fn record_outcome(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
        outcome: RecordedOutcome,
    ) -> Result<(), PlotError> {
        self.plot().record_outcome(generation, slot, outcome)
    }
    fn commit_turn(&mut self, commit: &TurnCommit<'_>) -> Result<(), PlotError> {
        self.plot().commit_turn(commit)
    }
    fn skip_poison_turn(
        &mut self,
        generation: Generation,
        turn: TurnId,
        advance: CursorAdvance,
        origin: TurnOrigin<'_>,
    ) -> Result<(), PlotError> {
        self.plot()
            .skip_poison_turn(generation, turn, advance, origin)
    }
    fn execute_fenced(
        &mut self,
        generation: Generation,
        command: &FencedCommand,
    ) -> Result<FencedReply, PlotError> {
        self.plot().execute_fenced(generation, command)
    }
}

#[tokio::test]
async fn the_holder_of_the_lease_goes_on_after_a_late_claim_of_another_runner() {
    const TERM: Duration = Duration::from_millis(600);
    let discord = Discord::start(&["say a"]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&discord, &marks);
    let plot = Shared::default();
    let script = async {
        while discord.received().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
        // The turn has time to commit.
        sleep(Duration::from_millis(300)).await;
        let late = plot.clone().claim().expect("claim").generation();
        discord.say("say b");
        while discord.received().len() < 2 {
            sleep(Duration::from_millis(10)).await;
        }
        assert!(plot.verify_generation(late).is_err(), "claimed back");
    };
    let mut store = plot.clone();
    tokio::select! {
        stopped = keep(&mut store, &worker, MemoryLease::new(), TERM, pending()) => panic!("{stopped:?}"),
        done = timeout(LIMIT, script) => done.expect("in time"),
    }
    assert_eq!(discord.received(), ["a", "b"], "once each");
}

/// The only way from one machine to a service, until it is cut.
#[derive(Debug)]
struct Cable {
    address: SocketAddr,
    carrying: tokio::task::JoinHandle<()>,
}

impl Cable {
    async fn to(service: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let carrying = tokio::spawn(Self::carry(listener, service));
        Self { address, carrying }
    }

    async fn carry(listener: TcpListener, service: SocketAddr) {
        let mut carried = tokio::task::JoinSet::new();
        while let Ok((mut near, _)) = listener.accept().await {
            let _connection = carried.spawn(async move {
                let mut far = TcpStream::connect(service).await?;
                tokio::io::copy_bidirectional(&mut near, &mut far).await
            });
        }
    }

    fn cut(&self) {
        self.carrying.abort();
    }
}

/// A runner's machine, with a bot of its own, and its ways to the Gateway and the API.
struct Machine {
    marks: TempDir,
    worker: Worker,
    gateway: Cable,
    api: Cable,
}

impl Machine {
    async fn near(discord: &Discord) -> Self {
        let marks = tempfile::tempdir().expect("directory");
        let gateway = Cable::to(discord.gateway).await;
        let api = Cable::to(discord.api).await;
        let worker = worker_at(gateway.address, api.address, &marks);
        Self {
            marks,
            worker,
            gateway,
            api,
        }
    }

    fn pid(&self) -> Option<String> {
        std::fs::read_to_string(self.marks.path().join("pid")).ok()
    }
}

#[tokio::test]
async fn a_runner_that_no_longer_reaches_discord_hands_over_only_to_one_that_does() {
    const TERM: Duration = Duration::from_millis(600);
    let discord = Discord::start(&["say a"]).await;
    let (one, other) = (Machine::near(&discord).await, Machine::near(&discord).await);
    let (plot, lease) = (Shared::default(), MemoryLease::new());
    let (mut ones, mut others) = (plot.clone(), plot);
    let first = keep(&mut ones, &one.worker, lease.clone(), TERM, pending());
    let second = async {
        becomes(&one.marks, Bot::Running).await;
        keep(&mut others, &other.worker, lease, TERM, pending()).await
    };
    let script = async {
        while discord.received().is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
        sleep(TERM * 2).await;
        assert_eq!(bot(&other.marks), Bot::Gone, "one bot is enough");
        // The API alone is not enough for a bot.
        one.gateway.cut();
        becomes(&other.marks, Bot::Running).await;
        becomes(&one.marks, Bot::Gone).await;
        discord.say("say b");
        while discord.received().len() < 2 {
            sleep(Duration::from_millis(10)).await;
        }
        let running = other.pid();
        other.api.cut();
        sleep(TERM * 6).await;
        assert_eq!(bot(&other.marks), Bot::Running, "nobody else reaches it");
        assert_eq!(other.pid(), running, "not started again");
        assert_eq!(bot(&one.marks), Bot::Gone, "it cannot do any better");
    };
    tokio::select! {
        stopped = first => panic!("{stopped:?}"),
        stopped = second => panic!("{stopped:?}"),
        done = timeout(LIMIT, script) => done.expect("in time"),
    }
    assert_eq!(discord.received(), ["a", "b"], "once each");
}

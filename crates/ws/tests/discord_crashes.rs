//! Runs [`Link`] and a Plot against a small model of the Discord Gateway while
//! connections drop, runners die and sessions expire at random points.

#![cfg(test)]

use std::collections::{BTreeSet, VecDeque};

use lenticel_core::{
    Arrival, CursorAdvance, Draft, Generation, InputPos, MemoryPlot, PlotStore as _, ReceivedEvent,
    SessionBootstrap, TurnCommit, TurnOrigin, TurnTrigger, UpstreamCursor,
};
use lenticel_ws::discord::{Action, AfterClose, Identity, Link, SessionChange, Target};
use proptest::prelude::*;
use serde_json::{Value, json};

const GUILDS: [&str; 2] = ["g1", "g2"];

/// Sessions as Discord keeps them, which it forgets piece by piece.
#[derive(Debug, Default)]
struct Gateway {
    session: u64,
    /// Every frame it ever numbered.
    log: Vec<String>,
    /// How many of them it no longer has: those before a heartbeat's, or sent after a `Resume`.
    forgotten: usize,
    /// Number of `GUILDS` already sent in this session.
    guilds: usize,
    /// Sessions whose `Resume` it refused.
    lost_sessions: BTreeSet<Option<String>>,
    /// Times that was no fault of the runner: the session expired, or broke before the runner
    /// could read what Discord forgot by sending it.
    excused: usize,
    outbox: VecDeque<String>,
    stream: Stream,
}

/// Whether the current connection has identified or resumed.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Stream {
    #[default]
    Greeting,
    Live,
}

impl Gateway {
    fn hello(&mut self) {
        let forgotten = self.log.iter().take(self.forgotten);
        if self
            .outbox
            .iter()
            .any(|frame| forgotten.clone().any(|gone| gone == frame))
        {
            self.excused = self.excused.saturating_add(1);
        }
        self.outbox.clear();
        self.stream = Stream::Greeting;
        let hello = json!({"op": 10, "d": {"heartbeat_interval": 41_250}});
        self.outbox.push_back(hello.to_string());
    }

    fn emit(&mut self, name: &str, data: &Value) {
        let seq = self.log.len().checked_add(1).expect("small log");
        let frame = json!({"op": 0, "t": name, "s": seq, "d": data}).to_string();
        self.log.push(frame.clone());
        if self.stream == Stream::Live {
            self.outbox.push_back(frame);
        }
    }

    /// The next listed guild, or an ordinary message once all have been sent.
    fn something_happens(&mut self, guild_first: Order) {
        match GUILDS.get(self.guilds) {
            Some(id) if guild_first == Order::Guild => {
                self.guilds = self.guilds.checked_add(1).expect("few guilds");
                self.emit("GUILD_CREATE", &json!({"id": id, "name": "n"}));
            }
            _ => self.emit("MESSAGE_CREATE", &json!({"content": self.log.len()})),
        }
    }

    fn receive(&mut self, frame: &str) {
        let frame: Value = serde_json::from_str(frame).expect("JSON from the link");
        if frame.pointer("/op") != Some(&json!(1)) {
            assert_eq!(frame.pointer("/d/token"), Some(&json!("real")), "the token");
        }
        match frame.pointer("/op").and_then(Value::as_u64) {
            Some(1) => {
                let seen = frame.pointer("/d").and_then(Value::as_u64).unwrap_or(0);
                self.forgotten = usize::try_from(seen).expect("small").max(self.forgotten);
            }
            Some(2) => {
                self.stream = Stream::Live;
                self.session = self.session.checked_add(1).expect("few sessions");
                self.log.clear();
                self.forgotten = 0;
                self.guilds = 0;
                let guilds: Vec<Value> = GUILDS.map(|id| json!({"id": id})).to_vec();
                let id = self.session.to_string();
                let ready = json!({
                    "session_id": id, "resume_gateway_url": "wss://resume", "guilds": guilds,
                });
                self.emit("READY", &ready);
            }
            Some(6) => {
                let id = frame.pointer("/d/session_id").and_then(Value::as_str);
                let seq = frame.pointer("/d/seq").and_then(Value::as_u64);
                let seen = usize::try_from(seq.expect("seq")).expect("small");
                if id != Some(self.session.to_string().as_str()) || seen < self.forgotten {
                    let _again = self.lost_sessions.insert(id.map(str::to_owned));
                    self.outbox
                        .push_back(json!({"op": 9, "d": false}).to_string());
                    return;
                }
                self.outbox.extend(self.log.iter().skip(seen).cloned());
                self.stream = Stream::Live;
                self.emit("RESUMED", &json!({}));
                self.forgotten = self.log.len();
            }
            other => panic!("unexpected opcode {other:?}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Order {
    Guild,
    Message,
}

#[derive(Debug, Clone)]
enum Step {
    Happens(Order),
    /// The link reads one frame.
    Read,
    Heartbeat,
    /// The container starts the oldest queued event.
    Open,
    /// The container finishes it.
    Commit,
    ConnectionDrops,
    RunnerDies,
    /// Discord forgets the session, as after a long outage.
    SessionExpires,
}

fn steps() -> impl Strategy<Value = Step> {
    prop_oneof![
        3 => prop_oneof![Just(Order::Guild), Just(Order::Message)].prop_map(Step::Happens),
        8 => Just(Step::Read),
        2 => Just(Step::Heartbeat),
        4 => Just(Step::Open),
        4 => Just(Step::Commit),
        1 => Just(Step::ConnectionDrops),
        1 => Just(Step::RunnerDies),
        1 => Just(Step::SessionExpires),
    ]
}

fn identity() -> Identity {
    Identity::new("real", r#"{"token":"placeholder","intents":1}"#).expect("identity")
}

/// One runner process: everything here is lost when it dies.
#[derive(Debug)]
struct Runner {
    link: Link,
    generation: Generation,
    epoch: u64,
    queue: VecDeque<ReceivedEvent>,
    open: Option<ReceivedEvent>,
}

impl Runner {
    fn start(plot: &mut MemoryPlot) -> Self {
        let snapshot = plot.claim().expect("claim");
        let link = snapshot.effective_resume_point().map_or_else(
            || Ok(Link::new(identity())),
            |at| Link::restore(identity(), at),
        );
        Self {
            link: link.expect("restore what was saved"),
            generation: snapshot.generation(),
            epoch: snapshot
                .session_bootstrap()
                .map_or(0, SessionBootstrap::session_epoch),
            queue: snapshot.inbox().to_vec().into(),
            open: None,
        }
    }

    fn read(&mut self, gateway: &mut Gateway, plot: &mut MemoryPlot) {
        let Some(frame) = gateway.outbox.pop_front() else {
            return;
        };
        for action in self.link.receive(&frame).expect("a valid frame") {
            match action {
                Action::Send(text) => gateway.receive(&text),
                Action::SaveSession(change) => self.save(change, plot),
                Action::Deliver(event) => {
                    let payload = event.text().as_bytes().to_vec();
                    let received = ReceivedEvent::new(event.cursor(self.epoch), payload);
                    self.keep(&Arrival::Event(received.clone()), plot);
                    self.queue.push_back(received);
                }
                Action::Pass(passed) => {
                    self.keep(&Arrival::Passed(passed.cursor(self.epoch)), plot);
                }
                Action::Reconnect { .. } => gateway.hello(),
                Action::StartHeartbeat { .. } | Action::CaughtUp | Action::Show(_) => {}
                other => panic!("unknown action {other:?}"),
            }
        }
    }

    fn save(&mut self, change: SessionChange, plot: &mut MemoryPlot) {
        if change == SessionChange::Opened {
            self.epoch = self.epoch.checked_add(1).expect("few epochs");
        }
        let saved = self.link.bootstrap(self.epoch).expect("encode");
        plot.save_session_bootstrap(self.generation, &saved.expect("open"))
            .expect("save session");
        if change == SessionChange::Opened {
            let start = UpstreamCursor::new(self.epoch, b"1".to_vec());
            self.link.kept(&start).expect("a sequence number");
        }
    }

    fn keep(&mut self, arrival: &Arrival, plot: &mut MemoryPlot) {
        let _reception = plot.receive(self.generation, arrival).expect("keep");
        self.link.kept(arrival.cursor()).expect("a sequence number");
    }

    fn open(&mut self, plot: &mut MemoryPlot) {
        if self.open.is_some() {
            return;
        }
        if let Some(event) = self.queue.pop_front() {
            let trigger = TurnTrigger::Upstream(event.cursor().clone());
            let _opened = plot
                .open_turn(self.generation, plot.committed_pos(), trigger)
                .expect("the event that comes next is the one that holds the turn");
            self.open = Some(event);
        }
    }

    /// Commits the open turn and returns its event.
    fn commit(&mut self, plot: &mut MemoryPlot) -> Option<ReceivedEvent> {
        let event = self.open.take()?;
        let (from, draft) = (plot.committed_pos(), Draft::new());
        let turn = lenticel_core::TurnId::after(from).expect("few turns");
        let step = CursorAdvance::try_new(from, InputPos::new(turn.get())).expect("forward");
        let origin = TurnOrigin::Upstream(event.cursor());
        plot.commit_turn(&TurnCommit::new(
            self.generation,
            turn,
            step,
            origin,
            &draft,
        ))
        .expect("commit");
        Some(event)
    }
}

/// The messages among `log`, which are what the bot must see.
fn messages(log: &[String]) -> Vec<&[u8]> {
    let is_message = |frame: &&String| frame.contains("MESSAGE_CREATE");
    log.iter()
        .filter(is_message)
        .map(String::as_bytes)
        .collect()
}

/// Session and sequence number of an event.
fn place(event: &ReceivedEvent) -> (u64, u64) {
    let seq = std::str::from_utf8(event.cursor().cursor()).expect("digits");
    (
        event.cursor().session_epoch(),
        seq.parse().expect("a number"),
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// No message that arrived is lost, repeated or reordered, not even when its session ends.
    /// The runner itself never causes that end. A new container always starts from `READY` and
    /// the guilds sent so far.
    #[test]
    fn every_message_commits_once_and_in_order(steps in prop::collection::vec(steps(), 1..150)) {
        let mut plot = MemoryPlot::new();
        let mut gateway = Gateway::default();
        gateway.hello();
        let mut runner = Runner::start(&mut plot);
        let mut committed: Vec<ReceivedEvent> = Vec::new();
        for step in steps {
            match step {
                // Nothing is numbered before the first READY.
                Step::Happens(_) if gateway.log.is_empty() => {}
                Step::Happens(order) => gateway.something_happens(order),
                Step::Read => runner.read(&mut gateway, &mut plot),
                Step::Heartbeat => {
                    if let Action::Send(beat) = runner.link.heartbeat_due().expect("beat") {
                        gateway.receive(&beat);
                        let _answered = runner.link.receive(r#"{"op":11}"#).expect("answer");
                    }
                }
                Step::Open => runner.open(&mut plot),
                Step::Commit => committed.extend(runner.commit(&mut plot)),
                Step::ConnectionDrops => {
                    prop_assert_eq!(runner.link.closed(None), AfterClose::Reconnect);
                    gateway.hello();
                }
                Step::RunnerDies => {
                    runner = Runner::start(&mut plot);
                    gateway.hello();
                }
                Step::SessionExpires => {
                    gateway.session = gateway.session.checked_add(1).expect("few sessions");
                    gateway.excused = gateway.excused.saturating_add(1);
                    gateway.outbox.clear();
                    gateway.hello();
                }
            }
        }

        // Let everything settle.
        for _ in 0..400 {
            runner.read(&mut gateway, &mut plot);
            runner.open(&mut plot);
            committed.extend(runner.commit(&mut plot));
        }
        prop_assert!(gateway.lost_sessions.len() <= gateway.excused, "{gateway:?}");
        let seen: Vec<&[u8]> = committed
            .iter()
            .filter(|event| event.cursor().session_epoch() == runner.epoch)
            .map(ReceivedEvent::payload)
            .collect();
        prop_assert_eq!(seen, messages(&gateway.log));
        let before: Vec<(u64, u64)> = committed.iter().map(place).collect();
        prop_assert!(before.is_sorted_by(|a, b| a < b), "once and in order: {before:?}");

        let sent = gateway.log.iter().filter(|frame| {
            frame.contains("READY") || frame.contains("GUILD_CREATE")
        });
        let restarted = Runner::start(&mut plot);
        prop_assert!(restarted.link.bootstrap_frames().eq(sent.map(String::as_str)));
    }
}

/// A session whose start is kept.
fn opened() -> Link {
    let mut link = Link::new(identity());
    let ready = json!({"op": 0, "t": "READY", "s": 1, "d": {
        "session_id": "a", "resume_gateway_url": "wss://resume", "guilds": [],
    }});
    let actions = link.receive(&ready.to_string()).expect("READY");
    assert_eq!(
        actions,
        [Action::SaveSession(SessionChange::Opened)],
        "a new session is saved first"
    );
    assert!(!link.is_all_kept(), "not yet");
    link.kept(&UpstreamCursor::new(1, b"1".to_vec()))
        .expect("a sequence number");
    assert!(link.is_all_kept(), "now it is");
    link
}

#[test]
fn a_connection_that_stops_answering_is_replaced_without_ending_the_session() {
    let mut link = opened();
    let beat = Action::Send(r#"{"op":1,"d":1}"#.to_owned());
    assert_eq!(link.heartbeat_due(), Ok(beat.clone()), "first beat");
    assert_eq!(link.receive(r#"{"op":11}"#), Ok(vec![]), "answered");
    assert_eq!(link.heartbeat_due(), Ok(beat), "second beat");
    assert_eq!(
        link.heartbeat_due(),
        Ok(Action::Reconnect { code: 4000 }),
        "no answer"
    );
    assert_eq!(link.target(), Target::Resume("wss://resume"), "resumable");
}

#[test]
fn close_codes_decide_between_resuming_starting_over_and_giving_up() {
    for (code, after, target) in [
        (None, AfterClose::Reconnect, Target::Resume("wss://resume")),
        (
            Some(4000),
            AfterClose::Reconnect,
            Target::Resume("wss://resume"),
        ),
        (Some(4007), AfterClose::Reconnect, Target::Fresh),
        (Some(4009), AfterClose::Reconnect, Target::Fresh),
        (
            Some(4004),
            AfterClose::GiveUp { code: 4004 },
            Target::Resume("wss://resume"),
        ),
        (
            Some(4014),
            AfterClose::GiveUp { code: 4014 },
            Target::Resume("wss://resume"),
        ),
    ] {
        let mut link = opened();
        assert_eq!(link.closed(code), after, "after {code:?}");
        assert_eq!(link.target(), target, "target after {code:?}");
    }
}

#[test]
fn invalid_session_says_whether_to_resume() {
    for (frame, target) in [
        (r#"{"op":9,"d":true}"#, Target::Resume("wss://resume")),
        (r#"{"op":9,"d":false}"#, Target::Fresh),
        (r#"{"op":7,"d":null}"#, Target::Resume("wss://resume")),
    ] {
        let mut link = opened();
        let actions = link.receive(frame).expect("known opcode");
        assert_eq!(actions, [Action::Reconnect { code: 4000 }], "{frame}");
        assert_eq!(link.target(), target, "{frame}");
    }
}

#[test]
fn debug_output_hides_the_token() {
    assert!(!format!("{:?}", opened()).contains("real"), "no token");
}

#[test]
fn identify_keeps_the_guests_payload_but_not_its_token_or_compression() {
    let guest = r#"{"token":"placeholder","intents":513,"compress":true}"#;
    let mut link = Link::new(Identity::new("real", guest).expect("identity"));
    let hello = r#"{"op":10,"d":{"heartbeat_interval":45000}}"#;
    let actions = link.receive(hello).expect("Hello");
    let [
        Action::StartHeartbeat {
            interval_ms: 45_000,
        },
        Action::Send(identify),
    ] = actions.as_slice()
    else {
        panic!("unexpected actions {actions:?}");
    };
    let sent: Value = serde_json::from_str(identify).expect("JSON");
    let wanted = json!({"op": 2, "d": {"token": "real", "intents": 513, "compress": false}});
    assert_eq!(sent, wanted, "identify frame");
}

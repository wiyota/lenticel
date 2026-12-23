//! What a program sees through the port, and what stays of it.
//!
//! Runs against the server that `LENTICEL_TEST_REDIS` names. Every test has its own names.

#![cfg(test)]

use std::net::{SocketAddr, TcpListener};
use std::time::Duration;

use lenticel_core::{
    CursorAdvance, Draft, Generation, InputPos, MemoryPlot, OpenedTurn, PlotError, PlotStore as _,
    TurnCommit, TurnOrigin, TurnTrigger,
};
use lenticel_redis::RedisPort;
use redis::{
    Client, Commands as _, Connection, ErrorKind, PushKind, Script, ServerErrorKind, Value, cmd,
    pipe,
};

struct Bench {
    plot: RedisPort<MemoryPlot>,
    port: SocketAddr,
    generation: Generation,
    pos: InputPos,
    /// Start of the names of all keys.
    name: String,
}

fn server() -> String {
    std::env::var("LENTICEL_TEST_REDIS").expect("LENTICEL_TEST_REDIS names a server")
}

fn port(plot: MemoryPlot, name: &str) -> (RedisPort<MemoryPlot>, SocketAddr) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("listen");
    let port = listener.local_addr().expect("address");
    let plot = RedisPort::new(plot, name, &server(), listener).expect("port");
    (plot, port)
}

impl Bench {
    fn new() -> Self {
        let name = format!("test-{:016x}", fastrand::u64(..));
        let (plot, address) = port(MemoryPlot::new(), &name);
        let mut bench = Self {
            plot,
            port: address,
            generation: Generation::INITIAL,
            pos: InputPos::ZERO,
            name,
        };
        bench.claim();
        bench
    }

    /// Starts over, as after a crash.
    fn claim(&mut self) {
        let snapshot = self.plot.claim().expect("claim");
        self.generation = snapshot.generation();
        self.pos = snapshot.input_pos();
    }

    fn open(&mut self, event: &str) -> OpenedTurn {
        let trigger = TurnTrigger::Internal(event.into());
        self.plot
            .open_turn(self.generation, self.pos, trigger)
            .expect("open turn")
    }

    fn commit(&mut self, opened: &OpenedTurn) {
        let next = InputPos::new(opened.turn().get());
        let step = CursorAdvance::try_new(self.pos, next).expect("step");
        let draft = Draft::new();
        let turn = opened.turn();
        let commit = TurnCommit::new(self.generation, turn, step, TurnOrigin::Internal, &draft);
        self.plot.commit_turn(&commit).expect("commit");
        self.pos = next;
    }

    /// A connection of the program.
    fn connect(&self) -> Connection {
        connect(&format!("redis://any:any@{}/", self.port))
    }

    /// A connection beside the port.
    fn direct() -> Connection {
        connect(&server())
    }

    fn key(&self, name: &str) -> String {
        format!("{}:{name}", self.name)
    }
}

impl Drop for Bench {
    fn drop(&mut self) {
        let mut direct = Self::direct();
        let keys: Vec<String> = direct.keys(format!("*{}*", self.name)).unwrap_or_default();
        if !keys.is_empty() {
            let _deleted: Result<(), _> = direct.del(keys);
        }
    }
}

fn connect(address: &str) -> Connection {
    let connection = Client::open(address)
        .expect("address")
        .get_connection_with_timeout(Duration::from_secs(5))
        .expect("connect");
    connection
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("timeout");
    connection
}

#[test]
fn a_turn_that_runs_again_gets_the_same_replies() {
    let mut bench = Bench::new();
    let (counter, flag, list) = (bench.key("n"), bench.key("flag"), bench.key("list"));
    let run = |program: &mut Connection| -> (Option<String>, i64, i64, i64, Value) {
        let cooling = program.get(&flag).expect("get");
        let () = program.set(&flag, "cooling").expect("set");
        let first = program.incr(&counter, 1).expect("incr");
        let second = program.incr(&counter, 1).expect("incr");
        let length = program.rpush(&list, "x").expect("push");
        let wrong: Result<i64, _> = program.incr(&list, 1);
        assert_eq!(wrong.expect_err("a list").code(), Some("WRONGTYPE"));
        let all = cmd("LRANGE").arg(&list).arg(0).arg(-1).query(program);
        (cooling, first, second, length, all.expect("range"))
    };

    let _opened = bench.open("event");
    let before = run(&mut bench.connect());
    assert_eq!((&before.0, before.1, before.2, before.3), (&None, 1, 2, 1));

    bench.claim();
    let opened = bench.open("event");
    assert_eq!(opened.attempts(), 2);
    assert_eq!(run(&mut bench.connect()), before);
    // A command that the first attempt did not come to is carried out.
    let third: i64 = bench.connect().incr(&counter, 1).expect("incr");
    assert_eq!(third, 3);
    bench.commit(&opened);

    let _next = bench.open("next event");
    let after = run(&mut bench.connect());
    assert_eq!(after.0.as_deref(), Some("cooling"));
    assert_eq!((after.1, after.2, after.3), (4, 5, 2));
}

#[test]
fn another_event_at_the_same_position_starts_afresh() {
    let mut bench = Bench::new();
    let counter = bench.key("n");
    let _opened = bench.open("a timer that fired");
    let first: i64 = bench.connect().incr(&counter, 1).expect("incr");
    bench.claim();
    let _again = bench.open("another timer");
    let second: i64 = bench.connect().incr(&counter, 1).expect("incr");
    assert_eq!((first, second), (1, 2));
}

#[test]
fn the_current_time_does_not_make_another_command() {
    let mut bench = Bench::new();
    let log = bench.key("log");
    let add = |mut program: Connection| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("time")
            .as_millis();
        let now = u64::try_from(now).expect("time");
        let () = program.zadd(&log, now, now).expect("add");
    };
    let _opened = bench.open("event");
    add(bench.connect());
    std::thread::sleep(Duration::from_millis(5));
    bench.claim();
    let _again = bench.open("event");
    add(bench.connect());
    let entries: u64 = Bench::direct().zcard(&log).expect("count");
    assert_eq!(entries, 1);
}

#[test]
fn commands_outside_of_a_turn_are_carried_out_each_time() {
    let mut bench = Bench::new();
    let counter = bench.key("n");
    let one: i64 = bench.connect().incr(&counter, 1).expect("incr");
    bench.claim();
    let two: i64 = bench.connect().incr(&counter, 1).expect("incr");
    assert_eq!((one, two), (1, 2));
}

#[test]
fn pipelines_and_transactions_are_recorded() {
    let mut bench = Bench::new();
    let (a, b) = (bench.key("a"), bench.key("b"));
    let run = |program: &mut Connection| {
        let piped: (i64, Option<String>, i64) = pipe()
            .incr(&a, 1)
            .get(&b)
            .incr(&a, 1)
            .query(program)
            .expect("pipeline");
        let together: (i64, i64) = pipe()
            .atomic()
            .incr(&a, 10)
            .cmd("SET")
            .arg(&b)
            .arg("value")
            .ignore()
            .incr(&a, 10)
            .query(program)
            .expect("transaction");
        (piped, together)
    };
    let _opened = bench.open("event");
    let before = run(&mut bench.connect());
    assert_eq!(before, ((1, None, 2), (12, 22)));
    bench.claim();
    let _again = bench.open("event");
    assert_eq!(run(&mut bench.connect()), before);
    let now: i64 = Bench::direct().get(&a).expect("get");
    assert_eq!(now, 22);
}

#[test]
fn a_watched_key_that_changed_stops_the_transaction() {
    let mut bench = Bench::new();
    let key = bench.key("n");
    let _opened = bench.open("event");
    let mut program = bench.connect();
    for (others, expected) in [(true, None), (false, Some((6, 7)))] {
        let () = cmd("WATCH").arg(&key).query(&mut program).expect("watch");
        if others {
            let () = Bench::direct().set(&key, 5).expect("set");
        }
        let done: Option<(i64, i64)> = pipe()
            .atomic()
            .incr(&key, 1)
            .incr(&key, 1)
            .query(&mut program)
            .expect("transaction");
        assert_eq!(done, expected);
    }
}

#[test]
fn a_transaction_that_is_given_up_does_nothing() {
    let bench = Bench::new();
    let key = bench.key("n");
    let mut program = bench.connect();
    let replies: Vec<Value> = ["WATCH", "MULTI", "INCR", "DISCARD", "GET"]
        .into_iter()
        .map(|name| {
            let mut command = cmd(name);
            if !matches!(name, "MULTI" | "DISCARD") {
                let _command = command.arg(&key);
            }
            command.query(&mut program).expect(name)
        })
        .collect();
    let queued = Value::SimpleString("QUEUED".to_owned());
    assert_eq!(
        replies,
        [Value::Okay, Value::Okay, queued, Value::Okay, Value::Nil]
    );

    let () = cmd("MULTI").query(&mut program).expect("multi");
    let refused: Result<(), _> = cmd("SELECT").arg(1).query(&mut program);
    assert!(refused.is_err(), "SELECT in a transaction");
    let aborted: Result<(), _> = cmd("EXEC").query(&mut program);
    assert_eq!(
        aborted.expect_err("aborted").kind(),
        ErrorKind::Server(ServerErrorKind::ExecAbort)
    );
}

#[test]
fn scripts_of_the_program_are_recorded() {
    let mut bench = Bench::new();
    let key = bench.key("n");
    // The client sends the digest first, and the source only if that is unknown.
    let script = Script::new(
        "local n = redis.call('INCRBY', KEYS[1], ARGV[1])
         if n > 5 then return redis.error_reply('LIMIT too many') end
         return {n, #KEYS, #ARGV, false} -- a comment at the end",
    );
    let run = |program: &mut Connection| -> Vec<Result<Value, Option<String>>> {
        (0..3)
            .map(|_| {
                script
                    .key(&key)
                    .arg(2)
                    .arg("unused")
                    .invoke(program)
                    .map_err(|error| error.code().map(ToOwned::to_owned))
            })
            .collect()
    };
    let _opened = bench.open("event");
    let before = run(&mut bench.connect());
    let number = Value::Int;
    let array = |n| Value::Array(vec![number(n), number(1), number(2), Value::Nil]);
    assert_eq!(
        before,
        [Ok(array(2)), Ok(array(4)), Err(Some("LIMIT".to_owned()))]
    );
    bench.claim();
    let _again = bench.open("event");
    assert_eq!(run(&mut bench.connect()), before);
    let failing = Script::new("return redis.call('LPUSH', KEYS[1], 'x')");
    let failed: Result<Value, _> = failing.key(&key).invoke(&mut bench.connect());
    assert_eq!(failed.expect_err("wrong type").code(), Some("WRONGTYPE"));
}

#[test]
fn a_connection_keeps_its_database() {
    let mut bench = Bench::new();
    let key = bench.key("db");
    let _opened = bench.open("event");
    let mut one = bench.connect();
    let () = cmd("SELECT").arg(1).query(&mut one).expect("select");
    let () = one.set(&key, "in 1").expect("set");
    let here: Option<String> = one.get(&key).expect("get");
    let there: Option<String> = bench.connect().get(&key).expect("get");
    let () = one.del(&key).expect("delete");
    assert_eq!((here.as_deref(), there), (Some("in 1"), None));
}

#[test]
fn messages_arrive() {
    let mut bench = Bench::new();
    let channel = bench.key("channel");
    let mut listener = bench.connect();
    let mut listening = listener.as_pubsub();
    listening.subscribe(&channel).expect("subscribe");
    let _opened = bench.open("event");
    for attempt in ["first", "second"] {
        let heard: i64 = bench.connect().publish(&channel, attempt).expect("publish");
        assert_eq!(heard, 1);
        let message = listening.get_message().expect("message");
        assert_eq!(message.get_payload::<String>().expect("text"), attempt);
    }
}

#[test]
fn a_runner_that_lost_the_plot_changes_nothing() {
    let mut bench = Bench::new();
    let key = bench.key("n");
    let _opened = bench.open("event");
    let mut zombie = bench.connect();
    let () = zombie.set(&key, 1).expect("set");

    let mut newer = MemoryPlot::new();
    let _first = newer.claim().expect("claim");
    let (mut taker, address) = port(newer, &bench.name);
    let _snapshot = taker.claim().expect("claim");
    let refused: Result<(), _> = zombie.set(&key, 2);
    assert!(refused.is_err(), "the former owner writes");
    let mut program = connect(&format!("redis://{address}/"));
    let now: i64 = program.get(&key).expect("get");
    assert_eq!(now, 1);

    // A Plot that is behind what the server knows cannot be served.
    let (mut old, _) = port(MemoryPlot::new(), &bench.name);
    assert!(matches!(old.claim(), Err(PlotError::Backend(_))));
}

/// Replies of commands that differ between the versions of the protocol, in `version`.
fn typed_replies(address: &str, version: &str, prefix: &str) -> Vec<Value> {
    let mut program = connect(&format!("{address}/?protocol={version}"));
    let (hash, set) = (format!("{prefix}:h"), format!("{prefix}:s"));
    let (sorted, stream) = (format!("{prefix}:z"), format!("{prefix}:x"));
    [
        vec!["HSET", &hash, "field", "1.5"],
        vec!["HGETALL", &hash],
        vec!["HMGET", &hash, "none", "field", "none", "field"],
        vec!["SADD", &set, "member"],
        vec!["SMEMBERS", &set],
        vec!["ZADD", &sorted, "1.5", "a", "inf", "b"],
        vec!["ZADD", &sorted, "INCR", "1", "a"],
        vec!["ZSCORE", &sorted, "a"],
        vec!["ZSCORE", &sorted, "none"],
        vec!["ZMSCORE", &sorted, "none", "a", "none", "b"],
        vec!["ZRANGE", &sorted, "0", "-1", "WITHSCORES"],
        vec!["ZRANGE", &sorted, "0", "-1"],
        vec!["ZPOPMIN", &sorted],
        vec!["XADD", &stream, "1-1", "field", "value"],
        vec!["XREAD", "STREAMS", &stream, "0"],
        vec!["XRANGE", &stream, "-", "+"],
        vec!["XREAD", "STREAMS", &stream, "1-1"],
        vec!["GET", "none"],
        vec![
            "EVAL",
            "return {redis.call('HGETALL', KEYS[1]), false, 1}",
            "1",
            &hash,
        ],
        vec!["DEL", &hash, &set, &sorted, &stream],
    ]
    .into_iter()
    .map(|words| {
        let mut command = redis::Cmd::new();
        let _command = command.arg(&words);
        command.query(&mut program).expect("reply")
    })
    .collect()
}

#[test]
fn replies_have_the_types_of_the_version() {
    let mut bench = Bench::new();
    let prefix = bench.key("typed");
    for version in ["resp2", "resp3"] {
        let expected = typed_replies(&server(), version, &prefix);
        for _ in 0..2 {
            bench.claim();
            let _opened = bench.open(version);
            let port = format!("redis://{}", bench.port);
            assert_eq!(
                typed_replies(&port, version, &prefix),
                expected,
                "{version}"
            );
        }
    }
}

#[test]
fn messages_and_replies_share_a_connection() {
    let bench = Bench::new();
    let channel = bench.key("channel");
    let (send, messages) = std::sync::mpsc::channel();
    let mut program = connect(&format!("redis://{}/?protocol=resp3", bench.port));
    program.set_push_sender(send);
    let () = program.subscribe_resp3(&channel).expect("subscribe");
    let heard: i64 = program.publish(&channel, "text").expect("publish");
    let () = program.set(bench.key("a"), 1).expect("set");
    assert_eq!(heard, 1);
    let kinds: Vec<_> = messages.try_iter().map(|push| push.kind).collect();
    assert_eq!(kinds, [PushKind::Subscribe, PushKind::Message]);
}

#[test]
fn large_values_pass() {
    let mut bench = Bench::new();
    let key = bench.key("large");
    let large = vec![b'\r'; 3_000_000];
    let _opened = bench.open("event");
    for _ in 0..2 {
        let mut program = bench.connect();
        let () = program.set(&key, &large).expect("set");
        let back: Vec<u8> = program.get(&key).expect("get");
        assert!(back == large, "another value");
        bench.claim();
        let _again = bench.open("event");
    }
}

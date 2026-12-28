//! Runs a small Node.js program under the runner that takes jobs with a server of its own.

#![cfg(test)]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lenticel_core::{InputPos, Job, JobEnd, JobId, JobState, Jobs as _, MemoryPlot};
use lenticel_http::{Destination, JobReply, JobRequest};
use lenticel_runner::{Hooks, Program, Quiet, Telegram, Worker, run};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

const LIMIT: Duration = Duration::from_secs(60);

#[derive(Debug, Default)]
struct State {
    /// The updates of the bot that were not confirmed, with their ids.
    updates: Vec<(u64, String)>,
    /// What the program passed on: the name and the id that it drew.
    said: Vec<(String, String)>,
}

/// A Telegram and a service that the program uses, both at one address.
#[derive(Debug, Clone)]
struct Outside {
    url: String,
    state: Arc<Mutex<State>>,
}

impl Outside {
    async fn start(updates: &[&str]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let outside = Self {
            url: format!("http://{}", listener.local_addr().expect("address")),
            state: Arc::default(),
        };
        let updates = updates.iter().map(|text| (*text).to_owned());
        outside.with(|state| state.updates.extend((10..).zip(updates)));
        let serving = outside.clone();
        drop(tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(tokio::spawn(serving.clone().connection(stream)));
            }
        }));
        outside
    }

    fn with<T>(&self, use_state: impl FnOnce(&mut State) -> T) -> T {
        use_state(&mut self.state.lock().expect("lock"))
    }

    /// The names that the program passed on, in their order.
    fn said(&self) -> Vec<String> {
        self.with(|state| state.said.iter().map(|(name, _)| name.clone()).collect())
    }

    async fn connection(self, mut stream: TcpStream) {
        while let Some((path, body)) = request(&mut stream).await {
            let answer = self.answer(&path, &body).await.to_string();
            let length = answer.len();
            let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {length}\r\n\r\n");
            if stream.write_all((head + &answer).as_bytes()).await.is_err() {
                return;
            }
        }
    }

    async fn answer(&self, path: &str, body: &Value) -> Value {
        if path == "/say" {
            let text = |name: &str| body[name].as_str().expect("text").to_owned();
            self.with(|state| state.said.push((text("name"), text("id"))));
            return json!({});
        }
        assert_eq!(path, "/bot42:real/getUpdates");
        let offset = body["offset"].as_u64().unwrap_or(0);
        let updates = self.with(|state| {
            state.updates.retain(|(id, _)| *id >= offset);
            state.updates.clone()
        });
        if updates.is_empty() {
            sleep(Duration::from_millis(50)).await;
        }
        let update = |(id, text)| json!({ "update_id": id, "message": { "text": text } });
        let updates: Vec<_> = updates.into_iter().map(update).collect();
        json!({ "ok": true, "result": updates })
    }
}

/// The path and the body of the next request.
async fn request(stream: &mut TcpStream) -> Option<(String, Value)> {
    let mut text = String::new();
    loop {
        if let Some((head, body)) = text.split_once("\r\n\r\n")
            && let Ok(body) = serde_json::from_str(body)
        {
            let path = head.split(' ').nth(1).expect("path");
            return Some((path.to_owned(), body));
        }
        let mut buffer = [0; 4096];
        let read = stream
            .read(&mut buffer)
            .await
            .ok()
            .filter(|read| *read > 0)?;
        text.push_str(std::str::from_utf8(&buffer[..read]).expect("text"));
    }
}

fn program(marks: &TempDir) -> Program {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    Program::new("node")
        .arg(here.join("tests/clerk.mjs"))
        .env("MARKS", marks.path())
}

fn hooked(program: Program, marks: &TempDir) -> Program {
    let hooks = Hooks::unpack(&marks.path().join("hooks")).expect("hooks");
    program.hooked(&hooks).expect("hooked")
}

fn at(outside: &Outside) -> Destination {
    Destination::new(&outside.url).expect("destination")
}

fn leave(plot: &mut MemoryPlot, texts: &[&str]) {
    for text in texts {
        let request = JobRequest::new("POST", "/work?now", (*text).to_owned()).expect("request");
        let job = Job::new(JobId::new(text.as_bytes().to_vec()), request.encode());
        assert_eq!(plot.leave_job(&job), Ok(JobState::Waiting), "{text}");
    }
}

/// Runs `worker` until `count` names were passed on, and a little longer.
async fn run_until(plot: &mut MemoryPlot, worker: &Worker, outside: &Outside, count: usize) {
    let waiting = async {
        while outside.with(|state| state.said.len() < count || !state.updates.is_empty()) {
            sleep(Duration::from_millis(10)).await;
        }
        sleep(Duration::from_millis(500)).await;
    };
    tokio::select! {
        stopped = run(plot, worker) => panic!("stopped: {stopped:?}"),
        done = timeout(LIMIT, waiting) => done.expect("in time"),
    }
}

/// The reply that the job `text` ended with.
fn reply(plot: &mut MemoryPlot, text: &str) -> JobReply {
    match plot.job(&JobId::new(text.as_bytes().to_vec())) {
        Ok(Some(JobState::Ended(JobEnd::Reply(bytes)))) => {
            JobReply::decode(&bytes).expect("a reply")
        }
        other => panic!("{text}: {other:?}"),
    }
}

#[tokio::test]
async fn a_program_that_keeps_dying_does_each_job_once() {
    let outside = Outside::start(&[]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = Worker::new(hooked(program(&marks), &marks), Quiet::new("secret"))
        .with_service("api.example.com", at(&outside))
        .max_attempts(3);
    let mut plot = MemoryPlot::new();
    let told = JobId::new(b"no request".to_vec());
    let _waiting = plot.leave_job(&Job::new(told, b"?".to_vec()));
    let texts = ["say a", "die-before b", "die-after c", "say a again"];
    leave(&mut plot, &texts);
    leave(&mut plot, &["die-always d", "say e"]);
    run_until(&mut plot, &worker, &outside, 6).await;

    assert_eq!(outside.said(), ["a", "b", "c", "a", "d", "e"], "once each");
    let ids = outside.with(|state| state.said.clone());
    for (text, (name, id)) in texts.iter().zip(&ids) {
        let reply = reply(&mut plot, text);
        assert_eq!(reply.response().status(), 200, "{text}");
        let headers = reply.response().headers();
        assert!(headers.contains(&("x-path".to_owned(), b"/work?now".to_vec())));
        let body = String::from_utf8_lossy(reply.response().body()).into_owned();
        assert_eq!(body, format!("did {name} as {id}"), "the first reply");
    }
    assert_ne!(ids.first(), ids.get(3), "two jobs draw their own values");
    let given_up = plot.job(&JobId::new(b"die-always d".to_vec()));
    assert_eq!(given_up, Ok(Some(JobState::Ended(JobEnd::GivenUp))));
    assert_eq!(reply(&mut plot, "no request").response().status(), 400);
    assert_eq!(plot.committed_pos(), InputPos::new(7), "one turn per job");
}

#[tokio::test]
async fn jobs_and_events_take_turns() {
    let outside = Outside::start(&["say 1", "die-after 2", "die-before 3", "say 4"]).await;
    let marks = tempfile::tempdir().expect("directory");
    let program = hooked(program(&marks).env("TELEGRAM", "yes"), &marks);
    let bot = Telegram::new("42:real").at(&outside.url);
    let worker = Worker::new(program, bot)
        .with_jobs()
        .with_service("api.example.com", at(&outside));
    let mut plot = MemoryPlot::new();
    leave(
        &mut plot,
        &["die-after a", "say b", "die-before c", "say d"],
    );
    run_until(&mut plot, &worker, &outside, 8).await;

    let said = outside.said();
    let (jobs, events): (Vec<_>, Vec<_>) = said
        .iter()
        .map(String::as_str)
        .partition(|name| name.starts_with(char::is_alphabetic));
    assert_eq!(jobs, ["a", "b", "c", "d"], "once each");
    assert_eq!(events, ["1", "2", "3", "4"], "once each");
    let last_job = said.iter().position(|name| name == "d");
    assert!(
        last_job > Some(4),
        "none waits for all of the others: {said:?}"
    );
    assert_eq!(plot.committed_pos(), InputPos::new(8), "one turn each");
}

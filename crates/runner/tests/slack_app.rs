//! Runs a small Node.js app under the runner, against a scripted Slack on this machine.

#![cfg(test)]

use std::collections::{BTreeMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use lenticel_core::{InputPos, MemoryPlot};
use lenticel_runner::{Hooks, Program, Slack, Stopped, Worker, run};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

const LIMIT: Duration = Duration::from_secs(60);

#[derive(Debug, Default)]
struct State {
    /// Frames for the next connections, in order.
    frames: VecDeque<Value>,
    /// The replies to envelopes, by their id.
    replies: BTreeMap<String, Vec<Value>>,
    /// The messages of the app.
    received: Vec<String>,
    connections: u32,
    open: u32,
}

/// A Slack that sends each frame once, to whichever connection is there.
#[derive(Debug, Clone)]
struct Service {
    url: String,
    state: Arc<Mutex<State>>,
}

impl Service {
    async fn start(frames: impl IntoIterator<Item = Value>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let service = Self {
            url: format!("http://{}", listener.local_addr().expect("address")),
            state: Arc::default(),
        };
        service.with(|state| state.frames.extend(frames));
        let serving = service.clone();
        drop(tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(tokio::spawn(serving.clone().connection(stream)));
            }
        }));
        service
    }

    fn with<T>(&self, use_state: impl FnOnce(&mut State) -> T) -> T {
        use_state(&mut self.state.lock().expect("lock"))
    }

    async fn connection(self, stream: TcpStream) {
        let mut start = [0; 4];
        if stream.peek(&mut start).await.is_ok_and(|read| read == 0) {
            return;
        }
        if &start == b"GET " {
            self.with(|state| state.open = state.open.saturating_add(1));
            self.events(stream).await;
            self.with(|state| state.open = state.open.saturating_sub(1));
        } else {
            self.request(stream).await;
        }
    }

    async fn events(&self, stream: TcpStream) {
        let mut socket = accept_async(stream).await.expect("handshake");
        self.with(|state| state.connections = state.connections.saturating_add(1));
        let hello = Message::text(r#"{"type":"hello"}"#);
        socket.send(hello).await.expect("hello");
        loop {
            tokio::select! {
                frame = socket.next() => match frame {
                    Some(Ok(Message::Text(text))) => self.replied(&text),
                    Some(Ok(_)) => {}
                    Some(Err(_)) | None => return,
                },
                () = sleep(Duration::from_millis(10)) => {
                    let Some(frame) = self.with(|state| state.frames.pop_front()) else {
                        continue;
                    };
                    let is_last = frame["reason"] == "refresh_requested";
                    if socket.send(Message::text(frame.to_string())).await.is_err() || is_last {
                        return;
                    }
                }
            }
        }
    }

    fn replied(&self, text: &str) {
        let reply: Value = serde_json::from_str(text).expect("JSON");
        let id = reply["envelope_id"].as_str().expect("id").to_owned();
        self.with(|state| state.replies.entry(id).or_default().push(reply));
    }

    async fn request(&self, mut stream: TcpStream) {
        let mut text = String::new();
        while !text.contains("\r\n\r\n") || (text.contains("postMessage") && !text.ends_with('}')) {
            let mut buffer = [0; 4096];
            let read = stream.read(&mut buffer).await.expect("read");
            assert_ne!(read, 0, "cut off after {text:?}");
            text.push_str(std::str::from_utf8(&buffer[..read]).expect("text"));
        }
        let (head, body) = text.split_once("\r\n\r\n").expect("head");
        let answer = if head.starts_with("POST /api/apps.connections.open ") {
            if head.contains("authorization: Bearer xapp-real") {
                json!({ "ok": true, "url": self.url.replace("http", "ws") })
            } else {
                json!({ "ok": false, "error": "invalid_auth" })
            }
        } else {
            assert!(head.contains("authorization: Bearer xoxb-real"), "{head}");
            let message: Value = serde_json::from_str(body).expect("JSON");
            let message = message["text"].as_str().expect("text").to_owned();
            self.with(|state| state.received.push(message));
            json!({ "ok": true })
        };
        let answer = answer.to_string();
        let length = answer.len();
        let status =
            format!("HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: {length}\r\n\r\n");
        let sent = stream.write_all((status + &answer).as_bytes()).await;
        sent.expect("answer");
    }
}

/// The event `name`, in the envelope `id`.
fn event(id: &str, name: &str, text: &str) -> Value {
    json!({
        "type": "events_api", "envelope_id": id, "accepts_response_payload": false,
        "payload": { "event_id": name, "event": { "type": "message", "text": text } },
    })
}

fn command(id: &str, command: &str, text: &str) -> Value {
    json!({
        "type": "slash_commands", "envelope_id": id, "accepts_response_payload": true,
        "payload": { "command": command, "text": text },
    })
}

fn worker(service: &Service, marks: &TempDir, app_token: &str) -> Worker {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let hooks = Hooks::unpack(&marks.path().join("hooks")).expect("hooks");
    let program = Program::new("node")
        .arg(here.join("tests/app.mjs"))
        .env("MARKS", marks.path())
        .hooked(&hooks)
        .expect("hooked");
    Worker::new(program, Slack::new(app_token, "xoxb-real").at(&service.url))
}

/// Runs the app until `is_done`, and a little longer.
async fn run_until(
    plot: &mut MemoryPlot,
    service: &Service,
    marks: &TempDir,
    is_done: impl Fn(&State) -> bool + Send + Sync,
) {
    let worker = worker(service, marks, "xapp-real");
    let waiting = async {
        while !service.with(|state| is_done(state)) {
            sleep(Duration::from_millis(10)).await;
        }
        sleep(Duration::from_millis(300)).await;
    };
    tokio::select! {
        stopped = run(plot, &worker) => panic!("stopped: {stopped:?}"),
        done = timeout(LIMIT, waiting) => done.expect("in time"),
    }
}

#[tokio::test]
async fn an_app_that_keeps_dying_answers_everything_once() {
    let service = Service::start([
        event("1", "Ev1", "say a"),
        event("2", "Ev2", "die-before b"),
        event("3", "Ev1", "say a"),
        event("4", "Ev3", "die-after c"),
        event("5", "Ev3", "die-after c"),
        json!({ "type": "disconnect", "reason": "refresh_requested" }),
        event("6", "Ev4", "say d"),
    ])
    .await;
    let marks = tempfile::tempdir().expect("directory");
    let mut plot = MemoryPlot::new();
    run_until(&mut plot, &service, &marks, |state| {
        state.received.len() == 4
    })
    .await;
    assert_eq!(plot.committed_pos(), InputPos::new(4), "one turn per event");

    // An event that goes to a dead connection is lost here. The real Slack sends it again.
    while service.with(|state| state.open) > 0 {
        sleep(Duration::from_millis(10)).await;
    }
    // Another runner takes over, and Slack did not hear that the last one arrived.
    service.with(|state| {
        state.frames.push_back(event("7", "Ev4", "say d"));
        state.frames.push_back(event("8", "Ev5", "say e"));
    });
    run_until(&mut plot, &service, &marks, |state| {
        state.received.len() == 5
    })
    .await;
    service.with(|state| {
        assert_eq!(state.received, ["a", "b", "c", "d", "e"], "once each");
        assert_eq!(state.connections, 3, "the app's deaths do not break it");
        for id in 1..=8 {
            let id = id.to_string();
            let receipt = json!({ "envelope_id": &id });
            assert_eq!(state.replies.get(&id), Some(&vec![receipt]), "one receipt");
        }
    });
}

#[tokio::test]
async fn a_command_is_answered_by_the_app_or_only_received() {
    let service = Service::start([command("1", "/ask", "x"), command("2", "/ignore", "")]).await;
    let marks = tempfile::tempdir().expect("directory");
    let mut plot = MemoryPlot::new();
    run_until(&mut plot, &service, &marks, |state| {
        state.replies.len() == 2
    })
    .await;
    service.with(|state| {
        let answer = json!({ "envelope_id": "1", "payload": { "text": "x" } });
        assert_eq!(state.replies.get("1"), Some(&vec![answer]));
        let receipt = json!({ "envelope_id": "2" });
        assert_eq!(state.replies.get("2"), Some(&vec![receipt]));
    });
}

#[tokio::test]
async fn a_refused_app_stops_the_runner() {
    let service = Service::start([]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&service, &marks, "xapp-wrong");
    let stopped = timeout(LIMIT, run(&mut MemoryPlot::new(), &worker)).await;
    let refused = Stopped::Refused("Slack says invalid_auth".to_owned());
    assert_eq!(stopped, Ok(refused));
}

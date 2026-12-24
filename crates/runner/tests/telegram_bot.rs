//! Runs a small Node.js bot under the runner, against a scripted Telegram on this machine.

#![cfg(test)]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use lenticel_core::{InputPos, MemoryPlot};
use lenticel_runner::{Hooks, Program, Stopped, Telegram, Worker, run};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

const LIMIT: Duration = Duration::from_secs(60);

#[derive(Debug, Default)]
struct State {
    /// The updates that were not confirmed, with their ids.
    updates: Vec<(u64, String)>,
    /// What each question for updates had.
    asked: Vec<Value>,
    /// Whether another address gets the updates.
    webhook: Option<String>,
    /// The messages of the bot.
    received: Vec<String>,
}

/// A Telegram that keeps an update until a later one is asked for.
#[derive(Debug, Clone)]
struct Service {
    url: String,
    state: Arc<Mutex<State>>,
}

impl Service {
    async fn start(texts: &[&str]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let service = Self {
            url: format!("http://{}", listener.local_addr().expect("address")),
            state: Arc::default(),
        };
        service.write(10, texts);
        let serving = service.clone();
        drop(tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                drop(tokio::spawn(serving.clone().connection(stream)));
            }
        }));
        service
    }

    /// Someone writes `texts`, the first in the update `id`.
    fn write(&self, id: u64, texts: &[&str]) {
        let texts = texts.iter().map(|text| (*text).to_owned());
        self.with(|state| state.updates.extend((id..).zip(texts)));
    }

    fn with<T>(&self, use_state: impl FnOnce(&mut State) -> T) -> T {
        use_state(&mut self.state.lock().expect("lock"))
    }

    async fn connection(self, mut stream: TcpStream) {
        while let Some((path, body)) = request(&mut stream).await {
            let answer = self.answer(&path, &body).await;
            let (code, answer) = (
                answer["error_code"].as_u64().unwrap_or(200),
                answer.to_string(),
            );
            let length = answer.len();
            let head = format!("HTTP/1.1 {code} Status\r\ncontent-length: {length}\r\n\r\n");
            if stream.write_all((head + &answer).as_bytes()).await.is_err() {
                return;
            }
        }
    }

    async fn answer(&self, path: &str, body: &Value) -> Value {
        let Some(method) = path.strip_prefix("/bot42:real/") else {
            return json!({ "ok": false, "error_code": 401, "description": "Unauthorized" });
        };
        match method {
            "getUpdates" => self.updates(body).await,
            "deleteWebhook" => {
                self.with(|state| state.webhook = None);
                json!({ "ok": true, "result": true })
            }
            "sendMessage" => {
                let text = body["text"].as_str().expect("text").to_owned();
                self.with(|state| state.received.push(text));
                json!({ "ok": true, "result": {} })
            }
            other => panic!("unexpected: {other}"),
        }
    }

    async fn updates(&self, body: &Value) -> Value {
        let result = self.with(|state| {
            state.asked.push(body.clone());
            if state.webhook.is_some() {
                let why = "Conflict: can't use getUpdates method while webhook is active";
                return Err(json!({ "ok": false, "error_code": 409, "description": why }));
            }
            let offset = body["offset"].as_u64().unwrap_or(0);
            state.updates.retain(|(id, _)| *id >= offset);
            Ok(state.updates.clone())
        });
        match result {
            Err(conflict) => conflict,
            Ok(updates) => {
                if updates.is_empty() {
                    sleep(Duration::from_millis(50)).await;
                }
                let updates: Vec<_> = updates
                    .into_iter()
                    .map(|(id, text)| json!({ "update_id": id, "message": { "text": text } }))
                    .collect();
                json!({ "ok": true, "result": updates })
            }
        }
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

fn worker(service: &Service, marks: &TempDir, token: &str) -> Worker {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let hooks = Hooks::unpack(&marks.path().join("hooks")).expect("hooks");
    let program = Program::new("node")
        .arg(here.join("tests/poller.mjs"))
        .env("MARKS", marks.path())
        .hooked(&hooks)
        .expect("hooked");
    Worker::new(program, Telegram::new(token).at(&service.url))
}

/// Runs the bot until it sent `count` messages and Telegram has no updates left.
async fn run_until(plot: &mut MemoryPlot, service: &Service, marks: &TempDir, count: usize) {
    let worker = worker(service, marks, "42:real");
    let waiting = async {
        while !service.with(|state| state.received.len() >= count && state.updates.is_empty()) {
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
async fn a_bot_that_keeps_dying_answers_everything_once() {
    let service =
        Service::start(&["say a", "die-before b", "lose c", "die-after d", "say e"]).await;
    service.with(|state| state.webhook = Some("https://example.com".to_owned()));
    let marks = tempfile::tempdir().expect("directory");
    let mut plot = MemoryPlot::new();
    run_until(&mut plot, &service, &marks, 5).await;
    assert_eq!(
        plot.committed_pos(),
        InputPos::new(5),
        "one turn per update"
    );

    // Another runner takes over, and Telegram did not hear that the last one arrived.
    service.write(14, &["say e", "say f"]);
    run_until(&mut plot, &service, &marks, 6).await;
    service.with(|state| {
        assert_eq!(state.received, ["a", "b", "c", "d", "e", "f"], "once each");
        let first = state.asked.first().expect("asked");
        assert_eq!(first["allowed_updates"], json!(["message"]));
        assert_eq!(first["offset"], Value::Null, "nothing is known yet");
        let last = state.asked.last().expect("asked");
        assert_eq!(last["offset"], json!(16), "after the last one");
    });
}

#[tokio::test]
async fn a_refused_bot_stops_the_runner() {
    let service = Service::start(&[]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&service, &marks, "42:wrong");
    let stopped = timeout(LIMIT, run(&mut MemoryPlot::new(), &worker)).await;
    let refused = Stopped::Refused("Telegram says Unauthorized".to_owned());
    assert_eq!(stopped, Ok(refused));
}

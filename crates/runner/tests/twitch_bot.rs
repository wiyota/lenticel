//! Runs a small Node.js bot under the runner, against a scripted Twitch on this machine.

#![cfg(test)]

use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use lenticel_core::{InputPos, MemoryPlot};
use lenticel_runner::{Hooks, Program, Stopped, Twitch, TwitchCredentials, Worker, run};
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
    /// What someone will write, in order, once the bot is subscribed.
    texts: Vec<String>,
    subscribed: u32,
    connections: u32,
    /// The messages of the bot.
    received: Vec<String>,
}

/// A Twitch that sends each event once.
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
        let texts = texts.iter().map(|text| (*text).to_owned());
        service.with(|state| state.texts.extend(texts));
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
        match stream.peek(&mut start).await {
            Ok(4) if &start == b"GET " => self.events(stream).await,
            Ok(4) => self.request(stream).await,
            // Someone only tried whether there is a way.
            _ => {}
        }
    }

    /// Sends every event at once, as soon as there is a subscription.
    async fn events(&self, stream: TcpStream) {
        let mut socket = accept_async(stream).await.expect("handshake");
        self.with(|state| state.connections = state.connections.saturating_add(1));
        let session = json!({ "id": "real", "keepalive_timeout_seconds": 60 });
        let welcome = frame("session_welcome", &json!({ "session": session }));
        socket.send(welcome).await.expect("welcome");
        while self.with(|state| state.subscribed) == 0 {
            sleep(Duration::from_millis(10)).await;
        }
        for (number, text) in self.with(|state| state.texts.clone()).iter().enumerate() {
            let event = json!({ "message_id": format!("m{number}"), "message": { "text": text } });
            let payload = json!({ "subscription": { "id": "s1" }, "event": event });
            let sent = socket.send(frame("notification", &payload)).await;
            sent.expect("notification");
        }
        while let Some(Ok(message)) = socket.next().await {
            assert!(!message.is_text(), "a client has to be silent");
        }
    }

    async fn request(&self, mut stream: TcpStream) {
        let mut text = String::new();
        while !is_complete(&text) {
            let mut buffer = [0; 4096];
            let read = stream.read(&mut buffer).await.expect("read");
            assert_ne!(read, 0, "cut off after {text:?}");
            text.push_str(std::str::from_utf8(&buffer[..read]).expect("text"));
        }
        let (head, body) = text.split_once("\r\n\r\n").expect("head");
        let (status, answer) = if head.starts_with("POST /oauth2/token ") {
            if body.contains("refresh_token=real") {
                (
                    200,
                    json!({ "access_token": "token", "expires_in": 14_400 }),
                )
            } else {
                (400, json!({ "message": "Invalid refresh token" }))
            }
        } else {
            assert!(head.contains("authorization: Bearer token"), "{head}");
            assert!(head.contains("client-id: app"), "{head}");
            self.carry_out(head, &serde_json::from_str(body).expect("JSON"))
        };
        let answer = answer.to_string();
        let length = answer.len();
        let status =
            format!("HTTP/1.1 {status} X\r\nconnection: close\r\ncontent-length: {length}\r\n\r\n");
        let sent = stream.write_all((status + &answer).as_bytes()).await;
        sent.expect("answer");
    }

    fn carry_out(&self, head: &str, body: &Value) -> (u16, Value) {
        if head.starts_with("POST /helix/eventsub/subscriptions ") {
            assert_eq!(body["transport"]["session_id"], "real");
            self.with(|state| state.subscribed = state.subscribed.saturating_add(1));
            let transport = body["transport"].clone();
            return (
                202,
                json!({ "data": [{ "id": "s1", "transport": transport }] }),
            );
        }
        let message = body["message"].as_str().expect("message").to_owned();
        self.with(|state| state.received.push(message));
        (
            200,
            json!({ "data": [{ "message_id": "x", "is_sent": true }] }),
        )
    }
}

fn is_complete(request: &str) -> bool {
    request.split_once("\r\n\r\n").is_some_and(|(head, body)| {
        let length = head
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "));
        length.is_none_or(|length| length.parse() == Ok(body.len()))
    })
}

fn frame(kind: &str, payload: &Value) -> Message {
    let metadata = json!({ "message_type": kind, "message_id": "x" });
    Message::text(json!({ "metadata": metadata, "payload": payload }).to_string())
}

fn worker(service: &Service, marks: &TempDir, refresh_token: &str) -> Worker {
    let here = Path::new(env!("CARGO_MANIFEST_DIR"));
    let hooks = Hooks::unpack(&marks.path().join("hooks")).expect("hooks");
    let program = Program::new("node")
        .arg(here.join("tests/chatter.mjs"))
        .env("MARKS", marks.path())
        .hooked(&hooks)
        .expect("hooked");
    let credentials = TwitchCredentials::new("app", "secret", refresh_token);
    Worker::new(program, Twitch::new(credentials).at(&service.url))
}

#[tokio::test]
async fn a_bot_that_keeps_dying_answers_everything_once() {
    let service = Service::start(&["say a", "die-before b", "die-after c", "say d"]).await;
    let marks = tempfile::tempdir().expect("directory");
    let mut plot = MemoryPlot::new();
    let worker = worker(&service, &marks, "real");
    let waiting = async {
        while service.with(|state| state.received.len()) < 4 {
            sleep(Duration::from_millis(10)).await;
        }
        sleep(Duration::from_millis(300)).await;
    };
    tokio::select! {
        stopped = run(&mut plot, &worker) => panic!("stopped: {stopped:?}"),
        done = timeout(LIMIT, waiting) => done.expect("in time"),
    }
    let received = service.with(|state| state.received.clone());
    assert_eq!(received, ["a", "b", "c", "d"], "once each");
    assert_eq!(plot.committed_pos(), InputPos::new(4), "one turn per event");
    service.with(|state| {
        let counts = (state.connections, state.subscribed);
        assert_eq!(counts, (1, 1), "the bot's deaths do not break it");
    });
}

#[tokio::test]
async fn refused_credentials_stop_the_runner() {
    let service = Service::start(&[]).await;
    let marks = tempfile::tempdir().expect("directory");
    let worker = worker(&service, &marks, "wrong");
    let stopped = timeout(LIMIT, run(&mut MemoryPlot::new(), &worker)).await;
    let Ok(Stopped::Refused(why)) = stopped else {
        panic!("{stopped:?}");
    };
    assert!(why.contains("Invalid refresh token"), "{why}");
}

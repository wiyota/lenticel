//! Runs [`Upstream`] over real WebSocket connections to a scripted Discord on this machine.

#![cfg(test)]

use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use lenticel_core::{MemoryPlot, PlotStore as _, UpstreamCursor};
use lenticel_ws::discord::{Identity, Link, Notice, Stopped, Upstream};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::{WebSocketStream, accept_async};

const LIMIT: Duration = Duration::from_secs(30);

/// Discord's end of the connections, driven step by step by each test.
struct Discord {
    listener: TcpListener,
    url: String,
}

impl Discord {
    async fn listen() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        Self {
            listener,
            url: format!("ws://{address}"),
        }
    }

    /// Accepts the next connection and says `Hello`.
    async fn accept(&self, heartbeat_ms: u64) -> Peer {
        let accepted = timeout(LIMIT, self.listener.accept()).await;
        let (stream, _address) = accepted.expect("a connection in time").expect("accept");
        let mut peer = Peer(accept_async(stream).await.expect("handshake"));
        peer.send(&json!({"op": 10, "d": {"heartbeat_interval": heartbeat_ms}}))
            .await;
        peer
    }

    fn ready(&self) -> Value {
        json!({"op": 0, "t": "READY", "s": 1, "d": {
            "session_id": "a", "resume_gateway_url": self.url, "guilds": [],
        }})
    }
}

struct Peer(WebSocketStream<TcpStream>);

impl Peer {
    async fn send(&mut self, frame: &Value) {
        self.0
            .send(Message::text(frame.to_string()))
            .await
            .expect("send");
    }

    /// Next frame that is not a heartbeat.
    async fn command(&mut self) -> Value {
        loop {
            let frame = self.frame().await;
            if frame.pointer("/op") != Some(&json!(1)) {
                return frame;
            }
        }
    }

    async fn frame(&mut self) -> Value {
        let received = timeout(LIMIT, self.0.next()).await.expect("in time");
        let message = received.expect("still open").expect("a frame");
        serde_json::from_str(message.to_text().expect("text")).expect("JSON")
    }

    async fn close(mut self, code: u16) {
        let frame = CloseFrame {
            code: code.into(),
            reason: "".into(),
        };
        self.0.close(Some(frame)).await.expect("close");
    }
}

fn message(seq: u64) -> Value {
    json!({"op": 0, "t": "MESSAGE_CREATE", "s": seq, "d": {"content": "hi"}})
}

struct Consumer {
    notices: mpsc::Receiver<Notice>,
    commands: mpsc::Sender<String>,
    kept: watch::Sender<Option<UpstreamCursor>>,
    running: tokio::task::JoinHandle<Stopped>,
}

impl Consumer {
    fn start(link: Link, epoch: u64, url: &str, room: usize) -> Self {
        let (sender, notices) = mpsc::channel(room);
        let (commands, receiver) = mpsc::channel(8);
        let (kept, all_kept) = watch::channel(None);
        let upstream = Upstream::new(link, epoch, url);
        let running = tokio::spawn(upstream.run(sender, receiver, all_kept));
        Self {
            notices,
            commands,
            kept,
            running,
        }
    }

    async fn next(&mut self) -> Notice {
        let notice = timeout(LIMIT, self.notices.recv()).await;
        notice.expect("in time").expect("still running")
    }

    fn keep(&self, seq: u64) {
        let cursor = UpstreamCursor::new(1, seq.to_string().into_bytes());
        let _former = self.kept.send_replace(Some(cursor));
    }

    async fn next_seq(&mut self) -> Vec<u8> {
        let notice = self.next().await;
        let Notice::Deliver { cursor, .. } = notice else {
            panic!("expected an event, got {notice:?}");
        };
        cursor.cursor().to_vec()
    }
}

fn identity() -> Identity {
    Identity::new("real", r#"{"intents":1}"#).expect("identity")
}

#[tokio::test]
async fn a_session_goes_on_over_a_dropped_connection_and_a_new_runner() {
    let resume = |seq: u64| json!({"op": 6, "d": {"token": "real", "session_id": "a", "seq": seq}});
    let discord = Discord::listen().await;
    let mut consumer = Consumer::start(Link::new(identity()), 0, &discord.url, 16);

    let mut peer = discord.accept(45_000).await;
    let identify = peer.command().await;
    assert_eq!(identify.pointer("/op"), Some(&json!(2)), "a new session");
    peer.send(&discord.ready()).await;
    let Notice::Save(saved) = consumer.next().await else {
        panic!("the session is saved first");
    };
    assert_eq!(saved.session_epoch(), 1, "first epoch");
    peer.send(&message(2)).await;
    assert_eq!(consumer.next_seq().await, b"2", "first event");

    let presence = json!({"op": 3, "d": {"status": "idle"}});
    let sent = consumer.commands.send(presence.to_string()).await;
    sent.expect("running");
    assert_eq!(peer.command().await, presence, "command from the container");

    // Discord would forget event 2, so there is no new connection before it is kept.
    drop(peer);
    consumer.keep(1);
    let early = timeout(Duration::from_millis(300), discord.listener.accept()).await;
    assert!(early.is_err(), "event 2 is not kept");
    consumer.keep(2);
    let mut again = discord.accept(45_000).await;
    assert_eq!(
        again.command().await,
        resume(2),
        "after the last event received"
    );
    again.send(&message(3)).await;
    again
        .send(&json!({"op": 0, "t": "RESUMED", "s": 4, "d": {}}))
        .await;
    assert_eq!(consumer.next_seq().await, b"3", "missed event");
    let passed = Notice::Pass(UpstreamCursor::new(1, b"4".to_vec()));
    assert_eq!(consumer.next().await, passed, "where the session is");
    assert_eq!(consumer.next().await, Notice::CaughtUp, "resumed");

    // The runner dies before it kept any event.
    consumer.running.abort();
    let mut plot = MemoryPlot::new();
    let generation = plot.claim().expect("claim").generation();
    plot.save_session_bootstrap(generation, &saved)
        .expect("save");
    let snapshot = plot.claim().expect("claim");
    let point = snapshot.effective_resume_point().expect("saved session");
    let link = Link::restore(identity(), point).expect("restore");
    let _consumer = Consumer::start(link, 1, "ws://127.0.0.1:1", 16);
    let mut last = discord.accept(45_000).await;
    assert_eq!(
        last.command().await,
        resume(1),
        "after the last event saved"
    );
}

#[tokio::test]
async fn a_connection_without_answers_to_heartbeats_is_replaced() {
    let discord = Discord::listen().await;
    let mut consumer = Consumer::start(Link::new(identity()), 0, &discord.url, 16);
    let mut peer = discord.accept(100).await;
    let _identify = peer.command().await;
    peer.send(&discord.ready()).await;
    let _saved = consumer.next().await;
    peer.send(&message(2)).await;
    assert_eq!(consumer.next_seq().await, b"2", "event 2");
    assert_eq!(
        peer.frame().await,
        json!({"op": 1, "d": null}),
        "Discord hears of nothing that is not kept"
    );
    consumer.keep(2);

    let mut next = discord.accept(45_000).await;
    let resumed = next.command().await;
    assert_eq!(resumed.pointer("/op"), Some(&json!(6)), "same session");
    drop(peer);
}

#[tokio::test]
async fn a_slow_consumer_loses_nothing() {
    let discord = Discord::listen().await;
    let mut consumer = Consumer::start(Link::new(identity()), 0, &discord.url, 1);
    let mut peer = discord.accept(45_000).await;
    let _identify = peer.command().await;
    peer.send(&discord.ready()).await;
    for seq in 2..50 {
        peer.send(&message(seq)).await;
    }
    let _saved = consumer.next().await;
    for seq in 2..50_u64 {
        let wanted = seq.to_string().into_bytes();
        assert_eq!(consumer.next_seq().await, wanted, "event {seq}");
    }
}

#[tokio::test]
async fn it_stops_when_discord_refuses_the_bot() {
    let discord = Discord::listen().await;
    let consumer = Consumer::start(Link::new(identity()), 0, &discord.url, 16);
    let mut peer = discord.accept(45_000).await;
    let _identify = peer.command().await;
    peer.close(4004).await;
    let stopped = timeout(LIMIT, consumer.running).await.expect("in time");
    let refused = Stopped::Refused { code: 4004 };
    assert_eq!(stopped.expect("no panic"), refused, "bad token");
}

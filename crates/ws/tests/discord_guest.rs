//! What a container sees when it connects to Lenticel instead of Discord.

#![cfg(test)]

use futures_util::{SinkExt as _, StreamExt as _};
use lenticel_core::SessionBootstrap;
use lenticel_ws::discord::{
    Action, GuestConnection, GuestEvent, GuestListener, Identity, Link, LinkError,
};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const PUBLIC: &str = "ws://gateway.lenticel";

struct Container(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Container {
    async fn send(&mut self, frame: &Value) {
        let sent = self.0.send(Message::text(frame.to_string())).await;
        sent.expect("send");
    }

    async fn read(&mut self) -> Value {
        let message = self.0.next().await.expect("open").expect("a frame");
        serde_json::from_str(message.to_text().expect("text")).expect("JSON")
    }
}

async fn connected() -> (Container, GuestConnection) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("ws://{}/", listener.local_addr().expect("address"));
    let listener = GuestListener::new(listener, PUBLIC);
    // Something that is not a WebSocket client does not keep the container out.
    drop(TcpStream::connect(url.trim_start_matches("ws://").trim_end_matches('/')).await);
    let (container, guest) = tokio::join!(connect_async(url), listener.accept());
    let mut guest = guest.expect("accept");
    let mut container = Container(container.expect("connect").0);
    guest.flush().await.expect("hello");
    let hello = container.read().await;
    assert_eq!(hello.pointer("/op"), Some(&json!(10)), "Hello comes first");
    (container, guest)
}

#[tokio::test]
async fn a_container_starts_from_ready_and_the_guilds_with_the_local_address() {
    let (mut container, mut guest) = connected().await;
    let mut link = Link::new(Identity::new("real", "{}").expect("identity"));
    let foreign = SessionBootstrap::new(1, Vec::new(), Vec::new(), b"[]".to_vec());
    assert!(
        matches!(guest.start(&foreign), Err(LinkError::Malformed(_))),
        "nothing to start from"
    );

    let mut ready = json!({"op": 0, "t": "READY", "s": 1, "d": {
        "session_id": "a", "resume_gateway_url": "wss://discord", "guilds": [{"id": "g"}],
        "user": {"id": "1"},
    }});
    let guild = json!({"op": 0, "t": "GUILD_CREATE", "s": 2, "d": {"id": "g"}});
    let _saved = link.receive(&ready.to_string()).expect("READY");
    let actions = link.receive(&guild.to_string()).expect("guild");
    assert_eq!(
        actions.last(),
        Some(&Action::Show(guild.to_string())),
        "a container that is already running sees the guild too"
    );

    let saved = link.bootstrap(1).expect("encode").expect("open");
    guest.start(&saved).expect("start");
    let event = json!({"op": 0, "t": "MESSAGE_CREATE", "s": 3, "d": {}});
    guest.push(event.to_string());
    guest.flush().await.expect("send");
    *ready.pointer_mut("/d/resume_gateway_url").expect("address") = json!(PUBLIC);
    for wanted in [ready, guild, event] {
        assert_eq!(container.read().await, wanted, "frames in order");
    }
}

#[tokio::test]
async fn the_containers_connection_is_answered_without_discord() {
    let (mut container, mut guest) = connected().await;
    container.send(&json!({"op": 1, "d": 5})).await;
    container.send(&json!({"op": 6, "d": {}})).await;
    container.send(&json!({"op": 2, "d": {"intents": 1}})).await;
    let presence = json!({"op": 3, "d": {"status": "idle"}});
    container.send(&presence).await;

    let identified = GuestEvent::Identified(r#"{"intents":1}"#.to_owned());
    assert_eq!(guest.next().await, Some(identified), "identify");
    let forwarded = GuestEvent::Forward(presence.to_string());
    assert_eq!(guest.next().await, Some(forwarded), "for Discord");
    guest.reset().expect("encode");
    guest.flush().await.expect("send");

    let lost = json!({"op": 9, "d": false});
    for wanted in [json!({"op": 11, "d": null}), lost.clone(), lost] {
        assert_eq!(container.read().await, wanted, "answers in order");
    }

    drop(container);
    assert_eq!(guest.next().await, None, "gone");
}

#[tokio::test]
async fn a_probe_comes_back_after_the_frames_before_it() {
    let (mut container, mut guest) = connected().await;
    guest.push("{}");
    guest.probe(7);
    guest.flush().await.expect("send");
    assert_eq!(container.read().await, json!({}), "the frame comes first");
    // The client library answers when it reads the ping.
    let reading = tokio::spawn(async move { while container.0.next().await.is_some() {} });
    assert_eq!(guest.next().await, Some(GuestEvent::Reached(7)), "answer");
    reading.abort();
}

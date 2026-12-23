//! What a container sees when it connects to [`GuestLink`] instead of Discord.

#![cfg(test)]

use lenticel_ws::discord::{Action, GuestAction, GuestLink, Identity, Link, LinkError};
use serde_json::{Value, json};

const LOCAL: &str = "ws://127.0.0.1:9000";

fn read(frame: &str) -> Value {
    serde_json::from_str(frame).expect("JSON")
}

#[test]
fn a_container_starts_from_ready_and_the_guilds_with_the_local_address() {
    let identity = Identity::new("real", "{}").expect("identity");
    let mut link = Link::new(identity);
    let guest = GuestLink::new(LOCAL);
    assert_eq!(
        guest.start(link.bootstrap_frames()),
        Err(LinkError::NoSession),
        "nothing to start from yet"
    );

    let mut ready = json!({"op": 0, "t": "READY", "s": 1, "d": {
        "session_id": "a", "resume_gateway_url": "wss://discord", "guilds": [{"id": "g"}],
        "user": {"id": "1"},
    }});
    let guild = json!({"op": 0, "t": "GUILD_CREATE", "s": 2, "d": {"id": "g"}}).to_string();
    let _saved = link.receive(&ready.to_string()).expect("READY");
    let actions = link.receive(&guild).expect("guild");
    assert_eq!(
        actions.last(),
        Some(&Action::Show(guild.clone())),
        "a container that is already running sees the guild too"
    );

    let frames = guest.start(link.bootstrap_frames()).expect("start");
    *ready.pointer_mut("/d/resume_gateway_url").expect("address") = json!(LOCAL);
    let frames: Vec<Value> = frames.iter().map(|frame| read(frame)).collect();
    assert_eq!(frames, [ready, read(&guild)], "opening frames");
}

#[test]
fn the_containers_connection_is_answered_without_discord() {
    let guest = GuestLink::new(LOCAL);
    let hello = read(&guest.greet().expect("hello"));
    assert_eq!(hello.pointer("/op"), Some(&json!(10)), "Hello comes first");

    for (frame, answer) in [
        (json!({"op": 1, "d": 5}), json!({"op": 11, "d": null})),
        (json!({"op": 6, "d": {}}), json!({"op": 9, "d": false})),
    ] {
        let action = guest.receive(&frame.to_string()).expect("known frame");
        let GuestAction::Send(sent) = action else {
            panic!("unexpected {action:?}");
        };
        assert_eq!(read(&sent), answer, "answer to {frame}");
    }

    let identify = guest.receive(r#"{"op":2,"d":{"intents":1}}"#);
    let data = r#"{"intents":1}"#.to_owned();
    assert_eq!(identify, Ok(GuestAction::Identified(data)), "identify");

    let presence = r#"{"op":3,"d":{"status":"idle"}}"#;
    let forwarded = GuestAction::Forward(presence.to_owned());
    assert_eq!(guest.receive(presence), Ok(forwarded), "presence");
}

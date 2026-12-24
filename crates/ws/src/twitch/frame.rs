//! What Twitch sends, and what the container is sent.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

/// Which events a session gets. Two that are equal bring the same events.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Subscription {
    r#type: String,
    version: String,
    /// As JSON, with the fields in order.
    condition: String,
}

impl Subscription {
    /// Events of type `kind` that meet `condition`, which has to be JSON.
    ///
    /// # Errors
    ///
    /// Returns the error of the JSON.
    pub fn new(
        kind: impl Into<String>,
        version: impl Into<String>,
        condition: &str,
    ) -> serde_json::Result<Self> {
        let condition: Value = serde_json::from_str(condition)?;
        Ok(Self {
            r#type: kind.into(),
            version: version.into(),
            condition: condition.to_string(),
        })
    }

    /// The type of the events.
    #[must_use]
    pub fn kind(&self) -> &str {
        &self.r#type
    }

    /// The request that subscribes `session`.
    pub(super) fn request(&self, session: &str) -> Value {
        json!({
            "type": self.r#type,
            "version": self.version,
            "condition": serde_json::from_str::<Value>(&self.condition).unwrap_or_default(),
            "transport": { "method": "websocket", "session_id": session },
        })
    }
}

/// An event of a subscription, or the end of one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Heard {
    subscription: Subscription,
    about: About,
}

impl Heard {
    pub(super) const fn new(subscription: Subscription, about: About) -> Self {
        Self {
            subscription,
            about,
        }
    }

    /// What it belongs to.
    #[must_use]
    pub const fn subscription(&self) -> &Subscription {
        &self.subscription
    }

    /// When Twitch sent it, in the format of RFC 3339.
    #[must_use]
    pub fn sent_at(&self) -> &str {
        &self.about.sent_at
    }

    /// The id of the chat message that it is about, which is the same for every session.
    #[must_use]
    pub fn message(&self) -> Option<&str> {
        self.event().get("message_id")?.as_str()
    }

    /// What happened, without anything that is about the session or the subscription.
    ///
    /// Its text is the same for every session, because the fields are in order.
    #[must_use]
    pub fn event(&self) -> &Value {
        let frame = &self.about.frame;
        frame
            .pointer("/payload/event")
            .or_else(|| frame.pointer("/payload/subscription/status"))
            .unwrap_or(&Value::Null)
    }

    /// The frame, as if the subscription had `id`.
    #[must_use]
    pub fn frame_for(&self, id: &str) -> Value {
        let mut frame = self.about.frame.clone();
        if let Some(former) = frame.pointer_mut("/payload/subscription/id") {
            *former = id.into();
        }
        frame
    }
}

/// The frame that ends the subscription `id`, because Twitch refuses it with `status`.
#[must_use]
pub fn revocation(subscription: &Subscription, id: &str, status: &str) -> Value {
    json!({
        "metadata": { "message_type": "revocation" },
        "payload": { "subscription": {
            "id": id, "status": status, "type": subscription.r#type,
        } },
    })
}

/// A greeting or a request to move.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum FromTwitch {
    Welcome {
        session: String,
        /// How often it says something, in seconds.
        keepalive: Option<u64>,
    },
    Keepalive,
    /// A new connection has to be opened at this address.
    Reconnect(String),
    About(About),
}

/// Something about one subscription: an event, or its end.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct About {
    id: String,
    sent_at: String,
    frame: Value,
}

impl About {
    fn read(frame: Value) -> Option<Self> {
        Some(Self {
            id: text(&frame, "/payload/subscription/id")?,
            sent_at: text(&frame, "/metadata/message_timestamp").unwrap_or_default(),
            frame,
        })
    }

    /// The id that Twitch gave the subscription.
    pub(super) fn id(&self) -> &str {
        &self.id
    }

    /// What Twitch says about the subscription, if it has ended.
    pub(super) fn end(&self) -> Option<&Value> {
        let subscription = self.frame.pointer("/payload/subscription");
        subscription.filter(|_| self.frame.pointer("/payload/event").is_none())
    }
}

fn text(frame: &Value, at: &str) -> Option<String> {
    Some(frame.pointer(at)?.as_str()?.to_owned())
}

impl FromTwitch {
    /// Reads a frame, or returns `None` for one of an unknown type or without what it has to have.
    pub(super) fn read(text: &str) -> serde_json::Result<Option<Self>> {
        let frame: Value = serde_json::from_str(text)?;
        Ok(Self::of(frame))
    }

    fn of(frame: Value) -> Option<Self> {
        match text(&frame, "/metadata/message_type")?.as_str() {
            "session_welcome" => Some(Self::Welcome {
                session: text(&frame, "/payload/session/id")?,
                keepalive: frame
                    .pointer("/payload/session/keepalive_timeout_seconds")
                    .and_then(Value::as_u64),
            }),
            "session_keepalive" => Some(Self::Keepalive),
            "session_reconnect" => {
                text(&frame, "/payload/session/reconnect_url").map(Self::Reconnect)
            }
            "notification" | "revocation" => About::read(frame).map(Self::About),
            _ => None,
        }
    }
}

/// A frame about the session itself.
pub(super) fn session(kind: &str, number: u64, now: &str, session: &Value) -> String {
    let metadata = metadata(kind, &format!("lenticel-{kind}-{number}"), now);
    let payload = if session.is_null() {
        Value::Object(Map::new())
    } else {
        json!({ "session": session })
    };
    json!({ "metadata": metadata, "payload": payload }).to_string()
}

fn metadata(kind: &str, id: &str, now: &str) -> Value {
    json!({ "message_id": id, "message_type": kind, "message_timestamp": now })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn notification(subscription: &str, session: &str) -> String {
        json!({
            "metadata": {
                "message_id": session, "message_type": "notification",
                "message_timestamp": "2026-12-24T00:00:00.5Z",
            },
            "payload": {
                "subscription": { "id": subscription, "transport": { "session_id": session } },
                "event": { "text": "hi", "message_id": "m" },
            },
        })
        .to_string()
    }

    #[test]
    fn an_event_is_the_same_for_every_session() {
        let heard = |subscription: &str, session: &str| {
            let read = FromTwitch::read(&notification(subscription, session));
            let Ok(Some(FromTwitch::About(about))) = read else {
                panic!("{read:?}");
            };
            assert_eq!(about.id(), subscription);
            assert_eq!(about.end(), None);
            let of = Subscription::new("channel.chat.message", "1", r#"{"b":1,"a":2}"#);
            Heard::new(of.expect("JSON"), about)
        };
        let (one, other) = (heard("1", "a"), heard("2", "b"));
        assert_eq!(one.event(), other.event());
        assert_eq!(one.message(), Some("m"));
        let frame = other.frame_for("mine");
        assert_eq!(frame["payload"]["subscription"]["id"], "mine");
    }

    #[test]
    fn a_subscription_does_not_depend_on_the_order_of_its_fields() {
        let of = |condition: &str| Subscription::new("t", "1", condition).expect("JSON");
        assert_eq!(of(r#"{"b":1,"a":2}"#), of(r#"{ "a": 2, "b": 1 }"#));
        assert!(Subscription::new("t", "1", "{").is_err());
    }

    #[test]
    fn unknown_frames_are_ignored() {
        let read = |text: &str| FromTwitch::read(text).expect("JSON");
        assert_eq!(read(r#"{"metadata":{"message_type":"new"}}"#), None);
        assert_eq!(
            read(r#"{"metadata":{"message_type":"notification"}}"#),
            None
        );
        assert_eq!(read("{}"), None);
        let keepalive = r#"{"metadata":{"message_type":"session_keepalive"},"payload":{}}"#;
        assert_eq!(read(keepalive), Some(FromTwitch::Keepalive));
    }
}

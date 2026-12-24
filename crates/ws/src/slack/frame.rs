//! The frames of Socket Mode.

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

/// What Slack wants to hear about an [`Envelope`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(from = "bool")]
pub enum Expects {
    /// Only that it arrived.
    #[default]
    Receipt,
    /// It takes an answer for the user with that, such as errors in a form.
    Answer,
}

impl From<bool> for Expects {
    fn from(accepts_payload: bool) -> Self {
        if accepts_payload {
            Self::Answer
        } else {
            Self::Receipt
        }
    }
}

/// One event from Slack, or a user's command, click or form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Envelope {
    id: String,
    name: String,
    expects: Expects,
    text: String,
}

impl Envelope {
    /// By what to [`Reply`].
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// What stays the same when Slack sends the event again.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// What Slack wants to hear.
    #[must_use]
    pub const fn expects(&self) -> Expects {
        self.expects
    }

    /// The frame as received, for the container.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }
}

/// Tells Slack that an envelope arrived.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reply {
    envelope_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload: Option<Box<RawValue>>,
}

impl Reply {
    /// Only that `envelope` arrived.
    #[must_use]
    pub fn receipt(envelope: impl Into<String>) -> Self {
        Self {
            envelope_id: envelope.into(),
            payload: None,
        }
    }

    /// The envelope that this is about.
    #[must_use]
    pub fn envelope(&self) -> &str {
        &self.envelope_id
    }

    /// What the container answered.
    pub(super) fn read(text: &str) -> serde_json::Result<Self> {
        serde_json::from_str(text)
    }

    pub(super) fn write(&self) -> serde_json::Result<String> {
        serde_json::to_string(self)
    }
}

/// What Slack sends.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum FromSlack {
    Hello,
    Disconnect(Parting),
    Envelope(Envelope),
}

/// Why Slack ends a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Parting {
    /// It wants a new one instead.
    Refresh,
    /// Socket Mode was switched off for the app.
    Disabled,
}

#[derive(Deserialize)]
struct Raw {
    r#type: String,
    #[serde(default)]
    reason: String,
    envelope_id: Option<String>,
    #[serde(default, rename = "accepts_response_payload")]
    expects: Expects,
    payload: Option<Payload>,
}

#[derive(Deserialize)]
struct Payload {
    event_id: Option<String>,
}

impl FromSlack {
    /// Reads one frame, or returns `None` for one of a kind that is not known.
    pub(super) fn read(text: &str) -> serde_json::Result<Option<Self>> {
        let raw: Raw = serde_json::from_str(text)?;
        Ok(match (raw.r#type.as_str(), raw.envelope_id) {
            ("hello", _) => Some(Self::Hello),
            ("disconnect", _) if raw.reason == "link_disabled" => {
                Some(Self::Disconnect(Parting::Disabled))
            }
            ("disconnect", _) => Some(Self::Disconnect(Parting::Refresh)),
            (_, Some(id)) => {
                let event = raw.payload.and_then(|payload| payload.event_id);
                Some(Self::Envelope(Envelope {
                    name: event.unwrap_or_else(|| id.clone()),
                    id,
                    expects: raw.expects,
                    text: text.to_owned(),
                }))
            }
            (_, None) => None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(text: &str) -> Option<FromSlack> {
        FromSlack::read(text).expect("readable")
    }

    fn envelope(text: &str) -> Envelope {
        match read(text) {
            Some(FromSlack::Envelope(envelope)) => envelope,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn an_event_keeps_its_name_when_it_comes_again() {
        let event = envelope(
            r#"{"type":"events_api","envelope_id":"a","payload":{"event_id":"Ev1","event":{}},
            "accepts_response_payload":false,"retry_attempt":1,"retry_reason":"timeout"}"#,
        );
        assert_eq!((event.id(), event.name()), ("a", "Ev1"));
        assert_eq!(event.expects(), Expects::Receipt);
    }

    #[test]
    fn a_command_takes_an_answer() {
        let text = r#"{"type":"slash_commands","envelope_id":"b","payload":{"command":"/x"},"accepts_response_payload":true}"#;
        let command = envelope(text);
        assert_eq!((command.id(), command.name()), ("b", "b"));
        assert_eq!(command.expects(), Expects::Answer);
        assert_eq!(command.text(), text);
    }

    #[test]
    fn frames_without_an_envelope() {
        let parting =
            |reason: &str| read(&format!(r#"{{"type":"disconnect","reason":"{reason}"}}"#));
        assert_eq!(read(r#"{"type":"hello"}"#), Some(FromSlack::Hello));
        assert_eq!(
            parting("link_disabled"),
            Some(FromSlack::Disconnect(Parting::Disabled))
        );
        assert_eq!(
            parting("refresh_requested"),
            Some(FromSlack::Disconnect(Parting::Refresh))
        );
        assert_eq!(read(r#"{"type":"new"}"#), None);
        assert!(FromSlack::read("no").is_err());
    }

    #[test]
    fn a_reply_goes_on_as_the_container_wrote_it() {
        let text = r#"{"envelope_id":"a","payload":{"text":"done"}}"#;
        let reply = Reply::read(text).expect("readable");
        assert_eq!(reply.envelope(), "a");
        assert_eq!(reply.write().expect("text"), text);
        let receipt = Reply::receipt("a").write().expect("text");
        assert_eq!(receipt, r#"{"envelope_id":"a"}"#);
    }
}

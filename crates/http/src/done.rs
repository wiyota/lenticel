//! Answers by which a service says that a request was carried out before.

use lenticel_core::{RecordedOutcome, RecordedResponse};
use serde_json::Value;

/// How a service answers when what a request asks for is already so.
///
/// When a runner dies while a request is on its way, the next one may send it again. If the first
/// one had arrived, the service now objects, which the program does not expect. Then it gets the
/// answer that the first one would have had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DoneBefore {
    path_end: String,
    field: String,
    text: Text,
}

/// Which text says it.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Text {
    Whole(String),
    /// More follows, such as an explanation.
    Start(String),
}

impl Text {
    fn is(&self, said: &str) -> bool {
        match self {
            Self::Whole(whole) => said == whole,
            Self::Start(start) => said.starts_with(start),
        }
    }
}

impl DoneBefore {
    /// An answer to a request whose path ends with `path_end`: a JSON object in which `field` is
    /// `value`. If that starts with a slash, it is a JSON Pointer (RFC 6901).
    #[must_use]
    pub fn new(
        path_end: impl Into<String>,
        field: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        Self {
            path_end: path_end.into(),
            field: field.into(),
            text: Text::Whole(value.into()),
        }
    }

    /// The same, but `field` only has to start with `start`.
    #[must_use]
    pub fn starting(
        path_end: impl Into<String>,
        field: impl Into<String>,
        start: impl Into<String>,
    ) -> Self {
        Self {
            path_end: path_end.into(),
            field: field.into(),
            text: Text::Start(start.into()),
        }
    }

    /// Whether the request to `path` got such an answer.
    pub(crate) fn is_said_by(&self, path: &str, outcome: &RecordedOutcome) -> bool {
        path.ends_with(&self.path_end)
            && response(outcome)
                .and_then(|response| serde_json::from_slice::<Value>(response.body()).ok())
                .is_some_and(|answer| {
                    let said = if self.field.starts_with('/') {
                        answer.pointer(&self.field)
                    } else {
                        answer.get(&self.field)
                    };
                    let said = said.and_then(Value::as_str);
                    said.is_some_and(|said| self.text.is(said))
                })
    }
}

const fn response(outcome: &RecordedOutcome) -> Option<&RecordedResponse> {
    match outcome {
        RecordedOutcome::Response(response) => Some(response),
        RecordedOutcome::TransportFailure { .. } | _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lenticel_core::FailureKind;

    #[test]
    fn only_that_answer_to_that_request_counts() {
        let done = DoneBefore::new("/add", "error", "already");
        let says = |body: &str| {
            RecordedOutcome::Response(RecordedResponse::new(200, Vec::new(), body.into()))
        };
        let already = says(r#"{"ok":false,"error":"already"}"#);
        assert!(done.is_said_by("/api/add", &already));
        assert!(!done.is_said_by("/api/remove", &already));
        for other in [r#"{"error":"other"}"#, r#"{"ok":true}"#, "already"] {
            assert!(!done.is_said_by("/api/add", &says(other)), "{other}");
        }
        let inner = DoneBefore::new("/add", "/data/0/code", "again");
        assert!(inner.is_said_by("/api/add", &says(r#"{"data":[{"code":"again"}]}"#)));
        assert!(!inner.is_said_by("/api/add", &already));
        let start = DoneBefore::starting("/add", "error", "alr");
        assert!(start.is_said_by("/api/add", &already));
        assert!(!start.is_said_by("/api/add", &says(r#"{"error":"not already"}"#)));
        let failure = RecordedOutcome::TransportFailure {
            kind: FailureKind::TimedOut,
            detail: "already".to_owned(),
        };
        assert!(!done.is_said_by("/api/add", &failure));
    }
}

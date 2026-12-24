//! Requests by which the container asks for its next events.

use std::fmt;

use hyper::header;
use lenticel_core::{RecordedOutcome, RecordedResponse};
use serde_json::Value;
use tokio::sync::oneshot;
use url::form_urlencoded;

use crate::body;
use crate::exchange::Outbound;

/// A request to a path of [`crate::Destination::with_polls`] or [`crate::Destination::with_left`]. It is not sent on and not recorded.
///
/// Dropping it answers with an error.
#[derive(Debug)]
pub struct Poll {
    request: Outbound,
    reply: oneshot::Sender<RecordedOutcome>,
}

/// The container does not wait for the answer to a [`Poll`] any more.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Abandoned;

impl fmt::Display for Abandoned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the container gave up on a request for events")
    }
}

impl std::error::Error for Abandoned {}

impl Poll {
    pub(crate) const fn new(request: Outbound, reply: oneshot::Sender<RecordedOutcome>) -> Self {
        Self { request, reply }
    }

    /// The method of the request, such as `GET`.
    #[must_use]
    pub fn method(&self) -> &str {
        self.request.method()
    }

    /// The parameter `name`, from the query or from a body of JSON or of a form.
    ///
    /// A value of JSON that is not a string is returned as JSON.
    #[must_use]
    pub fn parameter(&self, name: &str) -> Option<String> {
        let query = self.request.query().unwrap_or_default();
        in_form(query.as_bytes(), name).or_else(|| self.in_body(name))
    }

    fn in_body(&self, name: &str) -> Option<String> {
        let (headers, content) = (self.request.headers(), self.request.body());
        if let Some(part) = body::field(headers, content, name) {
            return Some(String::from_utf8_lossy(part).into_owned());
        }
        let kind = headers.get(header::CONTENT_TYPE)?.to_str().ok()?;
        if kind.starts_with("application/x-www-form-urlencoded") {
            return in_form(content, name);
        }
        let object: Value = serde_json::from_slice(content).ok()?;
        let value = object.get(name).filter(|value| !value.is_null())?;
        Some(
            value
                .as_str()
                .map_or_else(|| value.to_string(), str::to_owned),
        )
    }

    /// Answers the container.
    ///
    /// # Errors
    ///
    /// Returns [`Abandoned`] if it is known not to have got the answer.
    pub fn answer(self, response: RecordedResponse) -> Result<(), Abandoned> {
        let sent = self.reply.send(RecordedOutcome::Response(response));
        sent.map_err(|_| Abandoned)
    }

    /// Waits until the container gives up. Can be cancelled.
    pub async fn abandoned(&mut self) {
        self.reply.closed().await;
    }
}

fn in_form(form: &[u8], name: &str) -> Option<String> {
    let mut fields = form_urlencoded::parse(form);
    fields.find_map(|(field, value)| (field == name).then(|| value.into_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::Method;
    use hyper::body::Bytes;
    use hyper::header::{HeaderMap, HeaderValue};

    fn poll(path: &str, kind: &'static str, body: &'static str) -> Poll {
        let mut headers = HeaderMap::new();
        let _absent = headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(kind));
        let uri = path.parse().expect("path");
        let request = Outbound::new(Method::POST, &uri, headers, Bytes::from(body));
        Poll::new(request, oneshot::channel().0)
    }

    #[test]
    fn a_parameter_is_found_wherever_a_client_puts_it() {
        let multipart = "--b\r\nContent-Disposition: form-data; name=\"limit\"\r\n\r\n1\r\n\
             --b\r\nContent-Disposition: form-data; name=\"kinds\"\r\n\r\n[\"a\"]\r\n--b--\r\n";
        let form = "application/x-www-form-urlencoded; charset=utf-8";
        for (path, kind, body) in [
            ("/ask?limit=1&kinds=%5B%22a%22%5D", "", ""),
            ("/ask", "application/json", r#"{"limit":1,"kinds":["a"]}"#),
            ("/ask", form, "limit=1&kinds=%5B%22a%22%5D"),
            ("/ask", "multipart/form-data; boundary=b", multipart),
        ] {
            let poll = poll(path, kind, body);
            assert_eq!(poll.parameter("limit").as_deref(), Some("1"), "{body}");
            assert_eq!(poll.parameter("kinds").as_deref(), Some(r#"["a"]"#));
            assert_eq!(poll.parameter("other"), None);
        }
        let null = poll("/ask", "application/json", r#"{"limit":null}"#);
        assert_eq!(null.parameter("limit"), None);
    }
}

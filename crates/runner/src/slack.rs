//! Slack as the service that sends events.

mod line;
mod source;

use std::fmt;

use lenticel_core::RecordedResponse;
use lenticel_http::{Destination, DestinationError, Destinations, DoneBefore};
use serde_json::{Value, json};

use self::source::SlackSource;

/// The host of the program's connection for events. Slack uses this one too.
const EVENTS: &str = "wss-primary.slack.com";

/// What a method answers when it was carried out before.
const DONE_BEFORE: [(&str, &str); 5] = [
    ("/reactions.add", "already_reacted"),
    ("/reactions.remove", "no_reaction"),
    ("/pins.add", "already_pinned"),
    ("/pins.remove", "no_pin"),
    ("/pins.remove", "not_pinned"),
];

/// An app on Slack that uses Socket Mode.
#[derive(Clone)]
pub struct Slack {
    app_token: String,
    bot_token: String,
    api_url: String,
    files_url: String,
    hooks_url: String,
}

impl Slack {
    /// The app with these tokens, which the program itself never sees: the one that starts with
    /// `xapp-` for its connection, and the one that starts with `xoxb-` for its requests.
    #[must_use]
    pub fn new(app_token: impl Into<String>, bot_token: impl Into<String>) -> Self {
        Self {
            app_token: app_token.into(),
            bot_token: bot_token.into(),
            api_url: "https://slack.com".to_owned(),
            files_url: "https://files.slack.com".to_owned(),
            hooks_url: "https://hooks.slack.com".to_owned(),
        }
    }

    /// Uses another Slack, such as one for tests, at `url` in place of all its hosts.
    #[must_use]
    pub fn at(mut self, url: impl Into<String>) -> Self {
        self.api_url = url.into();
        self.files_url.clone_from(&self.api_url);
        self.hooks_url.clone_from(&self.api_url);
        self
    }

    pub(crate) fn source(&self) -> SlackSource {
        SlackSource::new(self.api_url.clone(), self.app_token.clone())
    }

    /// Without this the program can do nothing.
    pub(crate) fn urls(&self) -> [&str; 1] {
        [&self.api_url]
    }

    pub(crate) fn token(&self) -> &str {
        &self.bot_token
    }

    /// Slack's API, its files, and the addresses that commands and forms are answered at. Those are secrets
    /// themselves, so they need no token.
    pub(crate) fn add_to(&self, others: Destinations) -> Result<Destinations, DestinationError> {
        let link = json!({ "ok": true, "url": format!("wss://{EVENTS}/link/") });
        let bearer = format!("Bearer {}", self.bot_token);
        let api = Destination::new(&self.api_url)?
            .with_header("authorization", &bearer)?
            .with_answer("/api/apps.connections.open", answer(&link));
        let api = DONE_BEFORE.iter().fold(api, |api, (method, error)| {
            let sign = DoneBefore::new(*method, "error", *error);
            api.with_done_before(sign, answer(&json!({ "ok": true })))
        });
        let files = Destination::new(&self.files_url)?.with_header("authorization", &bearer)?;
        let hooks = Destination::new(&self.hooks_url)?;
        Ok(others
            .with("slack.com", api)
            .with("files.slack.com", files)
            .with("hooks.slack.com", hooks))
    }
}

fn answer(body: &Value) -> RecordedResponse {
    let json = ("content-type".to_owned(), b"application/json".to_vec());
    RecordedResponse::new(200, vec![json], body.to_string().into_bytes())
}

impl fmt::Debug for Slack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Slack")
            .field("api_url", &self.api_url)
            .field("hooks_url", &self.hooks_url)
            .finish_non_exhaustive()
    }
}

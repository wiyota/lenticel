//! Telegram as the service that sends events.

mod line;
mod source;

use std::fmt;

use lenticel_core::RecordedResponse;
use lenticel_http::{Destination, DestinationError, Destinations, DoneBefore};
use lenticel_ws::telegram::Upstream;
use serde_json::json;

use self::source::TelegramSource;
use crate::worker::Stopped;

/// Methods that would take the updates away from the runner. The program gets the answer that it
/// expects and nothing happens: a program that starts again would otherwise drop waiting updates.
const LEFT_OUT: [&str; 3] = ["/deleteWebhook", "/close", "/logOut"];

/// How a repeated request is answered when it was carried out before.
const DONE_BEFORE: [(&str, &str); 5] = [
    ("/editMessageText", NOT_MODIFIED),
    ("/editMessageCaption", NOT_MODIFIED),
    ("/editMessageMedia", NOT_MODIFIED),
    ("/editMessageReplyMarkup", NOT_MODIFIED),
    ("/deleteMessage", "Bad Request: message to delete not found"),
];
const NOT_MODIFIED: &str = "Bad Request: message is not modified";

/// A bot on Telegram that asks for its updates with `getUpdates`.
#[derive(Clone)]
pub struct Telegram {
    token: String,
    api_url: String,
}

impl Telegram {
    /// The bot with this token, which the program itself never sees.
    ///
    /// The program can use any other in its place, but some libraries read the bot's id from the
    /// number before the colon.
    #[must_use]
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            api_url: "https://api.telegram.org".to_owned(),
        }
    }

    /// Uses another Telegram, such as one for tests or a Bot API server of one's own, at `url`.
    #[must_use]
    pub fn at(mut self, url: impl Into<String>) -> Self {
        self.api_url = url.into();
        self
    }

    pub(crate) fn source(&self) -> Result<TelegramSource, Stopped> {
        let upstream = Upstream::new(&self.api_url, &self.token);
        let upstream = upstream.map_err(|error| Stopped::Unusable(error.to_string()))?;
        Ok(TelegramSource::new(upstream))
    }

    /// Without this the program can do nothing.
    pub(crate) fn urls(&self) -> [&str; 1] {
        [&self.api_url]
    }

    pub(crate) fn token(&self) -> &str {
        &self.token
    }

    pub(crate) fn add_to(&self, others: Destinations) -> Result<Destinations, DestinationError> {
        let api = Destination::new(&self.api_url)?
            .with_secret_in_path("bot", &self.token)?
            .with_polls("/getUpdates")
            .with_answer("/setWebhook", refusal());
        let api = LEFT_OUT
            .iter()
            .fold(api, |api, method| api.with_answer(*method, done()));
        let api = DONE_BEFORE.iter().fold(api, |api, (method, error)| {
            let sign = DoneBefore::starting(*method, "description", *error);
            api.with_done_before(sign, done())
        });
        Ok(others.with("api.telegram.org", api))
    }
}

fn done() -> RecordedResponse {
    answer(200, json!({ "ok": true, "result": true }).to_string())
}

fn refusal() -> RecordedResponse {
    let why = "Bad Request: Lenticel receives the updates, so the bot has to use getUpdates";
    let body = json!({ "ok": false, "error_code": 400, "description": why });
    answer(400, body.to_string())
}

fn answer(status: u16, body: String) -> RecordedResponse {
    let json = ("content-type".to_owned(), b"application/json".to_vec());
    RecordedResponse::new(status, vec![json], body.into_bytes())
}

impl fmt::Debug for Telegram {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Telegram")
            .field("api_url", &self.api_url)
            .finish_non_exhaustive()
    }
}

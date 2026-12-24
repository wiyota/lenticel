//! Twitch as the service that sends events.

mod ear;
mod guests;
mod line;
mod name;

use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use lenticel_core::{Board, RecordedResponse};
use lenticel_http::{Destination, DestinationError, Destinations, DoneBefore};
use lenticel_ws::twitch::{Credentials, Login, Upstream};
use serde_json::{Value, json};

use self::ear::{Ear, SharedBoard};
use self::line::TwitchSource;
use crate::worker::Stopped;

/// The host of the program's connection for events.
const EVENTS: &str = "eventsub.wss.twitch.tv";
/// Where the program subscribes.
const SUBSCRIPTIONS: &str = "/helix/eventsub/subscriptions";

/// A bot on Twitch that gets its events over `EventSub`'s WebSocket.
///
/// Twitch sends an event once and never again. If several runners share the worker's Plot, each one
/// should have a [board](Self::with_board), so that all of them listen.
#[derive(Clone)]
pub struct Twitch {
    credentials: Credentials,
    api_url: String,
    id_url: String,
    events_url: String,
    board: Option<SharedBoard>,
    /// Shared by all clones, so that there is one connection.
    ear: Arc<Mutex<Option<Arc<Ear>>>>,
}

impl Twitch {
    /// The bot of these credentials, which the program itself never sees, except for the id of the
    /// app.
    #[must_use]
    pub fn new(credentials: Credentials) -> Self {
        Self {
            credentials,
            api_url: "https://api.twitch.tv".to_owned(),
            id_url: "https://id.twitch.tv".to_owned(),
            events_url: format!("wss://{EVENTS}/ws"),
            board: None,
            ear: Arc::default(),
        }
    }

    /// Uses another Twitch, such as one for tests, at `url` in place of all its hosts. That takes
    /// connections for events at `/ws`.
    #[must_use]
    pub fn at(mut self, url: impl Into<String>) -> Self {
        self.api_url = url.into();
        self.id_url.clone_from(&self.api_url);
        let host = self.api_url.trim_end_matches('/');
        let ws = host.replacen("http", "ws", 1);
        self.events_url = format!("{ws}/ws");
        self
    }

    /// Tells the other runners of the worker over `board` what this one hears. It has to be the one
    /// next to the worker's Plot.
    ///
    /// Calls to it block a thread of their own.
    #[must_use]
    pub fn with_board(mut self, board: impl Board + Send + 'static) -> Self {
        self.board = Some(Arc::new(Mutex::new(board)));
        self
    }

    /// Begins to listen, unless this or a clone does so already.
    pub(crate) fn listen(&self) -> Result<(), Stopped> {
        self.ear().map(drop)
    }

    fn ear(&self) -> Result<Arc<Ear>, Stopped> {
        let mut slot = self.ear.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(ear) = slot.as_ref() {
            return Ok(Arc::clone(ear));
        }
        let login = Login::new(&self.id_url, self.credentials.clone());
        let login = login.map_err(|error| Stopped::Unusable(error.to_string()))?;
        let login = Arc::new(login);
        let upstream = Upstream::new(&self.events_url, &self.api_url, Arc::clone(&login));
        let ear = Arc::new(Ear::open(login, upstream, self.board.clone()));
        *slot = Some(Arc::clone(&ear));
        drop(slot);
        Ok(ear)
    }

    pub(crate) fn source(&self) -> Result<TwitchSource, Stopped> {
        Ok(TwitchSource::new(self.ear()?.own()))
    }

    /// Without these the program can do nothing.
    pub(crate) fn urls(&self) -> [&str; 3] {
        [&self.api_url, &self.id_url, &self.events_url]
    }

    pub(crate) fn token(&self) -> &str {
        self.credentials.refresh_token()
    }

    /// Twitch's API, and where its tokens come from. The runner takes care of those, so the program
    /// always gets the same one.
    pub(crate) fn add_to(&self, others: Destinations) -> Result<Destinations, DestinationError> {
        let ear = Arc::clone(&self.ear);
        let bearer = move || {
            let ear = ear.lock().unwrap_or_else(PoisonError::into_inner).clone();
            Some(format!("Bearer {}", ear?.login().last()?))
        };
        // Twitch drops a message that is the same as one of the last seconds.
        let sent = json!({ "data": [{ "message_id": "", "is_sent": true, "drop_reason": null }] });
        let sent_before = DoneBefore::new(
            "/helix/chat/messages",
            "/data/0/drop_reason/code",
            "msg_duplicate",
        );
        let api = Destination::new(&self.api_url)?
            .with_header("client-id", self.credentials.client_id())?
            .with_live_header("authorization", bearer.clone())?
            .with_left(SUBSCRIPTIONS)
            .with_done_before(sent_before, answer(200, &sent));
        let token = json!({
            "access_token": "lenticel", "refresh_token": "lenticel", "token_type": "bearer",
            "expires_in": 14_400, "scope": [],
        });
        let id = Destination::new(&self.id_url)?
            .with_live_header("authorization", bearer)?
            .with_answer("/oauth2/token", answer(200, &token))
            .with_answer("/oauth2/revoke", answer(200, &Value::Null));
        Ok(others.with("api.twitch.tv", api).with("id.twitch.tv", id))
    }
}

fn answer(status: u16, body: &Value) -> RecordedResponse {
    let header = |name: &str, value: &str| (name.to_owned(), value.as_bytes().to_vec());
    // Libraries send nothing more until they know that they may.
    let mut headers = vec![
        header("ratelimit-limit", "800"),
        header("ratelimit-remaining", "799"),
        header("ratelimit-reset", "0"),
    ];
    if body.is_null() {
        return RecordedResponse::new(status, headers, Vec::new());
    }
    headers.push(header("content-type", "application/json"));
    RecordedResponse::new(status, headers, body.to_string().into_bytes())
}

impl fmt::Debug for Twitch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Twitch")
            .field("credentials", &self.credentials)
            .field("api_url", &self.api_url)
            .finish_non_exhaustive()
    }
}

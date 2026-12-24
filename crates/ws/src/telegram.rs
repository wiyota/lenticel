//! Long polling of Telegram's Bot API.
//!
//! Telegram keeps the updates of a bot, for a day at most, until it is asked for later ones: that
//! says that the former arrived. So the runner has to keep an update before it asks for the next.
//! It needs no session for that, and one that was replaced can only confirm what is kept.

use std::fmt;
use std::time::Duration;

use http_body_util::{BodyExt as _, Full, Limited};
use hyper::Request;
use hyper::header::CONTENT_TYPE;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Map, Value};
use tokio::time::timeout;

use crate::client::{Client, client, jittered};

/// How long Telegram may wait for an update.
const HOLD: u64 = 50;
/// Longest wait for its answer.
const PATIENCE: Duration = Duration::from_secs(HOLD.saturating_add(10));
/// A hundred updates, of which each is far smaller than a megabyte.
const LARGEST_ANSWER: usize = 64 * 1024 * 1024;
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

/// One update, as Telegram wrote it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Update {
    id: u64,
    text: String,
}

impl Update {
    /// `text` as an update.
    ///
    /// # Errors
    ///
    /// If it is not one.
    pub fn read(text: &str) -> Result<Self, serde_json::Error> {
        let Head { update_id } = serde_json::from_str(text)?;
        Ok(Self {
            id: update_id,
            text: text.to_owned(),
        })
    }

    /// Its place among the updates of the bot.
    #[must_use]
    pub const fn id(&self) -> u64 {
        self.id
    }

    /// The whole update.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }
}

#[derive(Deserialize)]
struct Head {
    update_id: u64,
}

/// Which updates to ask for.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Wanted {
    after: Option<u64>,
    kinds: Option<Value>,
}

impl Wanted {
    /// Those after the one with the id `last`. That and all before are forgotten. Without it, all that
    /// Telegram still has.
    #[must_use]
    pub const fn after(mut self, last: Option<u64>) -> Self {
        self.after = last;
        self
    }

    /// Only those of `kinds`, a list of names. Without it, those that were asked for the last time.
    #[must_use]
    pub fn of(mut self, kinds: Option<Value>) -> Self {
        self.kinds = kinds;
        self
    }

    fn body(self) -> String {
        let mut body = Map::from_iter([("timeout".to_owned(), Value::from(HOLD))]);
        if let Some(last) = self.after {
            let _absent = body.insert("offset".to_owned(), last.saturating_add(1).into());
        }
        if let Some(kinds) = self.kinds {
            let _absent = body.insert("allowed_updates".to_owned(), kinds);
        }
        Value::Object(body).to_string()
    }
}

/// Why there are no updates.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AskError {
    /// Telegram does not know the bot.
    Refused(String),
    /// It may work after this pause.
    Broken(String, Duration),
}

impl fmt::Display for AskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(why) => write!(f, "Telegram refuses the bot: {why}"),
            Self::Broken(why, pause) => write!(f, "{why}, again in {pause:?}"),
        }
    }
}

impl std::error::Error for AskError {}

/// One bot's way to Telegram.
#[derive(Clone)]
pub struct Upstream {
    client: Client,
    base: String,
    pause: Duration,
}

impl fmt::Debug for Upstream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The address has the token in it.
        f.debug_struct("Upstream").finish_non_exhaustive()
    }
}

/// What every method answers.
#[derive(Deserialize)]
struct Answer<'a> {
    #[serde(borrow, default)]
    result: Option<&'a RawValue>,
    #[serde(default)]
    error_code: u16,
    #[serde(default)]
    description: String,
    #[serde(default)]
    parameters: Parameters,
}

#[derive(Default, Deserialize)]
struct Parameters {
    #[serde(default)]
    retry_after: Option<u64>,
}

impl Upstream {
    /// The bot with `token` at the Telegram of `api_url`, such as `https://api.telegram.org`.
    ///
    /// # Errors
    ///
    /// If TLS cannot be set up.
    pub fn new(api_url: &str, token: &str) -> Result<Self, rustls::Error> {
        Ok(Self {
            client: client()?,
            base: format!("{}/bot{token}", api_url.trim_end_matches('/')),
            pause: FIRST_PAUSE,
        })
    }

    /// Asks once for the updates that are `wanted`, and waits a while if there are none.
    ///
    /// An update may be forgotten once a later one is asked for, so each has to be kept before.
    ///
    /// # Errors
    ///
    /// Returns [`AskError`]. The pauses in it get longer until updates arrive.
    pub async fn updates(&mut self, wanted: Wanted) -> Result<Vec<Update>, AskError> {
        let answer = self.ask("getUpdates", wanted.body()).await?;
        let raw: Vec<&RawValue> = self.read(&answer).await?;
        let updates: Result<Vec<_>, _> = raw.iter().map(|raw| Update::read(raw.get())).collect();
        let updates = updates.map_err(|error| self.broken(error))?;
        self.pause = FIRST_PAUSE;
        Ok(updates)
    }

    async fn ask(&mut self, method: &str, body: String) -> Result<Vec<u8>, AskError> {
        let request = Request::post(format!("{}/{method}", self.base))
            .header(CONTENT_TYPE, "application/json")
            .body(Full::from(body))
            .map_err(|error| AskError::Refused(error.to_string()))?;
        let client = self.client.clone();
        let exchange = async {
            let response = client.request(request).await.map_err(|e| e.to_string())?;
            let answer = Limited::new(response.into_body(), LARGEST_ANSWER);
            let answer = answer.collect().await.map_err(|error| error.to_string())?;
            Ok::<_, String>(answer.to_bytes().to_vec())
        };
        match timeout(PATIENCE, exchange).await {
            Ok(Ok(answer)) => Ok(answer),
            Ok(Err(error)) => Err(self.broken(error)),
            Err(elapsed) => Err(self.broken(elapsed)),
        }
    }

    async fn read<'a>(&mut self, answer: &'a [u8]) -> Result<Vec<&'a RawValue>, AskError> {
        let answer: Answer<'a> = serde_json::from_slice(answer).map_err(|e| self.broken(e))?;
        if let Some(result) = answer.result {
            return serde_json::from_str(result.get()).map_err(|error| self.broken(error));
        }
        let why = answer.description;
        match answer.error_code {
            401 | 404 => Err(AskError::Refused(why)),
            // Telegram sends the updates to a webhook, or an earlier runner still asks.
            409 if why.contains("webhook") => {
                tracing::warn!("removing the bot's webhook");
                let _removed = self.ask("deleteWebhook", "{}".to_owned()).await?;
                Err(self.broken(why))
            }
            _ => {
                let asked = Duration::from_secs(answer.parameters.retry_after.unwrap_or(0));
                Err(AskError::Broken(why, asked.max(self.next_pause())))
            }
        }
    }

    fn broken(&mut self, why: impl fmt::Display) -> AskError {
        AskError::Broken(why.to_string(), self.next_pause())
    }

    fn next_pause(&mut self) -> Duration {
        let pause = jittered(self.pause);
        self.pause = self.pause.saturating_mul(2).min(LONGEST_PAUSE);
        pause
    }
}

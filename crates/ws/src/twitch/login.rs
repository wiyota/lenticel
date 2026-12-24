//! Access to Twitch's API.

use std::fmt;
use std::time::Duration;

use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{Request, StatusCode};
use serde::Deserialize;
use tokio::sync::{Mutex, watch};
use tokio::time::{Instant, timeout};
use url::form_urlencoded;

use crate::client::{Client, client};

/// Longest wait for a token.
const PATIENCE: Duration = Duration::from_secs(10);
/// How long before its end a token is replaced.
const MARGIN: Duration = Duration::from_secs(600);
/// More than any answer with a token.
const LARGEST_ANSWER: usize = 65_536;

/// What an app needs to act for a user who allowed it.
#[derive(Clone)]
pub struct Credentials {
    client_id: String,
    client_secret: String,
    refresh_token: String,
}

impl Credentials {
    /// The app with this id and secret, and the refresh token that Twitch gave it for the user.
    ///
    /// The app has to be a confidential one. The refresh tokens of public ones work only once.
    #[must_use]
    pub fn new(
        client_id: impl Into<String>,
        client_secret: impl Into<String>,
        refresh_token: impl Into<String>,
    ) -> Self {
        Self {
            client_id: client_id.into(),
            client_secret: client_secret.into(),
            refresh_token: refresh_token.into(),
        }
    }

    /// The id of the app, which is no secret.
    #[must_use]
    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// What proves the user's consent.
    #[must_use]
    pub fn refresh_token(&self) -> &str {
        &self.refresh_token
    }
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

/// Why there is no token.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoginError {
    /// Twitch refuses the credentials, with this message.
    Refused(String),
    /// It may work later.
    Broken(String),
}

impl fmt::Display for LoginError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(why) => write!(f, "Twitch refuses the credentials: {why}"),
            Self::Broken(why) => write!(f, "no token from Twitch: {why}"),
        }
    }
}

impl std::error::Error for LoginError {}

#[derive(Debug, Clone)]
struct Token {
    text: String,
    until: Option<Instant>,
}

/// The access token of one user, which is replaced before it ends.
#[derive(Debug)]
pub struct Login {
    url: String,
    credentials: Credentials,
    client: Client,
    /// Held while a token is asked for, so that only one is.
    refresh_token: Mutex<String>,
    current: watch::Sender<Option<Token>>,
}

impl Login {
    /// Asks the Twitch at `url`, such as `https://id.twitch.tv`.
    ///
    /// # Errors
    ///
    /// Returns [`LoginError::Broken`] if TLS cannot be used.
    pub fn new(url: impl Into<String>, credentials: Credentials) -> Result<Self, LoginError> {
        Ok(Self {
            url: url.into(),
            refresh_token: Mutex::new(credentials.refresh_token.clone()),
            credentials,
            client: client().map_err(broken)?,
            current: watch::Sender::new(None),
        })
    }

    /// The app and its user.
    #[must_use]
    pub const fn credentials(&self) -> &Credentials {
        &self.credentials
    }

    /// The last token, though it may be over. Asks nobody.
    #[must_use]
    pub fn last(&self) -> Option<String> {
        self.current.borrow().as_ref().map(|t| t.text.clone())
    }

    /// A token that is not over yet, or a new one.
    ///
    /// # Errors
    ///
    /// Returns [`LoginError`] if a new one is needed and Twitch gives none.
    pub async fn token(&self) -> Result<String, LoginError> {
        self.other_than(None).await
    }

    /// A token other than `refused`, which Twitch did not take.
    ///
    /// # Errors
    ///
    /// Returns [`LoginError`] if Twitch gives none.
    pub async fn instead_of(&self, refused: &str) -> Result<String, LoginError> {
        self.other_than(Some(refused)).await
    }

    fn usable(&self, refused: Option<&str>) -> Option<String> {
        let token = self.current.borrow().clone()?;
        let is_over = token.until.is_some_and(|until| until <= Instant::now());
        (!is_over && Some(token.text.as_str()) != refused).then_some(token.text)
    }

    async fn other_than(&self, refused: Option<&str>) -> Result<String, LoginError> {
        if let Some(token) = self.usable(refused) {
            return Ok(token);
        }
        let mut refresh_token = self.refresh_token.lock().await;
        // Another caller may have got one meanwhile.
        if let Some(token) = self.usable(refused) {
            return Ok(token);
        }
        let asked = timeout(PATIENCE, self.ask(&refresh_token)).await;
        let answer = asked.map_err(broken)??;
        if let Some(next) = answer.refresh_token.filter(|next| *next != *refresh_token) {
            tracing::warn!("Twitch changed the refresh token: save a new one for the next start");
            *refresh_token = next;
        }
        drop(refresh_token);
        let life = Duration::from_secs(answer.expires_in).saturating_sub(MARGIN);
        let text = answer.access_token;
        let _former = self.current.send_replace(Some(Token {
            text: text.clone(),
            until: Instant::now().checked_add(life.max(PATIENCE)),
        }));
        Ok(text)
    }

    async fn ask(&self, refresh_token: &str) -> Result<Answer, LoginError> {
        let form = form_urlencoded::Serializer::new(String::new())
            .append_pair("client_id", &self.credentials.client_id)
            .append_pair("client_secret", &self.credentials.client_secret)
            .append_pair("grant_type", "refresh_token")
            .append_pair("refresh_token", refresh_token)
            .finish();
        let request = Request::post(format!("{}/oauth2/token", self.url.trim_end_matches('/')))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Full::from(form))
            .map_err(broken)?;
        let response = self.client.request(request).await.map_err(broken)?;
        let status = response.status();
        let body = Limited::new(response.into_body(), LARGEST_ANSWER);
        let body = body.collect().await.map_err(broken)?.to_bytes();
        match status {
            StatusCode::OK => serde_json::from_slice(&body).map_err(broken),
            StatusCode::BAD_REQUEST | StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                let why = String::from_utf8_lossy(&body).into_owned();
                Err(LoginError::Refused(why))
            }
            _ => Err(LoginError::Broken(format!("status {status}"))),
        }
    }
}

fn broken(error: impl fmt::Display) -> LoginError {
    LoginError::Broken(error.to_string())
}

/// Answer with a new token.
#[derive(Deserialize)]
struct Answer {
    access_token: String,
    #[serde(default)]
    expires_in: u64,
    refresh_token: Option<String>,
}

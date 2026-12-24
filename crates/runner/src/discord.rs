//! Discord as the service that sends events.

mod line;
mod source;

use std::fmt;

use lenticel_core::RecordedResponse;
use lenticel_http::{Destination, DestinationError, Destinations, NonceField};

use self::source::DiscordSource;

/// The address of the Gateway that the program is given. Any would do: the hook redirects it.
const GATEWAY: &str = "wss://gateway.discord.gg";

/// A bot on Discord.
#[derive(Clone)]
pub struct Discord {
    token: String,
    gateway_url: String,
    api_url: String,
}

impl Discord {
    /// The bot with `token`, which the program itself never sees.
    #[must_use]
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            gateway_url: GATEWAY.to_owned(),
            api_url: "https://discord.com".to_owned(),
        }
    }

    /// Uses another Discord, such as one for tests.
    #[must_use]
    pub fn at(mut self, gateway_url: impl Into<String>, api_url: impl Into<String>) -> Self {
        self.gateway_url = gateway_url.into();
        self.api_url = api_url.into();
        self
    }

    pub(crate) fn source(&self) -> DiscordSource {
        DiscordSource::new(self.token.clone(), self.gateway_url.clone())
    }

    /// Without these the program can do nothing.
    pub(crate) fn urls(&self) -> [&str; 2] {
        [&self.gateway_url, &self.api_url]
    }

    pub(crate) fn token(&self) -> &str {
        &self.token
    }

    /// Discord's API, except for the address of the Gateway: asking for that
    /// each time the program starts would tell nothing new.
    pub(crate) fn add_to(&self, others: Destinations) -> Result<Destinations, DestinationError> {
        let body = serde_json::json!({
            "url": GATEWAY,
            "shards": 1,
            "session_start_limit": {
                "total": 1000, "remaining": 1000, "reset_after": 0, "max_concurrency": 1,
            },
        });
        let json = ("content-type".to_owned(), b"application/json".to_vec());
        let answer = RecordedResponse::new(200, vec![json], body.to_string().into_bytes());
        let discord = Destination::new(&self.api_url)?
            .with_header("authorization", &format!("Bot {}", self.token))?
            .with_answer("/api/v10/gateway/bot", answer)
            .with_nonce(NonceField::new("/messages", "nonce").switched_on_by("enforce_nonce"));
        Ok(others.with("discord.com", discord))
    }
}

impl fmt::Debug for Discord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Discord")
            .field("gateway_url", &self.gateway_url)
            .field("api_url", &self.api_url)
            .finish_non_exhaustive()
    }
}

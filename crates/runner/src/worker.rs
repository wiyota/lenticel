//! Starts the program again and again.

use std::fmt;
use std::future::pending;
use std::time::Duration;

use lenticel_core::{
    AmbiguousPolicy, EffectSlot, Generation, OpenedTurn, PlotError, PlotStore, RecordedResponse,
    TurnId,
};
use lenticel_http::{Destination, DestinationError, Destinations, NonceField, TurnEffects};
use lenticel_ws::discord::{LinkError, Stopped as SessionStopped};
use tokio::time::sleep;

use crate::control::Seed;
use crate::guest::{Guest, Program};
use crate::life::{Death, Life};
use crate::path::Service;
use crate::source::Source;

const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);

/// What to do about an event that failed as often as it may.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailedEvent {
    /// Give it up, log an error and go on with the next one. What the program already sent
    /// for it stays.
    Skip,
    /// Stop the runner with [`Stopped::Quarantined`], for an operator to look at it.
    Stop,
}

/// Whether the requests of a turn go on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Requests {
    Going,
    /// One waits for another that an earlier attempt sent.
    Held,
}

/// A Discord bot and the limits it runs under.
#[derive(Clone)]
pub struct DiscordWorker {
    program: Program,
    token: String,
    gateway_url: String,
    api_url: String,
    services: Destinations,
    policy: AmbiguousPolicy,
    max_attempts: u32,
    on_failure: FailedEvent,
    turn_timeout: Duration,
    hold_timeout: Duration,
}

impl DiscordWorker {
    /// `program` as the bot with `token`, which the program itself never sees.
    ///
    /// By default a request that may or may not have been sent stops the
    /// runner, an event is tried 5 times, and a turn may be silent for 5 minutes,
    /// or for 30 seconds if it does not repeat what an earlier attempt sent.
    #[must_use]
    pub fn new(program: Program, token: impl Into<String>) -> Self {
        Self {
            program,
            token: token.into(),
            gateway_url: "wss://gateway.discord.gg".to_owned(),
            api_url: "https://discord.com".to_owned(),
            services: Destinations::new(),
            policy: AmbiguousPolicy::Halt,
            max_attempts: 5,
            on_failure: FailedEvent::Skip,
            turn_timeout: Duration::from_secs(300),
            hold_timeout: Duration::from_secs(30),
        }
    }

    /// Uses another Discord, such as one for tests.
    #[must_use]
    pub fn at(mut self, gateway_url: impl Into<String>, api_url: impl Into<String>) -> Self {
        self.gateway_url = gateway_url.into();
        self.api_url = api_url.into();
        self
    }

    /// What to do about a request that may or may not have been sent.
    ///
    /// Messages to a channel carry a nonce by which Discord recognizes a second
    /// one for a few minutes, so sending those again is safe if the runner is
    /// back by then. Other requests, such as reactions or edits, have none.
    /// The nonce replaces the program's own.
    #[must_use]
    pub const fn on_ambiguity(mut self, policy: AmbiguousPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// How often an event is delivered before it counts as failed.
    #[must_use]
    pub const fn max_attempts(mut self, attempts: u32) -> Self {
        self.max_attempts = attempts;
        self
    }

    /// What to do about an event that failed as often as it may. By default it is skipped.
    #[must_use]
    pub const fn on_failure(mut self, choice: FailedEvent) -> Self {
        self.on_failure = choice;
        self
    }

    pub(crate) const fn failed_event(&self) -> FailedEvent {
        self.on_failure
    }

    /// How long a turn may go without a request before the program is killed.
    #[must_use]
    pub const fn turn_timeout(mut self, timeout: Duration) -> Self {
        self.turn_timeout = timeout;
        self
    }

    /// How long a turn that runs again may go without a request while a new one waits for those
    /// of the earlier attempt. The program is killed then, because it probably took another path.
    #[must_use]
    pub const fn hold_timeout(mut self, timeout: Duration) -> Self {
        self.hold_timeout = timeout;
        self
    }

    /// Without these the program can do nothing.
    pub(crate) fn needed(&self) -> Result<Vec<Service>, Stopped> {
        let at = |url: &String| {
            Service::at(url).ok_or_else(|| Stopped::Unusable(format!("not a URL: {url}")))
        };
        [&self.gateway_url, &self.api_url]
            .into_iter()
            .map(at)
            .collect()
    }

    pub(crate) fn start(&self, ports: Vec<(&str, String)>) -> std::io::Result<Guest> {
        self.program.start(ports)
    }

    /// Sends the program's requests for `host` to `service`, and records them like those to Discord.
    ///
    /// For services whose answers shape what the program does, such as an API of
    /// a language model. Requests to any other host leave the program directly,
    /// and an event that is handled again repeats them.
    #[must_use]
    pub fn with_service(mut self, host: &str, service: Destination) -> Self {
        self.services = self.services.with(host, service);
        self
    }

    /// Discord's API, except for the address of the Gateway: asking for that
    /// each time the program starts would tell nothing new.
    pub(crate) fn destinations(&self, gateway: &str) -> Result<Destinations, DestinationError> {
        let body = serde_json::json!({
            "url": gateway,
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
        Ok(self.services.clone().with("discord.com", discord))
    }

    /// Starts tracking the requests of a turn, unless its event failed too often.
    pub(crate) fn effects(
        &self,
        generation: Generation,
        opened: &OpenedTurn,
        event: &str,
    ) -> Option<TurnEffects> {
        (opened.attempts() <= self.max_attempts)
            .then(|| TurnEffects::new(generation, opened, self.policy).for_event(event.as_bytes()))
    }

    /// What the program draws random values from while it handles `event`.
    pub(crate) fn seed(&self, event: &str) -> Seed {
        Seed::of(&self.token, event.as_bytes())
    }

    /// How long an open turn may be silent.
    pub(crate) fn longest_silence(&self, requests: Requests) -> Duration {
        match requests {
            Requests::Going => self.turn_timeout,
            Requests::Held => self.hold_timeout.min(self.turn_timeout),
        }
    }
}

impl fmt::Debug for DiscordWorker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DiscordWorker")
            .field("program", &self.program)
            .field("gateway_url", &self.gateway_url)
            .field("api_url", &self.api_url)
            .finish_non_exhaustive()
    }
}

/// Why [`run`] returned. The program is dead in every case.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stopped {
    /// It was asked to.
    Asked,
    /// Another runner owns the Plot now.
    Superseded,
    /// Discord refuses the bot, with this close code.
    Refused(u16),
    /// The event of this turn failed too often. An operator has to skip it.
    Quarantined(TurnId),
    /// This request may or may not have been sent, and the policy is to stop.
    Ambiguous(EffectSlot),
    /// The Plot cannot be claimed.
    Plot(PlotError),
    /// The settings or the saved session cannot be used.
    Unusable(String),
}

impl fmt::Display for Stopped {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Asked => f.write_str("the runner was asked to stop"),
            Self::Superseded => f.write_str("another runner owns the Plot now"),
            Self::Refused(code) => write!(f, "Discord refuses the bot (close code {code})"),
            Self::Quarantined(turn) => write!(f, "the event of {turn} failed too often"),
            Self::Ambiguous(slot) => write!(f, "it is unknown whether this was sent: {slot}"),
            Self::Plot(error) => write!(f, "cannot claim the Plot: {error}"),
            Self::Unusable(why) => f.write_str(why),
        }
    }
}

impl std::error::Error for Stopped {}

impl From<DestinationError> for Stopped {
    fn from(error: DestinationError) -> Self {
        Self::Unusable(error.to_string())
    }
}

impl From<LinkError> for Stopped {
    fn from(error: LinkError) -> Self {
        Self::Unusable(error.to_string())
    }
}

impl From<Option<SessionStopped>> for Stopped {
    fn from(stopped: Option<SessionStopped>) -> Self {
        match stopped {
            Some(SessionStopped::Refused { code }) => Self::Refused(code),
            Some(_) | None => Self::Unusable("the Discord session ended".to_owned()),
        }
    }
}

/// Runs `worker` until something needs an operator.
///
/// Calls to `store` block, so it should answer quickly.
pub async fn run(store: &mut impl PlotStore, worker: &DiscordWorker) -> Stopped {
    run_until(store, worker, &mut pending()).await
}

/// [`run`], or until `asked` is over. The answers to requests on their way are kept then, so that
/// the next runner need not send those again.
pub(crate) async fn run_until(
    store: &mut impl PlotStore,
    worker: &DiscordWorker,
    asked: &mut (impl Future<Output = ()> + Unpin),
) -> Stopped {
    let mut source = Source::new(worker.token.clone(), worker.gateway_url.clone());
    let mut pause = FIRST_PAUSE;
    loop {
        let snapshot = match store.claim() {
            Ok(snapshot) => snapshot,
            Err(error) => return Stopped::Plot(error),
        };
        let before = snapshot.input_pos();
        let (position, death) = Life::new(worker, snapshot)
            .run(store, &mut source, asked)
            .await;
        match death {
            Death::Final(stopped) => return stopped,
            Death::Restart(reason) => tracing::warn!(%reason, "starting the program again"),
        }
        pause = if position > before {
            FIRST_PAUSE
        } else {
            pause.saturating_mul(2).min(LONGEST_PAUSE)
        };
        tokio::select! {
            () = sleep(pause) => {}
            () = &mut *asked => return Stopped::Asked,
        }
    }
}

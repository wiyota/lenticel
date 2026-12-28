//! Starts the program again and again.

use std::fmt;
use std::future::pending;
use std::time::Duration;

use lenticel_core::{
    AmbiguousPolicy, EffectSlot, Generation, OpenedTurn, PlotError, PlotStore, TurnId,
};
use lenticel_http::{Destination, DestinationError, Destinations, TurnEffects};
use lenticel_ws::discord::LinkError;
use tokio::net::TcpListener;
use tokio::time::sleep;

use crate::control::Seed;
use crate::death::Death;
use crate::discord::Discord;
use crate::front::Front;
use crate::guest::{Guest, Program};
use crate::life::live;
use crate::line::Source;
use crate::path::Service;
use crate::quiet::{Quiet, Silence};
use crate::slack::Slack;
use crate::telegram::Telegram;
use crate::twitch::Twitch;

const FIRST_PAUSE: Duration = Duration::from_millis(100);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);
/// Largest reply to a job, unless [`Worker::largest_reply`] says otherwise.
const LARGEST_REPLY: usize = 1024 * 1024;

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

/// Where the events of a worker come from.
#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum Platform {
    /// A bot on Discord.
    Discord(Discord),
    /// An app on Slack.
    Slack(Slack),
    /// A bot on Telegram.
    Telegram(Telegram),
    /// A bot on Twitch.
    Twitch(Twitch),
    /// None. The program only takes jobs.
    Quiet(Quiet),
}

impl From<Discord> for Platform {
    fn from(discord: Discord) -> Self {
        Self::Discord(discord)
    }
}

impl From<Slack> for Platform {
    fn from(slack: Slack) -> Self {
        Self::Slack(slack)
    }
}

impl From<Telegram> for Platform {
    fn from(telegram: Telegram) -> Self {
        Self::Telegram(telegram)
    }
}

impl From<Twitch> for Platform {
    fn from(twitch: Twitch) -> Self {
        Self::Twitch(twitch)
    }
}

impl From<Quiet> for Platform {
    fn from(quiet: Quiet) -> Self {
        Self::Quiet(quiet)
    }
}

/// What a worker does about the jobs in its Plot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Jobs {
    /// They wait.
    Left,
    /// The program gets them.
    Handed,
}

/// A program, the service whose events it handles, and the limits it runs under.
#[derive(Debug, Clone)]
pub struct Worker {
    program: Program,
    platform: Platform,
    services: Destinations,
    policy: AmbiguousPolicy,
    max_attempts: u32,
    on_failure: FailedEvent,
    turn_timeout: Duration,
    hold_timeout: Duration,
    jobs: Jobs,
    largest_reply: usize,
}

impl Worker {
    /// `program` as the one that handles the events of `platform`.
    ///
    /// By default a request that may or may not have been sent stops the
    /// runner, an event is tried 5 times, and a turn may be silent for 5 minutes,
    /// or for 30 seconds if it does not repeat what an earlier attempt sent. Jobs are left alone,
    /// unless `platform` is [`Quiet`].
    #[must_use]
    pub fn new(program: Program, platform: impl Into<Platform>) -> Self {
        let platform = platform.into();
        let jobs = match platform {
            Platform::Quiet(_) => Jobs::Handed,
            Platform::Discord(_)
            | Platform::Slack(_)
            | Platform::Telegram(_)
            | Platform::Twitch(_) => Jobs::Left,
        };
        Self {
            program,
            platform,
            services: Destinations::new(),
            policy: AmbiguousPolicy::Halt,
            max_attempts: 5,
            on_failure: FailedEvent::Skip,
            turn_timeout: Duration::from_secs(300),
            hold_timeout: Duration::from_secs(30),
            jobs,
            largest_reply: LARGEST_REPLY,
        }
    }

    /// What to do about a request that may or may not have been sent.
    ///
    /// Messages to a Discord channel carry a nonce by which Discord recognizes a second
    /// one for a few minutes, so sending those again is safe if the runner is
    /// back by then. Other requests, such as reactions or edits, have none, nor has any to
    /// Slack, Telegram or Twitch.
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

    /// Hands the program the [jobs](lenticel_core::Jobs) in its Plot too, one per turn and in turns
    /// with the events.
    ///
    /// The payload of each is a [`JobRequest`](lenticel_http::JobRequest). The program gets it
    /// with an HTTP server of its own, which has to listen on this machine at the port in the
    /// environment variable `PORT`. Its response, whatever the status, is the end of the job, as a
    /// [`JobReply`](lenticel_http::JobReply). All that reaches this server belongs to the
    /// open turn, so nothing else should call it.
    ///
    /// A job that failed as often as an event may is always given up, because whoever left it
    /// learns that.
    #[must_use]
    pub const fn with_jobs(mut self) -> Self {
        self.jobs = Jobs::Handed;
        self
    }

    /// Longest body of a reply to a job, in bytes. A longer one is replaced by an error. It is
    /// 1 MiB by default.
    #[must_use]
    pub const fn largest_reply(mut self, bytes: usize) -> Self {
        self.largest_reply = bytes;
        self
    }

    /// The server of the program that takes jobs, if it does, and what keeps its port until the
    /// program starts.
    pub(crate) async fn front(&self) -> std::io::Result<Option<(Front, TcpListener)>> {
        match self.jobs {
            Jobs::Left => Ok(None),
            Jobs::Handed => Front::reserve(self.largest_reply).await.map(Some),
        }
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
        let at = |url: &str| {
            Service::at(url).ok_or_else(|| Stopped::Unusable(format!("not a URL: {url}")))
        };
        match &self.platform {
            Platform::Discord(discord) => discord.urls().into_iter().map(at).collect(),
            Platform::Slack(slack) => slack.urls().into_iter().map(at).collect(),
            Platform::Telegram(telegram) => telegram.urls().into_iter().map(at).collect(),
            Platform::Twitch(twitch) => twitch.urls().into_iter().map(at).collect(),
            Platform::Quiet(_) => Ok(Vec::new()),
        }
    }

    /// Begins to listen to a service that sends an event only once, though another runner may have
    /// the Plot.
    pub(crate) fn listen(&self) -> Result<(), Stopped> {
        match &self.platform {
            Platform::Twitch(twitch) => twitch.listen(),
            Platform::Discord(_)
            | Platform::Slack(_)
            | Platform::Telegram(_)
            | Platform::Quiet(_) => Ok(()),
        }
    }

    pub(crate) fn start(&self, ports: Vec<(&str, String)>) -> std::io::Result<Guest> {
        self.program.start(ports)
    }

    /// Sends the program's requests for `host` to `service`, and records them like those to the platform.
    ///
    /// For services whose answers shape what the program does, such as an API of
    /// a language model. Requests to any other host leave the program directly,
    /// and an event that is handled again repeats them.
    #[must_use]
    pub fn with_service(mut self, host: &str, service: Destination) -> Self {
        self.services = self.services.with(host, service);
        self
    }

    /// Every service whose requests are recorded.
    pub(crate) fn destinations(&self) -> Result<Destinations, DestinationError> {
        match &self.platform {
            Platform::Discord(discord) => discord.add_to(self.services.clone()),
            Platform::Slack(slack) => slack.add_to(self.services.clone()),
            Platform::Telegram(telegram) => telegram.add_to(self.services.clone()),
            Platform::Twitch(twitch) => twitch.add_to(self.services.clone()),
            Platform::Quiet(_) => Ok(self.services.clone()),
        }
    }

    /// Starts tracking the requests of a turn, unless its event failed too often.
    pub(crate) fn effects(
        &self,
        generation: Generation,
        opened: &OpenedTurn,
        event: &[u8],
    ) -> Option<TurnEffects> {
        (opened.attempts() <= self.max_attempts)
            .then(|| TurnEffects::new(generation, opened, self.policy).for_event(event))
    }

    /// What the program draws random values from while it handles `event`.
    pub(crate) fn seed(&self, event: &[u8]) -> Seed {
        let token = match &self.platform {
            Platform::Discord(discord) => discord.token(),
            Platform::Slack(slack) => slack.token(),
            Platform::Telegram(telegram) => telegram.token(),
            Platform::Twitch(twitch) => twitch.token(),
            Platform::Quiet(quiet) => quiet.secret(),
        };
        Seed::of(token, event)
    }

    /// How long an open turn may be silent.
    pub(crate) fn longest_silence(&self, requests: Requests) -> Duration {
        match requests {
            Requests::Going => self.turn_timeout,
            Requests::Held => self.hold_timeout.min(self.turn_timeout),
        }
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
    /// The platform refuses the program, such as for a wrong token.
    Refused(String),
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
            Self::Refused(why) => write!(f, "the platform refuses the program: {why}"),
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

/// Runs `worker` until something needs an operator.
///
/// Calls to `store` block, so it should answer quickly.
pub async fn run(store: &mut impl PlotStore, worker: &Worker) -> Stopped {
    run_until(store, worker, &mut pending()).await
}

/// [`run`], or until `asked` is over. The answers to requests on their way are kept then, so that
/// the next runner need not send those again.
pub(crate) async fn run_until(
    store: &mut impl PlotStore,
    worker: &Worker,
    asked: &mut (impl Future<Output = ()> + Unpin),
) -> Stopped {
    match &worker.platform {
        Platform::Discord(discord) => attend(store, worker, &mut discord.source(), asked).await,
        Platform::Slack(slack) => attend(store, worker, &mut slack.source(), asked).await,
        Platform::Telegram(telegram) => match telegram.source() {
            Ok(mut source) => attend(store, worker, &mut source, asked).await,
            Err(stopped) => stopped,
        },
        Platform::Twitch(twitch) => match twitch.source() {
            Ok(mut source) => attend(store, worker, &mut source, asked).await,
            Err(stopped) => stopped,
        },
        Platform::Quiet(_) => attend(store, worker, &mut Silence, asked).await,
    }
}

async fn attend(
    store: &mut impl PlotStore,
    worker: &Worker,
    source: &mut impl Source,
    asked: &mut (impl Future<Output = ()> + Unpin),
) -> Stopped {
    let mut pause = FIRST_PAUSE;
    loop {
        let snapshot = match store.claim() {
            Ok(snapshot) => snapshot,
            Err(error) => return Stopped::Plot(error),
        };
        let before = snapshot.input_pos();
        let (position, death) = live(worker, &snapshot, store, source, asked).await;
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

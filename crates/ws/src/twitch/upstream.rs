//! Keeps one runner connected to Twitch.

use std::collections::{BTreeMap, BTreeSet};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt as _;
use futures_util::stream::FuturesUnordered;
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::header::AUTHORIZATION;
use hyper::{Request, StatusCode};
use serde_json::Value;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message;

use super::frame::{About, FromTwitch, Heard, Subscription};
use super::login::{Login, LoginError};
use crate::client::{Client, client, jittered};
use crate::dial::{Socket, dial};

/// Longest wait for a connection, its greeting, or an answer of the API.
const PATIENCE: Duration = Duration::from_secs(10);
/// How often Twitch says something, in seconds. It is the least that it offers.
const KEEPALIVE_SECONDS: u64 = 10;
/// How much later than that a word may come.
const GRACE: Duration = Duration::from_secs(3);
const FIRST_PAUSE: Duration = Duration::from_millis(500);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);
const LARGEST_ANSWER: usize = 1 << 20;

/// Why [`Upstream::run`] returned.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stopped {
    /// Twitch refuses the credentials, with this message.
    Refused(String),
    /// The receiver of the events is gone.
    ConsumerGone,
}

/// What Twitch said to a subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// Its events come. This is the body of the answer.
    Enabled(Value),
    /// It was refused with this status and body.
    #[non_exhaustive]
    Refused {
        /// The HTTP status.
        status: u16,
        /// What the answer said.
        body: Value,
    },
}

/// The last word on every subscription that has one.
pub type Outcomes = BTreeMap<Subscription, Outcome>;

/// One runner's connection to Twitch.
#[derive(Debug, Clone)]
pub struct Upstream {
    socket_url: String,
    api_url: String,
    login: Arc<Login>,
}

type Answers = FuturesUnordered<Pin<Box<dyn Future<Output = Answered> + Send>>>;
type Opening = Pin<Box<dyn Future<Output = Result<Line, String>> + Send>>;

/// The answer to one request for a subscription.
struct Answered {
    subscription: Subscription,
    result: Result<Outcome, Failure>,
}

/// Why there is no session any more, but for the end of its connection.
enum End {
    Stopped(Stopped),
    /// There was none.
    Unreachable(String),
}

/// Why there was no answer that counts.
#[derive(Debug)]
enum Failure {
    Refused(String),
    /// It may work later. This is what the API said, if it did.
    Broken(Option<Outcome>),
}

/// An open connection that was greeted.
#[derive(Debug)]
struct Line {
    socket: Socket,
    session: String,
    silence: Duration,
    heard: Instant,
}

impl Upstream {
    /// Connects to `socket_url`, such as `wss://eventsub.wss.twitch.tv/ws`, and subscribes at
    /// `api_url`, such as `https://api.twitch.tv`.
    #[must_use]
    pub fn new(
        socket_url: impl Into<String>,
        api_url: impl Into<String>,
        login: Arc<Login>,
    ) -> Self {
        Self {
            socket_url: socket_url.into(),
            api_url: api_url.into(),
            login,
        }
    }

    /// Listens to what is `wanted` until Twitch refuses the credentials or the consumer goes away.
    ///
    /// Is connected only while something is wanted, because Twitch closes other connections.
    /// `told` gets what Twitch says to each subscription.
    pub async fn run(
        self,
        mut wanted: watch::Receiver<BTreeSet<Subscription>>,
        told: watch::Sender<Outcomes>,
        heard: mpsc::Sender<Heard>,
    ) -> Stopped {
        let Ok(client) = client() else {
            return Stopped::Refused("TLS cannot be used".to_owned());
        };
        let mut pause = FIRST_PAUSE;
        loop {
            tokio::select! {
                () = heard.closed() => return Stopped::ConsumerGone,
                some = wanted.wait_for(|wanted| !wanted.is_empty()) => if some.is_err() {
                    return Stopped::ConsumerGone;
                },
            }
            match self.listen(&client, &mut wanted, &told, &heard).await {
                Ok(()) => pause = FIRST_PAUSE,
                Err(End::Stopped(stopped)) => return stopped,
                Err(End::Unreachable(error)) => tracing::warn!(%error, "cannot connect to Twitch"),
            }
            tokio::select! {
                () = sleep(jittered(pause)) => {}
                () = heard.closed() => return Stopped::ConsumerGone,
            }
            pause = pause.saturating_mul(2).min(LONGEST_PAUSE);
        }
    }

    /// Listens over one session until it is over.
    async fn listen(
        &self,
        client: &Client,
        wanted: &mut watch::Receiver<BTreeSet<Subscription>>,
        told: &watch::Sender<Outcomes>,
        heard: &mpsc::Sender<Heard>,
    ) -> Result<(), End> {
        let line = open(&with_keepalive(&self.socket_url)).await;
        let line = line.map_err(End::Unreachable)?;
        let session = Session {
            upstream: self,
            client,
            told,
            heard,
            id: line.session.clone(),
            line: Some(line),
            retiring: None,
            moving: None,
            subscriptions: BTreeMap::new(),
            early: Vec::new(),
            asked: BTreeSet::new(),
            answers: Answers::new(),
        };
        let ended = session.run(wanted).await;
        tracing::info!("the connection to Twitch ended");
        // What was enabled ended with it.
        told.send_modify(|told| {
            told.retain(|_, outcome| matches!(outcome, Outcome::Refused { .. }));
        });
        ended.map_or(Ok(()), |stopped| Err(End::Stopped(stopped)))
    }

    async fn subscribe(
        &self,
        client: &Client,
        session: &str,
        subscription: &Subscription,
    ) -> Result<Outcome, Failure> {
        let token = self.login.token().await.map_err(Failure::from)?;
        let (status, body) = self.post(client, &token, session, subscription).await?;
        let (status, body) = if status == StatusCode::UNAUTHORIZED {
            let token = self.login.instead_of(&token).await?;
            self.post(client, &token, session, subscription).await?
        } else {
            (status, body)
        };
        let refused = || Outcome::Refused {
            status: status.as_u16(),
            body: body.clone(),
        };
        if status.is_success() {
            Ok(Outcome::Enabled(body))
        } else if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
            // Twitch may still count the connections of a runner that just died.
            Err(Failure::Broken(Some(refused())))
        } else {
            Ok(refused())
        }
    }

    async fn post(
        &self,
        client: &Client,
        token: &str,
        session: &str,
        subscription: &Subscription,
    ) -> Result<(StatusCode, Value), Failure> {
        let base = self.api_url.trim_end_matches('/');
        let request = Request::post(format!("{base}/helix/eventsub/subscriptions"))
            .header(AUTHORIZATION, format!("Bearer {token}"))
            .header("client-id", self.login.credentials().client_id())
            .header("content-type", "application/json")
            .body(Full::from(subscription.request(session).to_string()))
            .map_err(broken)?;
        let asking = async {
            let response = client.request(request).await.map_err(broken)?;
            let status = response.status();
            let body = Limited::new(response.into_body(), LARGEST_ANSWER);
            let body = body.collect().await.map_err(broken)?.to_bytes();
            Ok((status, serde_json::from_slice(&body).unwrap_or_default()))
        };
        timeout(PATIENCE, asking).await.map_err(broken)?
    }
}

impl From<LoginError> for Failure {
    fn from(error: LoginError) -> Self {
        match error {
            LoginError::Refused(why) => Self::Refused(why),
            error @ LoginError::Broken(_) => broken(error),
        }
    }
}

fn broken(error: impl std::fmt::Display) -> Failure {
    tracing::warn!(%error, "cannot subscribe at Twitch");
    Failure::Broken(None)
}

/// One session at Twitch, over one connection after another.
struct Session<'a> {
    upstream: &'a Upstream,
    client: &'a Client,
    told: &'a watch::Sender<Outcomes>,
    heard: &'a mpsc::Sender<Heard>,
    /// It stays when the session moves to another connection.
    id: String,
    /// `None` while it moves.
    line: Option<Line>,
    /// The connection before, until Twitch closes it.
    retiring: Option<Line>,
    moving: Option<Opening>,
    /// By the ids that Twitch gave them.
    subscriptions: BTreeMap<String, Subscription>,
    /// What came for a subscription before the answer that has its id.
    early: Vec<About>,
    asked: BTreeSet<Subscription>,
    answers: Answers,
}

/// What a session waits for.
enum Input {
    Wanted,
    Answered(Answered),
    Moved(Result<Box<Line>, String>),
    /// `None` if the connection is over.
    Frame(Option<FromTwitch>),
    /// Nobody needs it any more.
    Over,
}

impl Session<'_> {
    /// Runs until the connection is over, or returns why there is no point in another.
    async fn run(
        mut self,
        wanted: &mut watch::Receiver<BTreeSet<Subscription>>,
    ) -> Option<Stopped> {
        loop {
            self.ask_for(wanted);
            let input = tokio::select! {
                () = self.heard.closed() => Input::Over,
                changed = wanted.changed() => changed.map_or(Input::Over, |()| Input::Wanted),
                Some(answered) = self.answers.next(), if !self.answers.is_empty() => {
                    Input::Answered(answered)
                }
                moved = moved(&mut self.moving) => Input::Moved(moved.map(Box::new)),
                // Twitch sends nothing again, so what comes has to be read at once.
                frame = first(&mut self.line) => Input::Frame(frame),
                frame = rest(&mut self.retiring) => Input::Frame(Some(frame)),
            };
            let stopped = match input {
                Input::Wanted => None,
                Input::Over => Some(Stopped::ConsumerGone),
                Input::Answered(answered) => self.answered(answered).await,
                Input::Moved(Ok(line)) => {
                    self.moving = None;
                    self.line = Some(*line);
                    None
                }
                Input::Moved(Err(error)) => {
                    tracing::warn!(%error, "cannot move to another connection");
                    return None;
                }
                Input::Frame(None) => return None,
                Input::Frame(Some(frame)) => self.take(frame).await,
            };
            if stopped.is_some() {
                return stopped;
            }
        }
    }

    async fn take(&mut self, frame: FromTwitch) -> Option<Stopped> {
        match frame {
            FromTwitch::Welcome { .. } | FromTwitch::Keepalive => None,
            FromTwitch::Reconnect(url) => {
                // Twitch still sends over the old connection until the new one is there.
                self.retiring = self.line.take();
                self.moving = Some(Box::pin(async move { open(&url).await }));
                None
            }
            FromTwitch::About(about) => self.pass(about).await,
        }
    }

    /// Hands on what is about a known subscription, and holds what may become so.
    async fn pass(&mut self, about: About) -> Option<Stopped> {
        let Some(subscription) = self.subscriptions.get(about.id()).cloned() else {
            if self.answers.is_empty() {
                tracing::warn!(id = about.id(), "an event of an unknown subscription");
            } else {
                self.early.push(about);
            }
            return None;
        };
        if let Some(body) = about.end().cloned() {
            let status = StatusCode::FORBIDDEN.as_u16();
            self.tell(&subscription, Outcome::Refused { status, body });
        }
        let sent = self.heard.send(Heard::new(subscription, about)).await;
        sent.err().map(|_| Stopped::ConsumerGone)
    }

    /// Asks for what is wanted and was not asked for yet.
    fn ask_for(&mut self, wanted: &mut watch::Receiver<BTreeSet<Subscription>>) {
        let wanted = wanted.borrow_and_update().clone();
        for subscription in wanted.difference(&self.asked) {
            let asking = self.asking(subscription.clone(), Duration::ZERO);
            self.answers.push(asking);
        }
        self.asked.extend(wanted);
    }

    fn asking(
        &self,
        subscription: Subscription,
        pause: Duration,
    ) -> Pin<Box<dyn Future<Output = Answered> + Send>> {
        let (upstream, client) = (self.upstream.clone(), self.client.clone());
        let session = self.id.clone();
        Box::pin(async move {
            sleep(pause).await;
            let result = upstream.subscribe(&client, &session, &subscription).await;
            Answered {
                subscription,
                result,
            }
        })
    }

    async fn answered(&mut self, answered: Answered) -> Option<Stopped> {
        let subscription = answered.subscription;
        match answered.result {
            Ok(outcome) => {
                if let Outcome::Enabled(body) = &outcome
                    && let Some(id) = body.pointer("/data/0/id").and_then(Value::as_str)
                {
                    let known = subscription.clone();
                    let _none = self.subscriptions.insert(id.to_owned(), known);
                }
                self.tell(&subscription, outcome);
                self.catch_up().await
            }
            Err(Failure::Refused(why)) => Some(Stopped::Refused(why)),
            Err(Failure::Broken(said)) => {
                if let Some(outcome) = said {
                    self.tell(&subscription, outcome);
                }
                let again = self.asking(subscription, jittered(PATIENCE));
                self.answers.push(again);
                None
            }
        }
    }

    /// Takes what came before the answer that explains it.
    async fn catch_up(&mut self) -> Option<Stopped> {
        for about in std::mem::take(&mut self.early) {
            if let stopped @ Some(_) = self.pass(about).await {
                return stopped;
            }
        }
        None
    }

    fn tell(&self, subscription: &Subscription, outcome: Outcome) {
        self.told.send_modify(|told| {
            let _former = told.insert(subscription.clone(), outcome);
        });
    }
}

impl Line {
    /// Next frame, or `None` when the connection is over. Can be cancelled.
    async fn next(&mut self) -> Option<FromTwitch> {
        loop {
            let silent = self.heard.checked_add(self.silence)?;
            let message = tokio::select! {
                message = self.socket.next() => message?.ok()?,
                () = sleep_until(silent) => return None,
            };
            self.heard = Instant::now();
            let text = match message {
                Message::Text(text) => text,
                Message::Close(frame) => {
                    tracing::info!(?frame, "Twitch closes the connection");
                    return None;
                }
                // Pings are answered by the socket itself.
                Message::Binary(_) | Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {
                    continue;
                }
            };
            match FromTwitch::read(&text) {
                Ok(Some(frame)) => return Some(frame),
                Ok(None) => {}
                Err(error) => tracing::warn!(%error, "Twitch sent something unexpected"),
            }
        }
    }
}

/// What the current connection brings, or `None` once it is over.
async fn first(line: &mut Option<Line>) -> Option<FromTwitch> {
    match line {
        Some(line) => line.next().await,
        None => std::future::pending().await,
    }
}

/// What the connection before still brings.
async fn rest(retiring: &mut Option<Line>) -> FromTwitch {
    if let Some(line) = retiring {
        if let Some(frame) = line.next().await {
            return frame;
        }
        *retiring = None;
    }
    std::future::pending().await
}

async fn moved(moving: &mut Option<Opening>) -> Result<Line, String> {
    match moving {
        Some(moving) => moving.await,
        None => std::future::pending().await,
    }
}

fn with_keepalive(url: &str) -> String {
    format!("{url}?keepalive_timeout_seconds={KEEPALIVE_SECONDS}")
}

/// Opens a connection, up to Twitch's greeting.
async fn open(url: &str) -> Result<Line, String> {
    tracing::info!("connecting to Twitch");
    let socket = dial(url, PATIENCE).await.map_err(|e| e.to_string())?;
    let mut line = Line {
        socket,
        session: String::new(),
        silence: PATIENCE,
        heard: Instant::now(),
    };
    match line.next().await {
        Some(FromTwitch::Welcome { session, keepalive }) => {
            line.session = session;
            let word = Duration::from_secs(keepalive.unwrap_or(KEEPALIVE_SECONDS));
            line.silence = word.saturating_add(GRACE);
            Ok(line)
        }
        Some(_) => Err("no greeting".to_owned()),
        None => Err("closed before the greeting".to_owned()),
    }
}

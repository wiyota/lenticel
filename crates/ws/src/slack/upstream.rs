//! Keeps an app connected to Slack.

use std::collections::BTreeMap;
use std::pin::Pin;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use http_body_util::{BodyExt as _, Empty, Limited};
use hyper::body::Bytes;
use hyper::header::AUTHORIZATION;
use hyper::{Request, StatusCode};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use serde::Deserialize;
use tokio::sync::mpsc;
use tokio::time::{Instant, Interval, MissedTickBehavior, interval, sleep, timeout};
use tokio_tungstenite::tungstenite::{self, Message};

use super::frame::{Envelope, FromSlack, Parting, Reply};
use crate::dial::{Socket, dial};

/// Longest wait for an address, a connection, its greeting, or a frame to be sent.
const PATIENCE: Duration = Duration::from_secs(10);
/// How often Slack is pinged.
const PING: Duration = Duration::from_secs(10);
/// How long a connection may be silent, though pings are answered.
const SILENCE: Duration = Duration::from_secs(30);
const FIRST_PAUSE: Duration = Duration::from_secs(1);
const LONGEST_PAUSE: Duration = Duration::from_secs(30);
/// More than any answer with an address.
const LARGEST_ANSWER: usize = 65_536;

/// Errors of `apps.connections.open` that another try would get too.
const REFUSALS: [&str; 7] = [
    "not_authed",
    "invalid_auth",
    "account_inactive",
    "user_removed_from_team",
    "team_disabled",
    "not_allowed_token_type",
    "missing_scope",
];

/// Why [`Upstream::run`] returned.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stopped {
    /// Slack refuses the app, with this error.
    Refused(String),
    /// The receiver of the envelopes is gone.
    ConsumerGone,
}

/// Why there is no connection.
#[derive(Debug)]
enum OpenError {
    Refused(String),
    /// It may work later.
    Broken(String),
}

type Opening = Pin<Box<dyn Future<Output = Result<Socket, OpenError>> + Send>>;

/// One app's connection to Slack.
#[derive(Debug, Clone)]
pub struct Upstream {
    api_url: String,
    app_token: String,
}

impl Upstream {
    /// The app with `app_token` at the Slack of `api_url`, such as `https://slack.com`.
    #[must_use]
    pub fn new(api_url: impl Into<String>, app_token: impl Into<String>) -> Self {
        Self {
            api_url: api_url.into(),
            app_token: app_token.into(),
        }
    }

    /// Runs until Slack refuses the app or the consumer goes away.
    ///
    /// The consumer has to send a [`Reply`] for every envelope once it is kept, also for one that
    /// it recognizes. Slack waits for that about 3 seconds.
    ///
    /// When `envelopes` is full, nothing more is read. Slack sends what it got no reply for again,
    /// but not for ever.
    pub async fn run(
        self,
        envelopes: mpsc::Sender<Envelope>,
        mut replies: mpsc::Receiver<Reply>,
    ) -> Stopped {
        let mut lines = Lines::default();
        let mut opening = Some(self.open(Duration::ZERO));
        let mut pause = FIRST_PAUSE;
        loop {
            if opening.is_none() && lines.is_empty() {
                opening = Some(self.open(jittered(pause)));
                pause = pause.saturating_mul(2).min(LONGEST_PAUSE);
            }
            let can_reply = !lines.is_empty();
            tokio::select! {
                () = envelopes.closed() => return Stopped::ConsumerGone,
                opened = finished(&mut opening) => {
                    opening = None;
                    match opened {
                        Ok(socket) => {
                            pause = FIRST_PAUSE;
                            lines.add(socket);
                        }
                        Err(OpenError::Refused(error)) => return Stopped::Refused(error),
                        Err(OpenError::Broken(error)) => {
                            tracing::warn!(%error, "cannot connect to Slack");
                        }
                    }
                }
                Some(reply) = replies.recv(), if can_reply => lines.reply(&reply).await,
                heard = lines.next(&envelopes) => match heard {
                    Heard::Nothing => {}
                    Heard::Parting(Parting::Disabled) => {
                        return Stopped::Refused("link_disabled".to_owned());
                    }
                    // Slack still sends over the old connection until the new one is there.
                    Heard::Parting(Parting::Refresh) => {
                        if opening.is_none() {
                            opening = Some(self.open(Duration::ZERO));
                        }
                    }
                },
            }
        }
    }

    /// Opens a connection after `pause`, up to Slack's greeting.
    fn open(&self, pause: Duration) -> Opening {
        let upstream = self.clone();
        Box::pin(async move {
            sleep(pause).await;
            tracing::info!("connecting to Slack");
            let asked = timeout(PATIENCE, upstream.address()).await;
            let address = asked.map_err(broken)??;
            let mut socket = dial(&address, PATIENCE).await.map_err(broken)?;
            let greeting = timeout(PATIENCE, greeted(&mut socket)).await;
            greeting.map_err(broken)?.map_err(OpenError::Broken)?;
            Ok(socket)
        })
    }

    /// Asks Slack where to connect.
    async fn address(&self) -> Result<String, OpenError> {
        let connector = HttpsConnectorBuilder::new()
            .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
            .map_err(broken)?
            .https_or_http()
            .enable_all_versions()
            .build();
        let client: Client<HttpsConnector<HttpConnector>, Empty<Bytes>> =
            Client::builder(TokioExecutor::new()).build(connector);
        let base = self.api_url.trim_end_matches('/');
        let request = Request::post(format!("{base}/api/apps.connections.open"))
            .header(AUTHORIZATION, format!("Bearer {}", self.app_token))
            .header("content-type", "application/x-www-form-urlencoded")
            .body(Empty::new())
            .map_err(broken)?;
        let response = client.request(request).await.map_err(broken)?;
        let status = response.status();
        if status != StatusCode::OK {
            return Err(OpenError::Broken(format!("status {status}")));
        }
        let body = Limited::new(response.into_body(), LARGEST_ANSWER);
        let body = body.collect().await.map_err(broken)?.to_bytes();
        let answer: Address = serde_json::from_slice(&body).map_err(broken)?;
        match (answer.url, answer.error) {
            (Some(url), None) => Ok(url),
            (_, Some(error)) if REFUSALS.contains(&error.as_str()) => {
                Err(OpenError::Refused(error))
            }
            (_, error) => Err(OpenError::Broken(
                error.unwrap_or_else(|| "no address".to_owned()),
            )),
        }
    }
}

/// Answer of `apps.connections.open`.
#[derive(Deserialize)]
struct Address {
    url: Option<String>,
    error: Option<String>,
}

fn broken(error: impl std::fmt::Display) -> OpenError {
    OpenError::Broken(error.to_string())
}

/// Between half of `pause` and all of it, so that apps do not come back all at once.
fn jittered(pause: Duration) -> Duration {
    pause.mul_f64(fastrand::f64().midpoint(1.0))
}

async fn finished(opening: &mut Option<Opening>) -> Result<Socket, OpenError> {
    match opening {
        Some(opening) => opening.await,
        None => std::future::pending().await,
    }
}

async fn greeted(socket: &mut Socket) -> Result<(), String> {
    while let Some(message) = socket.next().await {
        let Message::Text(text) = message.map_err(|error| error.to_string())? else {
            continue;
        };
        return match FromSlack::read(&text) {
            Ok(Some(FromSlack::Hello)) => Ok(()),
            _ => Err(format!("no greeting: {text}")),
        };
    }
    Err("closed before the greeting".to_owned())
}

/// What the open connections brought.
enum Heard {
    /// Nothing that needs another connection. The consumer has the envelope, if it was one.
    Nothing,
    Parting(Parting),
}

/// The open connections: the newest, and the one before while Slack still uses it.
#[derive(Debug, Default)]
struct Lines {
    newest: Option<Line>,
    retiring: Option<Line>,
    opened: u64,
    /// By which connection an envelope came that has no reply yet.
    came_by: BTreeMap<String, u64>,
}

impl Lines {
    const fn is_empty(&self) -> bool {
        self.newest.is_none() && self.retiring.is_none()
    }

    fn add(&mut self, socket: Socket) {
        self.opened = self.opened.saturating_add(1);
        self.retiring = self.newest.replace(Line::new(self.opened, socket));
    }

    /// Takes the next frame of either. Can be cancelled.
    async fn next(&mut self, envelopes: &mpsc::Sender<Envelope>) -> Heard {
        let (came, frame) = tokio::select! {
            frame = Line::next(&mut self.newest, envelopes) => (&mut self.newest, frame),
            frame = Line::next(&mut self.retiring, envelopes) => (&mut self.retiring, frame),
        };
        let envelope = match frame {
            Some(FromSlack::Hello) => return Heard::Nothing,
            Some(FromSlack::Disconnect(parting)) => return Heard::Parting(parting),
            Some(FromSlack::Envelope(envelope)) => envelope,
            None => {
                tracing::info!("a connection to Slack ended");
                *came = None;
                return Heard::Nothing;
            }
        };
        if let Some(line) = came {
            let _former = self.came_by.insert(envelope.id().to_owned(), line.number);
        }
        // There was room. If not, Slack sends it again.
        if envelopes.try_send(envelope).is_err() {
            tracing::warn!("dropped an envelope");
        }
        Heard::Nothing
    }

    /// Sends `reply` the way that its envelope came, if that is still open.
    async fn reply(&mut self, reply: &Reply) {
        let Ok(text) = reply.write() else {
            return;
        };
        let number = self.came_by.remove(reply.envelope());
        let line = match &mut self.retiring {
            Some(line) if number == Some(line.number) => &mut self.retiring,
            Some(_) | None => &mut self.newest,
        };
        let sent = match line {
            Some(open) => open.send(Message::text(text)).await,
            None => return,
        };
        if let Err(error) = sent {
            // Slack sends the event again.
            tracing::info!(%error, "a connection to Slack broke");
            *line = None;
        }
    }
}

/// One open connection.
#[derive(Debug)]
struct Line {
    number: u64,
    socket: Socket,
    heard: Instant,
    pings: Interval,
}

impl Line {
    fn new(number: u64, socket: Socket) -> Self {
        let mut pings = interval(PING);
        pings.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Self {
            number,
            socket,
            heard: Instant::now(),
            pings,
        }
    }

    async fn send(&mut self, message: Message) -> Result<(), tungstenite::Error> {
        match timeout(PATIENCE, self.socket.send(message)).await {
            Ok(sent) => sent,
            Err(elapsed) => Err(std::io::Error::from(elapsed).into()),
        }
    }

    /// Next frame, once there is room for an envelope, or `None` when the connection is over.
    async fn next(line: &mut Option<Self>, room: &mpsc::Sender<Envelope>) -> Option<FromSlack> {
        let Some(line) = line else {
            return std::future::pending().await;
        };
        loop {
            let message = tokio::select! {
                _ = line.pings.tick() => {
                    if line.heard.elapsed() > SILENCE {
                        return None;
                    }
                    line.send(Message::Ping(Vec::new().into())).await.ok()?;
                    continue;
                }
                message = frame_with_room(&mut line.socket, room) => message?.ok()?,
            };
            line.heard = Instant::now();
            let text = match message {
                Message::Text(text) => text,
                Message::Close(_) => return None,
                // Pings are answered by the socket itself.
                Message::Binary(_) | Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {
                    continue;
                }
            };
            match FromSlack::read(&text) {
                Ok(Some(frame)) => return Some(frame),
                Ok(None) => {}
                Err(error) => tracing::warn!(%error, "Slack sent something unexpected"),
            }
        }
    }
}

async fn frame_with_room(
    socket: &mut Socket,
    room: &mpsc::Sender<Envelope>,
) -> Option<Result<Message, tungstenite::Error>> {
    match room.reserve().await {
        Ok(permit) => drop(permit),
        Err(_) => return std::future::pending().await,
    }
    socket.next().await
}

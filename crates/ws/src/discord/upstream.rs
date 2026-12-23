//! Drives [`Link`] over real connections to Discord.

use std::future::pending;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt as _, StreamExt as _};
use lenticel_core::{SessionBootstrap, UpstreamCursor};
use rustls::{ClientConfig, RootCertStore};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
};

use super::pace::{Pace, Purpose};
use super::{Action, AfterClose, KEEP_SESSION, Link, LinkError, SessionChange, Target};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Longest wait for a connection, for `Hello`, and for a close to be sent.
const PATIENCE: Duration = Duration::from_secs(20);
/// Most notices one frame can cause.
const NOTICES_PER_FRAME: usize = 3;

/// What the consumer has to do, in order.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Notice {
    /// Save this between turns. A new `session_epoch` means Discord started a
    /// new session: a running container has to start over from it.
    Save(SessionBootstrap),
    /// Pass this frame to a container that already got the earlier bootstrap frames. Not a turn.
    Show(String),
    /// Keep this event before anything else, and say so; see [`Upstream::run`]. It becomes one
    /// turn: `text` is the frame as received.
    Deliver {
        /// Position to commit with the turn.
        cursor: UpstreamCursor,
        /// Frame for the container.
        text: String,
    },
    /// Keep that the session has moved to this position, and say so. Not a turn.
    Pass(UpstreamCursor),
    /// Discord has sent everything that was missed.
    CaughtUp,
}

/// Why [`Upstream::run`] returned.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stopped {
    /// Discord refuses this bot; see [`AfterClose::GiveUp`].
    Refused {
        /// Close code received.
        code: u16,
    },
    /// The receiver of the notices is gone.
    ConsumerGone,
}

/// How one connection ended.
#[derive(Debug)]
enum Ended {
    /// By Discord or the network, with Discord's close code if it sent one.
    Remote(Option<u16>),
    /// By us, to connect again.
    Local,
    ConsumerGone,
}

/// One bot's Gateway session, kept connected.
#[derive(Debug)]
pub struct Upstream {
    link: Link,
    session_epoch: u64,
    gateway_url: String,
    pace: Pace,
}

impl Upstream {
    /// Keeps `link` connected.
    ///
    /// `session_epoch` is the epoch of the session `link` was restored from, or
    /// 0. `gateway_url` is where new sessions start, as Discord's `Get Gateway
    /// Bot` returns it.
    #[must_use]
    pub fn new(link: Link, session_epoch: u64, gateway_url: impl Into<String>) -> Self {
        Self {
            link,
            session_epoch,
            gateway_url: gateway_url.into(),
            pace: Pace::new(),
        }
    }

    /// Runs until Discord refuses the bot or the consumer goes away.
    ///
    /// The consumer puts in `kept` the position up to which the session outlives the
    /// runner: that of a [`Notice::Deliver`] or [`Notice::Pass`], or the first one of a
    /// saved session. Discord is told of nothing after it, and a broken connection is
    /// replaced only once everything received is kept.
    ///
    /// Frames from `commands` go to Discord while a session is live. When
    /// `notices` is full, nothing more is read: Discord keeps the events, and a
    /// connection that this breaks is resumed.
    pub async fn run(
        mut self,
        notices: mpsc::Sender<Notice>,
        mut commands: mpsc::Receiver<String>,
        mut kept: watch::Receiver<Option<UpstreamCursor>>,
    ) -> Stopped {
        loop {
            tokio::select! {
                () = self.all_kept(&mut kept) => {}
                () = notices.closed() => return Stopped::ConsumerGone,
            }
            let purpose = match self.link.target() {
                Target::Fresh => Purpose::Identify,
                Target::Resume(_) => Purpose::Resume,
            };
            let wait = self.pace.before(purpose, Instant::now().into_std());
            tracing::info!(?purpose, ?wait, "connecting to Discord");
            tokio::select! {
                () = sleep(wait) => {}
                () = notices.closed() => return Stopped::ConsumerGone,
            }
            let after = match self.connection(&notices, &mut commands, &mut kept).await {
                Ended::Local => AfterClose::Reconnect,
                Ended::ConsumerGone => return Stopped::ConsumerGone,
                Ended::Remote(code) => {
                    tracing::info!(?code, "Discord connection ended");
                    self.link.closed(code)
                }
            };
            if let AfterClose::GiveUp { code } = after {
                return Stopped::Refused { code };
            }
        }
    }

    /// Waits until everything received is kept.
    async fn all_kept(&mut self, kept: &mut watch::Receiver<Option<UpstreamCursor>>) {
        loop {
            self.note_kept(kept);
            if self.link.is_all_kept() {
                return;
            }
            if kept.changed().await.is_err() {
                // The consumer is going away.
                return pending().await;
            }
        }
    }

    fn note_kept(&mut self, kept: &mut watch::Receiver<Option<UpstreamCursor>>) {
        let cursor = kept.borrow_and_update().clone();
        if let Some(cursor) = cursor.filter(|at| at.session_epoch() == self.session_epoch)
            && let Err(error) = self.link.kept(&cursor)
        {
            tracing::error!(%error, "the consumer kept something else");
        }
    }

    async fn connection(
        &mut self,
        notices: &mpsc::Sender<Notice>,
        commands: &mut mpsc::Receiver<String>,
        kept: &mut watch::Receiver<Option<UpstreamCursor>>,
    ) -> Ended {
        let base = match self.link.target() {
            Target::Fresh => &self.gateway_url,
            Target::Resume(url) => url,
        };
        let socket = match connect(base).await {
            Ok(socket) => socket,
            Err(error) => {
                tracing::warn!(%error, "cannot connect to Discord");
                return Ended::Local;
            }
        };
        let mut talk = Talk {
            socket,
            notices,
            clock: Clock::until_hello(),
            stage: Stage::Opening,
        };
        let ended = self.converse(&mut talk, commands, kept).await;
        if !matches!(ended, Ended::Remote(_)) {
            talk.hang_up().await;
        }
        ended
    }

    async fn converse(
        &mut self,
        talk: &mut Talk<'_>,
        commands: &mut mpsc::Receiver<String>,
        kept: &mut watch::Receiver<Option<UpstreamCursor>>,
    ) -> Ended {
        loop {
            let input = tokio::select! {
                () = talk.notices.closed() => return Ended::ConsumerGone,
                () = sleep_until(talk.clock.alarm) => Input::Alarm,
                Some(command) = next_command(talk.stage, commands) => Input::Command(command),
                frame = next_frame(&mut talk.socket, talk.notices) => Input::Frame(frame),
            };
            self.note_kept(kept);
            let actions = match self.react(input, talk) {
                ControlFlow::Continue(Ok(actions)) => actions,
                ControlFlow::Continue(Err(error)) => {
                    tracing::warn!(%error, "Discord sent something unexpected");
                    return Ended::Local;
                }
                ControlFlow::Break(ended) => return ended,
            };
            if let ControlFlow::Break(ended) = self.perform(actions, talk).await {
                return ended;
            }
        }
    }

    fn react(
        &mut self,
        input: Input,
        talk: &mut Talk<'_>,
    ) -> ControlFlow<Ended, Result<Vec<Action>, LinkError>> {
        let frame = match input {
            Input::Command(command) => {
                return ControlFlow::Continue(Ok(vec![Action::Send(command)]));
            }
            Input::Alarm => {
                let Some(period) = talk.clock.period else {
                    return ControlFlow::Break(Ended::Local);
                };
                talk.clock.alarm = after(period);
                return ControlFlow::Continue(self.link.heartbeat_due().map(|action| vec![action]));
            }
            Input::Frame(frame) => frame,
        };
        match frame {
            Some(Ok(Message::Text(text))) => ControlFlow::Continue(self.link.receive(&text)),
            Some(Ok(Message::Close(close))) => {
                ControlFlow::Break(Ended::Remote(close.map(|reason| reason.code.into())))
            }
            // Pings are answered by the socket itself; uncompressed, Discord sends no binary.
            Some(Ok(_)) => ControlFlow::Continue(Ok(Vec::new())),
            Some(Err(_)) | None => ControlFlow::Break(Ended::Remote(None)),
        }
    }

    async fn perform(&mut self, actions: Vec<Action>, talk: &mut Talk<'_>) -> ControlFlow<Ended> {
        for action in actions {
            self.act(action, talk).await?;
        }
        ControlFlow::Continue(())
    }

    async fn act(&mut self, action: Action, talk: &mut Talk<'_>) -> ControlFlow<Ended> {
        let notice = match action {
            Action::Send(text) => return talk.send(text).await,
            Action::StartHeartbeat { interval_ms } => {
                talk.clock = Clock::beating(interval_ms);
                return ControlFlow::Continue(());
            }
            Action::Reconnect { .. } => return ControlFlow::Break(Ended::Local),
            Action::SaveSession(change) => match self.saved(change) {
                Ok(bootstrap) => Notice::Save(bootstrap),
                Err(error) => {
                    tracing::error!(%error, "cannot encode the session");
                    return ControlFlow::Break(Ended::Local);
                }
            },
            Action::Show(text) => Notice::Show(text),
            Action::Deliver(event) => Notice::Deliver {
                cursor: event.cursor(self.session_epoch),
                text: event.text().to_owned(),
            },
            Action::Pass(passed) => Notice::Pass(passed.cursor(self.session_epoch)),
            Action::CaughtUp => Notice::CaughtUp,
        };
        if matches!(notice, Notice::Save(_) | Notice::CaughtUp) {
            talk.stage = Stage::Live;
            self.pace.succeeded();
        }
        match talk.notices.send(notice).await {
            Ok(()) => ControlFlow::Continue(()),
            Err(_) => ControlFlow::Break(Ended::ConsumerGone),
        }
    }

    fn saved(&mut self, change: SessionChange) -> Result<SessionBootstrap, LinkError> {
        if change == SessionChange::Opened {
            self.session_epoch = self.session_epoch.saturating_add(1);
        }
        self.link
            .bootstrap(self.session_epoch)?
            .ok_or(LinkError::NoSession)
    }
}

/// What a connection waits for.
#[derive(Debug)]
enum Input {
    Alarm,
    Command(String),
    Frame(Option<Result<Message, tungstenite::Error>>),
}

/// One open connection.
#[derive(Debug)]
struct Talk<'a> {
    socket: Socket,
    notices: &'a mpsc::Sender<Notice>,
    clock: Clock,
    stage: Stage,
}

impl Talk<'_> {
    async fn send(&mut self, text: String) -> ControlFlow<Ended> {
        match timeout(PATIENCE, self.socket.send(Message::text(text))).await {
            Ok(Ok(())) => ControlFlow::Continue(()),
            Ok(Err(_)) | Err(_) => ControlFlow::Break(Ended::Remote(None)),
        }
    }

    /// Closes the connection in a way that keeps the session.
    async fn hang_up(&mut self) {
        let frame = CloseFrame {
            code: KEEP_SESSION.into(),
            reason: "".into(),
        };
        let closing = timeout(PATIENCE, self.socket.close(Some(frame))).await;
        if !matches!(closing, Ok(Ok(()))) {
            tracing::debug!("the connection broke before it was closed");
        }
    }
}

/// Whether Discord accepts commands on this connection yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stage {
    Opening,
    Live,
}

/// The only timer of a connection: first for `Hello`, then for heartbeats.
#[derive(Debug, Clone, Copy)]
struct Clock {
    alarm: Instant,
    period: Option<Duration>,
}

impl Clock {
    fn until_hello() -> Self {
        Self {
            alarm: after(PATIENCE),
            period: None,
        }
    }

    /// The first beat comes after a random part of the interval, as Discord asks.
    fn beating(interval_ms: u64) -> Self {
        Self {
            alarm: after(Duration::from_millis(fastrand::u64(0..=interval_ms))),
            period: Some(Duration::from_millis(interval_ms)),
        }
    }
}

fn after(wait: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(wait).unwrap_or(now)
}

async fn next_command(stage: Stage, commands: &mut mpsc::Receiver<String>) -> Option<String> {
    match stage {
        Stage::Opening => pending().await,
        Stage::Live => commands.recv().await,
    }
}

/// Next frame, once there is room for the notices it causes.
async fn next_frame(
    socket: &mut Socket,
    notices: &mpsc::Sender<Notice>,
) -> Option<Result<Message, tungstenite::Error>> {
    let wanted = NOTICES_PER_FRAME.min(notices.max_capacity());
    match notices.reserve_many(wanted).await {
        Ok(room) => drop(room),
        Err(_) => return pending().await,
    }
    socket.next().await
}

async fn connect(base: &str) -> Result<Socket, tungstenite::Error> {
    let url = format!("{}/?v=10&encoding=json", base.trim_end_matches('/'));
    let roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let tls = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(std::io::Error::other)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = Connector::Rustls(Arc::new(tls));
    let connecting = connect_async_tls_with_config(url, None, true, Some(connector));
    match timeout(PATIENCE, connecting).await {
        Ok(connected) => connected.map(|(socket, _response)| socket),
        Err(elapsed) => Err(std::io::Error::from(elapsed).into()),
    }
}

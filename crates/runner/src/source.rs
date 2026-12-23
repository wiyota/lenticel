//! Discord as the source of events. It outlives the programs that handle them.

use lenticel_core::{PlotSnapshot, SessionBootstrap, UpstreamCursor};
use lenticel_ws::discord::{Identity, Link, LinkError, Notice, Stopped, Upstream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

/// Notices kept in memory; beyond that, Discord keeps the events.
const NOTICES: usize = 256;
const COMMANDS: usize = 64;

/// An event that has not committed yet.
#[derive(Debug, Clone)]
pub(crate) struct Event {
    cursor: UpstreamCursor,
    text: String,
}

impl Event {
    pub(crate) const fn new(cursor: UpstreamCursor, text: String) -> Self {
        Self { cursor, text }
    }

    pub(crate) const fn cursor(&self) -> &UpstreamCursor {
        &self.cursor
    }

    pub(crate) fn text(&self) -> &str {
        &self.text
    }
}

/// The running session.
#[derive(Debug)]
struct Session {
    notices: mpsc::Receiver<Notice>,
    commands: mpsc::Sender<String>,
    upstream: JoinHandle<Stopped>,
}

/// The bot's session and the event that is next.
#[derive(Debug)]
pub(crate) struct Source {
    token: String,
    gateway_url: String,
    session: Option<Session>,
    saved: Option<SessionBootstrap>,
    next: Option<Event>,
}

impl Source {
    pub(crate) const fn new(token: String, gateway_url: String) -> Self {
        Self {
            token,
            gateway_url,
            session: None,
            saved: None,
            next: None,
        }
    }

    /// Connects with the program's first `Identify`, resuming what `snapshot` has.
    ///
    /// The session stays when a later program identifies again.
    pub(crate) fn connect(
        &mut self,
        identify: &str,
        snapshot: &PlotSnapshot,
    ) -> Result<(), LinkError> {
        if self.session.is_some() {
            return Ok(());
        }
        let bot = Identity::new(self.token.clone(), identify)?;
        let link = match snapshot.effective_resume_point() {
            Some(saved) => Link::restore(bot, saved)?,
            None => Link::new(bot),
        };
        self.saved = snapshot.session_bootstrap().cloned();
        let epoch = self
            .saved
            .as_ref()
            .map_or(0, SessionBootstrap::session_epoch);
        let (sender, notices) = mpsc::channel(NOTICES);
        let (commands, receiver) = mpsc::channel(COMMANDS);
        let upstream = Upstream::new(link, epoch, self.gateway_url.clone());
        self.session = Some(Session {
            notices,
            commands,
            upstream: tokio::spawn(upstream.run(sender, receiver)),
        });
        Ok(())
    }

    /// Next notice, or why there are no more. Can be cancelled.
    pub(crate) async fn notice(&mut self) -> Result<Notice, Option<Stopped>> {
        let Some(session) = &mut self.session else {
            return std::future::pending().await;
        };
        match session.notices.recv().await {
            Some(notice) => Ok(notice),
            None => Err((&mut session.upstream).await.ok()),
        }
    }

    pub(crate) fn command(&self, frame: String) {
        let sent = self.session.as_ref().map(|s| s.commands.try_send(frame));
        if !matches!(sent, Some(Ok(()))) {
            tracing::warn!("dropped a command to Discord");
        }
    }

    /// Remembers what the Plot has now. Returns whether it is another session than before.
    pub(crate) fn saved_as(&mut self, bootstrap: SessionBootstrap) -> SessionChange {
        let epoch = bootstrap.session_epoch();
        let before = self.saved.replace(bootstrap);
        if before.is_some_and(|before| before.session_epoch() == epoch) {
            SessionChange::Same
        } else {
            SessionChange::New
        }
    }

    pub(crate) const fn saved(&self) -> Option<&SessionBootstrap> {
        self.saved.as_ref()
    }

    pub(crate) fn queue(&mut self, event: Event) {
        self.next = Some(event);
    }

    pub(crate) const fn next(&self) -> Option<&Event> {
        self.next.as_ref()
    }

    /// The next event committed.
    pub(crate) fn committed(&mut self) {
        self.next = None;
    }
}

/// Whether a saved bootstrap started another session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionChange {
    Same,
    New,
}

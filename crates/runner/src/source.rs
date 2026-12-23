//! Discord as the source of events. It outlives the programs that handle them.

use std::collections::VecDeque;

use lenticel_core::{Arrival, PlotSnapshot, ReceivedEvent, SessionBootstrap, UpstreamCursor};
use lenticel_ws::discord::{Identity, Link, LinkError, Notice, Stopped, Upstream};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

/// Notices that wait for the Plot.
const NOTICES: usize = 64;
/// Events in the Plot; beyond that, Discord keeps them.
const INBOX: usize = 256;
const COMMANDS: usize = 64;

/// An event whose turn has not ended. The Plot has it too.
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

    pub(crate) fn arrival(&self) -> Arrival {
        let payload = self.text.clone().into_bytes();
        Arrival::Event(ReceivedEvent::new(self.cursor.clone(), payload))
    }
}

impl TryFrom<&ReceivedEvent> for Event {
    type Error = LinkError;

    fn try_from(received: &ReceivedEvent) -> Result<Self, LinkError> {
        let text = String::from_utf8(received.payload().to_vec())
            .map_err(|error| LinkError::Malformed(error.to_string()))?;
        Ok(Self::new(received.cursor().clone(), text))
    }
}

/// The running session.
#[derive(Debug)]
struct Session {
    notices: mpsc::Receiver<Notice>,
    commands: mpsc::Sender<String>,
    kept: watch::Sender<Option<UpstreamCursor>>,
    upstream: JoinHandle<Stopped>,
}

/// The bot's session and the events that wait for their turns.
#[derive(Debug)]
pub(crate) struct Source {
    token: String,
    gateway_url: String,
    session: Option<Session>,
    saved: Option<SessionBootstrap>,
    inbox: VecDeque<Event>,
    /// The last arrival that the Plot has.
    last: Option<UpstreamCursor>,
    /// Notice that the Plot may not have, because the call that wrote it failed.
    unsettled: Option<Notice>,
}

impl Source {
    pub(crate) const fn new(token: String, gateway_url: String) -> Self {
        Self {
            token,
            gateway_url,
            session: None,
            saved: None,
            inbox: VecDeque::new(),
            last: None,
            unsettled: None,
        }
    }

    /// Takes the events that the Plot still has for the program that starts now.
    pub(crate) fn load(&mut self, snapshot: &PlotSnapshot) -> Result<(), LinkError> {
        self.inbox = snapshot
            .inbox()
            .iter()
            .map(Event::try_from)
            .collect::<Result<_, _>>()?;
        self.last = snapshot.upstream_cursor().cloned();
        Ok(())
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
        let (kept, all_kept) = watch::channel(None);
        let upstream = Upstream::new(link, epoch, self.gateway_url.clone());
        self.session = Some(Session {
            notices,
            commands,
            kept,
            upstream: tokio::spawn(upstream.run(sender, receiver, all_kept)),
        });
        Ok(())
    }

    pub(crate) fn has_room(&self) -> bool {
        self.inbox.len() < INBOX
    }

    /// Next notice, or why there are no more. Can be cancelled.
    ///
    /// The same one comes again until it is [settled](Self::settled).
    pub(crate) async fn notice(&mut self) -> Result<Notice, Option<Stopped>> {
        if let Some(notice) = &self.unsettled {
            return Ok(notice.clone());
        }
        let Some(session) = &mut self.session else {
            return std::future::pending().await;
        };
        match session.notices.recv().await {
            Some(notice) => {
                self.unsettled = Some(notice.clone());
                Ok(notice)
            }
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

    /// The Plot has what the last notice asked for.
    pub(crate) fn settled(&mut self) {
        self.unsettled = None;
    }

    /// The Plot has the session up to `cursor`, so Discord may forget it.
    pub(crate) fn kept(&self, cursor: UpstreamCursor) {
        if let Some(session) = &self.session {
            let _former = session.kept.send_replace(Some(cursor));
        }
    }

    /// The Plot has `event`. It is not new if an earlier call wrote it but failed to say so.
    pub(crate) fn queue(&mut self, event: Event) {
        if self.last.as_ref() != Some(event.cursor()) {
            self.last = Some(event.cursor().clone());
            self.inbox.push_back(event);
        }
    }

    pub(crate) fn next(&self) -> Option<&Event> {
        self.inbox.front()
    }

    /// The turn of the next event ended.
    pub(crate) fn finished(&mut self) {
        let _finished = self.inbox.pop_front();
    }
}

/// Whether a saved bootstrap started another session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionChange {
    Same,
    New,
}

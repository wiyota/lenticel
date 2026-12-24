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
    /// Up to where the Plot has the session.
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
    ///
    /// The session goes on only if the Plot is as this runner left it. Otherwise another runner
    /// owned it in between, and what waits here may be handled already.
    pub(crate) fn load(&mut self, snapshot: &PlotSnapshot) -> Result<(), LinkError> {
        let place = snapshot
            .effective_resume_point()
            .map(|point| UpstreamCursor::new(point.session_epoch(), point.cursor().to_vec()));
        if place != self.last && !self.is_unsettled_kept(snapshot, place.as_ref()) {
            if let Some(session) = self.session.take() {
                tracing::info!("another runner owned the Plot meanwhile: connecting anew");
                session.upstream.abort();
            }
            self.saved = None;
            self.unsettled = None;
        }
        self.inbox = snapshot
            .inbox()
            .iter()
            .map(Event::try_from)
            .collect::<Result<_, _>>()?;
        self.last = place;
        Ok(())
    }

    /// Whether the Plot, which has the session up to `place`, took the last notice.
    fn is_unsettled_kept(&self, snapshot: &PlotSnapshot, place: Option<&UpstreamCursor>) -> bool {
        match &self.unsettled {
            // Another runner's session may start at the same place.
            Some(Notice::Save(bootstrap)) => {
                place == Some(&start_of(bootstrap))
                    && snapshot.session_bootstrap().is_some_and(|kept| {
                        kept.upstream_session_id() == bootstrap.upstream_session_id()
                    })
            }
            Some(Notice::Deliver { cursor, .. } | Notice::Pass(cursor)) => place == Some(cursor),
            Some(Notice::Show(_) | Notice::CaughtUp | _) | None => false,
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
        let start = start_of(&bootstrap);
        let before = self.saved.replace(bootstrap);
        if before.is_some_and(|before| before.session_epoch() == epoch) {
            SessionChange::Same
        } else {
            self.kept(start);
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
    pub(crate) fn kept(&mut self, cursor: UpstreamCursor) {
        if let Some(session) = &self.session {
            let _former = session.kept.send_replace(Some(cursor.clone()));
        }
        self.last = Some(cursor);
    }

    /// The Plot has `event`. It is not new if an earlier call wrote it but failed to say so.
    pub(crate) fn queue(&mut self, event: Event) {
        let is_new = self.last.as_ref() != Some(event.cursor());
        self.kept(event.cursor().clone());
        if is_new {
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

/// Where the session of `bootstrap` starts.
fn start_of(bootstrap: &SessionBootstrap) -> UpstreamCursor {
    let cursor = bootstrap.initial_cursor().to_vec();
    UpstreamCursor::new(bootstrap.session_epoch(), cursor)
}

/// Whether a saved bootstrap started another session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SessionChange {
    Same,
    New,
}

#[cfg(test)]
mod tests {
    use super::*;
    use lenticel_core::{MemoryPlot, PlotStore as _};

    fn cursor(seq: u8) -> UpstreamCursor {
        UpstreamCursor::new(1, vec![seq])
    }

    fn event(seq: u8) -> Event {
        Event::new(cursor(seq), format!("event {seq}"))
    }

    fn bootstrap(session: &str) -> SessionBootstrap {
        SessionBootstrap::new(1, session.as_bytes().to_vec(), vec![1], b"frames".to_vec())
    }

    /// A source with a session that has sent `notices`, and the way to send more.
    fn source(notices: impl IntoIterator<Item = Notice>) -> (Source, mpsc::Sender<Notice>) {
        let (sender, receiver) = mpsc::channel(NOTICES);
        for notice in notices {
            sender.try_send(notice).expect("room");
        }
        let mut source = Source::new(String::new(), String::new());
        source.session = Some(Session {
            notices: receiver,
            commands: mpsc::channel(1).0,
            kept: watch::channel(None).0,
            upstream: tokio::spawn(std::future::pending()),
        });
        (source, sender)
    }

    fn deliver(seq: u8) -> Notice {
        let Event { cursor, text } = event(seq);
        Notice::Deliver { cursor, text }
    }

    /// The source and the Plot after the session `a` started and event 2 was kept.
    async fn begun(more: Vec<Notice>) -> (Source, mpsc::Sender<Notice>, MemoryPlot) {
        let mut plot = MemoryPlot::new();
        let snapshot = plot.claim().expect("claim");
        let first = vec![Notice::Save(bootstrap("a")), deliver(2)];
        let (mut source, sender) = source(first.into_iter().chain(more));
        source.load(&snapshot).expect("load");
        let _save = source.notice().await.expect("save");
        plot.save_session_bootstrap(snapshot.generation(), &bootstrap("a"))
            .expect("saved");
        assert_eq!(source.saved_as(bootstrap("a")), SessionChange::New);
        source.settled();
        let _delivered = source.notice().await.expect("event");
        plot.receive(snapshot.generation(), &event(2).arrival())
            .expect("received");
        source.queue(event(2));
        source.settled();
        (source, sender, plot)
    }

    #[tokio::test]
    async fn the_session_outlives_a_program() {
        let (mut source, _sender, mut plot) = begun(vec![deliver(3)]).await;
        source.load(&plot.claim().expect("claim")).expect("load");
        assert_eq!(source.notice().await, Ok(deliver(3)));
        assert_eq!(source.next().map(Event::text), Some("event 2"));
    }

    /// The texts of all that waits.
    fn waiting(source: &Source) -> Vec<&str> {
        source.inbox.iter().map(Event::text).collect()
    }

    #[tokio::test]
    async fn the_session_outlives_a_write_that_did_not_apply() {
        let (mut source, _sender, mut plot) = begun(vec![deliver(3)]).await;
        assert_eq!(source.notice().await, Ok(deliver(3)));
        source.load(&plot.claim().expect("claim")).expect("load");
        assert_eq!(source.notice().await, Ok(deliver(3)), "told again");
        source.queue(event(3));
        assert_eq!(waiting(&source), ["event 2", "event 3"]);
    }

    #[tokio::test]
    async fn the_session_outlives_a_write_that_applied_unnoticed() {
        let (mut source, _sender, mut plot) = begun(vec![deliver(3)]).await;
        assert_eq!(source.notice().await, Ok(deliver(3)));
        let writer = plot.claim().expect("claim").generation();
        plot.receive(writer, &event(3).arrival()).expect("received");
        source.load(&plot.claim().expect("claim")).expect("load");
        assert_eq!(source.notice().await, Ok(deliver(3)), "told again");
        source.queue(event(3));
        assert_eq!(waiting(&source), ["event 2", "event 3"], "once");
    }

    #[tokio::test]
    async fn what_waits_is_dropped_once_another_runner_went_on() {
        let (mut source, sender, mut plot) = begun(vec![deliver(3), deliver(4)]).await;
        assert_eq!(source.notice().await, Ok(deliver(3)));
        let other = plot.claim().expect("claim").generation();
        for seq in 3..6 {
            plot.receive(other, &event(seq).arrival())
                .expect("received");
        }
        source.load(&plot.claim().expect("claim")).expect("load");
        assert!(source.session.is_none(), "connects anew");
        assert!(source.saved().is_none());
        assert!(source.unsettled.is_none());
        assert!(sender.is_closed());
        assert_eq!(source.inbox.len(), 4);
    }

    #[tokio::test]
    async fn a_session_that_another_runner_opened_is_not_taken_for_ours() {
        for (session, goes_on) in [("a", true), ("b", false)] {
            let mut plot = MemoryPlot::new();
            let (mut source, _sender) = source([Notice::Save(bootstrap("a"))]);
            source.load(&plot.claim().expect("claim")).expect("load");
            let _unsettled = source.notice().await.expect("save");
            let other = plot.claim().expect("claim").generation();
            plot.save_session_bootstrap(other, &bootstrap(session))
                .expect("saved");
            source.load(&plot.claim().expect("claim")).expect("load");
            assert_eq!(source.session.is_some(), goes_on, "{session}");
        }
    }
}

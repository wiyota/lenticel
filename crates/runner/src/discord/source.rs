//! The bot's session with Discord. It outlives the programs that handle its events.

use lenticel_core::{Arrival, PlotSnapshot, ReceivedEvent, SessionBootstrap, UpstreamCursor};
use lenticel_ws::discord::{Identity, Link, LinkError, Notice, Stopped as Ended, Upstream};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use crate::line::Write;
use crate::worker::Stopped;

/// Notices that wait for the Plot.
const NOTICES: usize = 64;
const COMMANDS: usize = 64;

/// The running session.
#[derive(Debug)]
struct Session {
    notices: mpsc::Receiver<Notice>,
    commands: mpsc::Sender<String>,
    kept: watch::Sender<Option<UpstreamCursor>>,
    upstream: JoinHandle<Ended>,
}

/// The bot's session, once a program identified.
#[derive(Debug)]
pub(crate) struct DiscordSource {
    token: String,
    gateway_url: String,
    session: Option<Session>,
    saved: Option<SessionBootstrap>,
    /// Up to where the Plot has the session.
    last: Option<UpstreamCursor>,
    /// Notice that the Plot may not have, because the call that wrote it failed.
    unsettled: Option<Notice>,
}

impl DiscordSource {
    pub(crate) const fn new(token: String, gateway_url: String) -> Self {
        Self {
            token,
            gateway_url,
            session: None,
            saved: None,
            last: None,
            unsettled: None,
        }
    }

    /// Prepares for a program that starts from `snapshot`.
    ///
    /// The session goes on only if the Plot is as this runner left it. Otherwise another runner
    /// owned it in between, and what waits here may be handled already.
    pub(crate) fn load(&mut self, snapshot: &PlotSnapshot) {
        let place = place_of(snapshot);
        if place != self.last && !self.is_unsettled_kept(snapshot, place.as_ref()) {
            if let Some(session) = self.session.take() {
                tracing::info!("another runner owned the Plot meanwhile: connecting anew");
                session.upstream.abort();
            }
            self.saved = None;
            self.unsettled = None;
        }
        self.last = place;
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

    /// Next notice, or why there are no more. Can be cancelled.
    ///
    /// The same one comes again until it is [settled](Self::settled).
    pub(crate) async fn notice(&mut self) -> Result<Notice, Stopped> {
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
            None => Err(match (&mut session.upstream).await {
                Ok(Ended::Refused { code }) => {
                    Stopped::Refused(format!("Discord closed the connection with code {code}"))
                }
                Ok(_) | Err(_) => Stopped::Unusable("the Discord session ended".to_owned()),
            }),
        }
    }

    /// What the Plot has to keep before `notice` is [settled](Self::settled).
    pub(crate) fn write_of(notice: &Notice) -> Option<Write> {
        match notice {
            Notice::Save(bootstrap) => Some(Write::Session(bootstrap.clone())),
            Notice::Deliver { cursor, text } => {
                let event = ReceivedEvent::new(cursor.clone(), text.clone().into_bytes());
                Some(Write::Arrival(Arrival::Event(event)))
            }
            Notice::Pass(cursor) => Some(Write::Arrival(Arrival::Passed(cursor.clone()))),
            Notice::Show(_) | Notice::CaughtUp | _ => None,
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
}

/// Up to where the Plot has the session.
fn place_of(snapshot: &PlotSnapshot) -> Option<UpstreamCursor> {
    snapshot
        .effective_resume_point()
        .map(|point| UpstreamCursor::new(point.session_epoch(), point.cursor().to_vec()))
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
    use lenticel_core::{Generation, MemoryPlot, PlotStore as _, Reception};

    fn cursor(seq: u8) -> UpstreamCursor {
        UpstreamCursor::new(1, vec![seq])
    }

    fn arrival(seq: u8) -> Arrival {
        match DiscordSource::write_of(&deliver(seq)) {
            Some(Write::Arrival(arrival)) => arrival,
            other => panic!("{other:?}"),
        }
    }

    fn bootstrap(session: &str) -> SessionBootstrap {
        SessionBootstrap::new(1, session.as_bytes().to_vec(), vec![1], b"frames".to_vec())
    }

    /// A source with a session that has sent `notices`, and the way to send more.
    fn source(notices: impl IntoIterator<Item = Notice>) -> (DiscordSource, mpsc::Sender<Notice>) {
        let (sender, receiver) = mpsc::channel(NOTICES);
        for notice in notices {
            sender.try_send(notice).expect("room");
        }
        let mut source = DiscordSource::new(String::new(), String::new());
        source.session = Some(Session {
            notices: receiver,
            commands: mpsc::channel(1).0,
            kept: watch::channel(None).0,
            upstream: tokio::spawn(std::future::pending()),
        });
        (source, sender)
    }

    fn deliver(seq: u8) -> Notice {
        Notice::Deliver {
            cursor: cursor(seq),
            text: format!("event {seq}"),
        }
    }

    fn keep(plot: &mut MemoryPlot, writer: Generation, arrival: &Arrival) {
        let reception = plot.receive(writer, arrival).expect("received");
        assert_eq!(reception, Reception::New);
    }

    /// The source and the Plot after the session `a` started and event 2 was kept.
    async fn begun(more: Vec<Notice>) -> (DiscordSource, mpsc::Sender<Notice>, MemoryPlot) {
        let mut plot = MemoryPlot::new();
        let snapshot = plot.claim().expect("claim");
        let first = vec![Notice::Save(bootstrap("a")), deliver(2)];
        let (mut source, sender) = source(first.into_iter().chain(more));
        source.load(&snapshot);
        let _save = source.notice().await.expect("save");
        plot.save_session_bootstrap(snapshot.generation(), &bootstrap("a"))
            .expect("saved");
        assert_eq!(source.saved_as(bootstrap("a")), SessionChange::New);
        source.settled();
        let _delivered = source.notice().await.expect("event");
        keep(&mut plot, snapshot.generation(), &arrival(2));
        source.kept(cursor(2));
        source.settled();
        (source, sender, plot)
    }

    #[tokio::test]
    async fn the_session_outlives_a_program() {
        let (mut source, _sender, mut plot) = begun(vec![deliver(3)]).await;
        source.load(&plot.claim().expect("claim"));
        assert_eq!(source.notice().await, Ok(deliver(3)));
    }

    #[tokio::test]
    async fn the_session_outlives_a_write_that_did_not_apply() {
        let (mut source, _sender, mut plot) = begun(vec![deliver(3)]).await;
        assert_eq!(source.notice().await, Ok(deliver(3)));
        source.load(&plot.claim().expect("claim"));
        assert_eq!(source.notice().await, Ok(deliver(3)), "told again");
    }

    #[tokio::test]
    async fn the_session_outlives_a_write_that_applied_unnoticed() {
        let (mut source, _sender, mut plot) = begun(vec![deliver(3)]).await;
        assert_eq!(source.notice().await, Ok(deliver(3)));
        let writer = plot.claim().expect("claim").generation();
        keep(&mut plot, writer, &arrival(3));
        source.load(&plot.claim().expect("claim"));
        assert_eq!(source.notice().await, Ok(deliver(3)), "told again");
    }

    #[tokio::test]
    async fn what_waits_is_dropped_once_another_runner_went_on() {
        let (mut source, sender, mut plot) = begun(vec![deliver(3), deliver(4)]).await;
        assert_eq!(source.notice().await, Ok(deliver(3)));
        let other = plot.claim().expect("claim").generation();
        for seq in 3..6 {
            keep(&mut plot, other, &arrival(seq));
        }
        source.load(&plot.claim().expect("claim"));
        assert!(source.session.is_none(), "connects anew");
        assert!(source.saved().is_none());
        assert!(source.unsettled.is_none());
        assert!(sender.is_closed());
    }

    #[tokio::test]
    async fn a_session_that_another_runner_opened_is_not_taken_for_ours() {
        for (session, goes_on) in [("a", true), ("b", false)] {
            let mut plot = MemoryPlot::new();
            let (mut source, _sender) = source([Notice::Save(bootstrap("a"))]);
            source.load(&plot.claim().expect("claim"));
            let _unsettled = source.notice().await.expect("save");
            let other = plot.claim().expect("claim").generation();
            plot.save_session_bootstrap(other, &bootstrap(session))
                .expect("saved");
            source.load(&plot.claim().expect("claim"));
            assert_eq!(source.session.is_some(), goes_on, "{session}");
        }
    }
}

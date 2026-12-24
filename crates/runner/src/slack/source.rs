//! The app's connection to Slack. It outlives the programs that handle its events.

use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lenticel_core::{Arrival, Identity, PlotSnapshot, ReceivedEvent, Reception, UpstreamCursor};
use lenticel_ws::slack::{Envelope, Expects, Reply, Stopped as Ended, Upstream};
use sha2::{Digest as _, Sha256};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until};

use crate::inbox::Room;
use crate::worker::Stopped;

/// Envelopes and replies on their way between the connection and the runner.
const WAITING: usize = 64;
/// Slack has no sessions, so all of its events are of one.
const EPOCH: u64 = 1;
/// How long Slack may send an event again. It gives an event up after two hours at the latest.
const RESENT: Duration = Duration::from_secs(2 * 60 * 60);
/// How long the program has to answer a command. Slack waits 3 seconds, on its own clock.
const ANSWER: Duration = Duration::from_secs(2);

/// The running connection.
#[derive(Debug)]
struct Session {
    envelopes: mpsc::Receiver<Envelope>,
    replies: mpsc::Sender<Reply>,
    upstream: JoinHandle<Ended>,
}

/// An envelope that the Plot may not have.
#[derive(Debug, Clone)]
struct Fresh {
    envelope: Envelope,
    arrived: SystemTime,
}

/// The app's connection, and what Slack has to be told.
#[derive(Debug)]
pub(crate) struct SlackSource {
    upstream: Upstream,
    session: Option<Session>,
    unsettled: Option<Fresh>,
    /// The place of the last event that the Plot has. The runner counts them itself.
    last: u64,
    /// The kept envelopes that the program may still answer, and until when.
    unanswered: BTreeMap<String, Instant>,
}

impl SlackSource {
    pub(crate) fn new(api_url: String, app_token: String) -> Self {
        Self {
            upstream: Upstream::new(api_url, app_token),
            session: None,
            unsettled: None,
            last: 0,
            unanswered: BTreeMap::new(),
        }
    }

    /// Goes on after the last event in `snapshot`.
    pub(super) fn load(&mut self, snapshot: &PlotSnapshot) -> Result<(), Stopped> {
        self.last = match snapshot.upstream_cursor() {
            None => 0,
            Some(cursor) => cursor.cursor().try_into().map_or_else(
                |_| Err(Stopped::Unusable("the Plot is not one of Slack".to_owned())),
                |place| Ok(u64::from_be_bytes(place)),
            )?,
        };
        Ok(())
    }

    pub(super) const fn is_connected(&self) -> bool {
        self.session.is_some()
    }

    pub(super) fn connect(&mut self) {
        if self.session.is_some() {
            return;
        }
        let (sender, envelopes) = mpsc::channel(WAITING);
        let (replies, receiver) = mpsc::channel(WAITING);
        self.session = Some(Session {
            envelopes,
            replies,
            upstream: tokio::spawn(self.upstream.clone().run(sender, receiver)),
        });
    }

    /// Next envelope for the Plot, or why there are no more. Can be cancelled.
    ///
    /// The same one comes again until it is [settled](Self::settled).
    async fn arrival(&mut self) -> Result<Arrival, Stopped> {
        let fresh = if let Some(fresh) = &self.unsettled {
            fresh
        } else {
            let Some(session) = &mut self.session else {
                return std::future::pending().await;
            };
            let Some(envelope) = session.envelopes.recv().await else {
                return Err(match (&mut session.upstream).await {
                    Ok(Ended::Refused(error)) => Stopped::Refused(format!("Slack says {error}")),
                    Ok(_) | Err(_) => Stopped::Unusable("the connection to Slack ended".to_owned()),
                });
            };
            self.unsettled.insert(Fresh {
                envelope,
                arrived: SystemTime::now(),
            })
        };
        Ok(fresh.at(self.last.saturating_add(1)))
    }

    /// The Plot has the last arrival, so Slack can be told.
    pub(super) fn settled(&mut self, reception: Reception) {
        let Some(Fresh { envelope, .. }) = self.unsettled.take() else {
            return;
        };
        if reception == Reception::New {
            self.last = self.last.saturating_add(1);
            if envelope.expects() == Expects::Answer
                && let Some(until) = Instant::now().checked_add(ANSWER)
            {
                let _former = self.unanswered.insert(envelope.id().to_owned(), until);
                return;
            }
        }
        self.tell(Reply::receipt(envelope.id()));
    }

    /// Passes on what the program says about an envelope, if Slack still waits for it.
    pub(super) fn answered(&mut self, reply: Reply) {
        if self.unanswered.remove(reply.envelope()).is_some() {
            self.tell(reply);
        }
    }

    /// Which answer the program has the least time left for, and until when.
    fn first_unanswered(&self) -> Option<(String, Instant)> {
        let first = self.unanswered.iter().min_by_key(|(_, until)| **until);
        first.map(|(id, until)| (id.clone(), *until))
    }

    /// Waits for an envelope for the Plot, if there is `room`, or until the program is too late
    /// to answer one, which Slack is then told arrived. Can be cancelled.
    pub(super) async fn next(&mut self, room: Room) -> Result<Option<Arrival>, Stopped> {
        let late = passed(self.first_unanswered());
        tokio::select! {
            arrival = self.arrival(), if room == Room::Left => arrival.map(Some),
            id = late => {
                let _late = self.unanswered.remove(&id);
                tracing::warn!("the program did not answer a command or a form in time");
                self.tell(Reply::receipt(id));
                Ok(None)
            }
        }
    }

    fn tell(&self, reply: Reply) {
        let sent = self.session.as_ref().map(|s| s.replies.try_send(reply));
        if !matches!(sent, Some(Ok(()))) {
            // Slack sends the event again, and hears then that it is known.
            tracing::warn!("dropped a reply to Slack");
        }
    }
}

impl Fresh {
    /// The event as the one at `place`.
    fn at(&self, place: u64) -> Arrival {
        let cursor = UpstreamCursor::new(EPOCH, place.to_be_bytes().to_vec());
        let event = ReceivedEvent::new(cursor, self.envelope.text().as_bytes().to_vec());
        let until = self.arrived.checked_add(RESENT).unwrap_or(self.arrived);
        let digest = Sha256::digest(self.envelope.name()).into();
        Arrival::Named(
            event,
            Identity::new(digest, millis(self.arrived), millis(until)),
        )
    }
}

async fn passed(first: Option<(String, Instant)>) -> String {
    let Some((id, until)) = first else {
        return std::future::pending().await;
    };
    sleep_until(until).await;
    id
}

fn millis(time: SystemTime) -> u64 {
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

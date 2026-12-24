//! The bot's updates on their way to the Plot.

use std::collections::VecDeque;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use lenticel_core::{Arrival, PlotSnapshot, ReceivedEvent, UpstreamCursor};
use lenticel_ws::telegram::{AskError, Update, Upstream, Wanted};
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, sleep_until};

use crate::inbox::Room;
use crate::worker::Stopped;

/// Telegram has no sessions, so all of its updates are of one.
const EPOCH: u64 = 1;
/// Telegram keeps an update for a day. After a week without any it numbers them anew. So after this
/// time none can come twice, and the next may have a lower number.
const FORGOTTEN: Duration = Duration::from_secs(2 * 24 * 60 * 60);

/// Where the bot is in its updates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Place {
    id: u64,
    arrived_ms: u64,
}

impl Place {
    fn cursor(self) -> UpstreamCursor {
        let bytes = [self.id.to_be_bytes(), self.arrived_ms.to_be_bytes()];
        UpstreamCursor::new(EPOCH, bytes.concat())
    }

    /// The place that `cursor` stands for, if it is one of Telegram.
    pub(super) fn of(cursor: &UpstreamCursor) -> Option<Self> {
        let (id, arrived) = cursor.cursor().split_first_chunk()?;
        Some(Self {
            id: u64::from_be_bytes(*id),
            arrived_ms: u64::from_be_bytes(arrived.try_into().ok()?),
        })
    }

    pub(super) const fn id(self) -> u64 {
        self.id
    }

    /// The last update that Telegram may still have.
    fn known_at(self, now: SystemTime) -> Option<u64> {
        let age = Duration::from_millis(millis(now).saturating_sub(self.arrived_ms));
        (age < FORGOTTEN).then_some(self.id)
    }
}

/// What [`TelegramSource::next`] found.
#[derive(Debug)]
pub(super) enum Found {
    /// The Plot has to keep this before the next one.
    Arrival(Arrival),
    /// Telegram can be asked, which makes it forget all that the Plot has.
    Askable,
}

type Asked = (Upstream, Result<Vec<Update>, AskError>);

/// The bot's updates. It outlives the programs that handle them.
#[derive(Debug)]
pub(crate) struct TelegramSource {
    upstream: Upstream,
    /// The last update that the Plot has.
    last: Option<Place>,
    /// What the program asked for, once it did.
    wanted: Option<Wanted>,
    /// The question that Telegram has, if any.
    asking: JoinSet<Asked>,
    not_before: Instant,
    /// Updates that the Plot may not have.
    fresh: VecDeque<(Place, Update)>,
}

impl TelegramSource {
    pub(crate) fn new(upstream: Upstream) -> Self {
        Self {
            upstream,
            last: None,
            wanted: None,
            asking: JoinSet::new(),
            not_before: Instant::now(),
            fresh: VecDeque::new(),
        }
    }

    /// Goes on after the last event in `snapshot`.
    pub(super) fn load(&mut self, snapshot: &PlotSnapshot) -> Result<(), Stopped> {
        let last =
            match snapshot.upstream_cursor() {
                None => None,
                Some(cursor) => Some(Place::of(cursor).ok_or_else(|| {
                    Stopped::Unusable("the Plot is not one of Telegram".to_owned())
                })?),
            };
        if last != self.last {
            // Another runner went on in the meantime.
            self.fresh.clear();
            self.asking.abort_all();
            self.asking = JoinSet::new();
            self.last = last;
        }
        Ok(())
    }

    /// The program takes such updates.
    pub(super) fn want(&mut self, wanted: Wanted) {
        self.wanted = Some(wanted);
    }

    /// Asks Telegram, unless that is going on.
    pub(super) fn ask(&mut self) {
        if !self.asking.is_empty() || !self.fresh.is_empty() {
            return;
        }
        let last = self.last.and_then(|last| last.known_at(SystemTime::now()));
        let wanted = self.wanted.clone().unwrap_or_default().after(last);
        let mut upstream = self.upstream.clone();
        let _asking = self.asking.spawn(async move {
            let updates = upstream.updates(wanted).await;
            (upstream, updates)
        });
    }

    /// The Plot has the last arrival.
    pub(super) fn settled(&mut self) {
        if let Some((place, _)) = self.fresh.pop_front() {
            self.last = Some(place);
        }
    }

    /// Waits for an update, or until it is time to ask for some. Can be cancelled.
    ///
    /// The same one comes again until it is [settled](Self::settled).
    pub(super) async fn next(&mut self, room: Room) -> Result<Found, Stopped> {
        loop {
            if let Some((place, update)) = self.fresh.front() {
                let text = update.text().as_bytes().to_vec();
                let event = ReceivedEvent::new(place.cursor(), text);
                return match room {
                    Room::Left => Ok(Found::Arrival(Arrival::Event(event))),
                    Room::Full => std::future::pending().await,
                };
            }
            if let Some(asked) = self.asking.join_next().await {
                self.asked(asked)?;
            } else if self.wanted.is_none() {
                return std::future::pending().await;
            } else {
                sleep_until(self.not_before).await;
                return Ok(Found::Askable);
            }
        }
    }

    fn asked(&mut self, asked: Result<Asked, JoinError>) -> Result<(), Stopped> {
        let (upstream, updates) =
            asked.map_err(|_| Stopped::Unusable("the way to Telegram ended".to_owned()))?;
        self.upstream = upstream;
        match updates {
            Ok(updates) => {
                let arrived_ms = millis(SystemTime::now());
                let places = updates.into_iter().map(|update| {
                    let id = update.id();
                    (Place { id, arrived_ms }, update)
                });
                self.fresh.extend(places);
            }
            Err(AskError::Refused(why)) => {
                return Err(Stopped::Refused(format!("Telegram says {why}")));
            }
            Err(AskError::Broken(why, pause)) => {
                tracing::warn!(why, "cannot get updates from Telegram");
                let now = Instant::now();
                self.not_before = now.checked_add(pause).unwrap_or(now);
            }
            Err(other) => tracing::warn!(%other, "cannot get updates from Telegram"),
        }
        Ok(())
    }
}

fn millis(time: SystemTime) -> u64 {
    let since = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_is_known_for_two_days() {
        let place = Place {
            id: 7,
            arrived_ms: 1000,
        };
        assert_eq!(Place::of(&place.cursor()), Some(place));
        assert_eq!(Place::of(&UpstreamCursor::new(1, vec![0; 8])), None);
        let after = |days: u64| {
            let since = Duration::from_secs(days.saturating_mul(24 * 60 * 60));
            place.known_at(UNIX_EPOCH.checked_add(since).expect("time"))
        };
        assert_eq!(after(0), Some(7), "a clock that went back");
        assert_eq!(after(2), Some(7));
        assert_eq!(after(3), None);
    }
}

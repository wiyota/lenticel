//! The connections of one program. Libraries open one for each user whose events they want.

use std::collections::{BTreeMap, BTreeSet};
use std::future::poll_fn;
use std::pin::pin;
use std::task::{Context, Poll};

use lenticel_ws::twitch::{GuestConnection, GuestEvent, Subscription};
use serde_json::Value;

/// One connection.
#[derive(Debug)]
struct Guest {
    connection: GuestConnection,
    subscribed: BTreeSet<Subscription>,
}

/// What happened on one of the connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Said {
    /// Every connection that got the event of this turn has dispatched it.
    Reached(u64),
    /// One is gone that had not dispatched the event of a turn.
    Interrupted,
    Closed,
    Nothing,
}

/// All connections of the program.
#[derive(Debug, Default)]
pub(super) struct Guests {
    /// By the id of the session.
    open: BTreeMap<String, Guest>,
    /// Those that got an event and did not say yet that they dispatched it.
    busy: BTreeSet<String>,
}

impl Guests {
    pub(super) fn add(&mut self, connection: GuestConnection) {
        let id = connection.id().to_owned();
        let guest = Guest {
            connection,
            subscribed: BTreeSet::new(),
        };
        let _none = self.open.insert(id, guest);
    }

    pub(super) fn is_empty(&self) -> bool {
        self.open.is_empty()
    }

    pub(super) fn has(&self, session: &str) -> bool {
        self.open.contains_key(session)
    }

    pub(super) fn subscribe(&mut self, session: &str, subscription: Subscription) {
        if let Some(guest) = self.open.get_mut(session) {
            let _new = guest.subscribed.insert(subscription);
        }
    }

    pub(super) fn unsubscribe(&mut self, is_over: impl Fn(&Subscription) -> bool) {
        for guest in self.open.values_mut() {
            guest.subscribed.retain(|one| !is_over(one));
        }
    }

    /// Every subscription, with its session.
    pub(super) fn subscriptions(&self) -> impl Iterator<Item = (&str, &Subscription)> {
        self.open
            .iter()
            .flat_map(|(id, guest)| guest.subscribed.iter().map(|one| (id.as_str(), one)))
    }

    pub(super) fn subscribed(&self) -> BTreeSet<Subscription> {
        self.subscriptions().map(|(_, one)| one.clone()).collect()
    }

    /// Tells every connection that it is still one. `now` is in the format of RFC 3339.
    pub(super) fn keep_alive(&mut self, now: &str) {
        for guest in self.open.values_mut() {
            guest.connection.keep_alive(now);
        }
    }

    /// Sends `frame` for `turn` to those with a subscription that `is_meant`, or to any one, which
    /// ignores it.
    pub(super) fn send(
        &mut self,
        turn: u64,
        frame: &Value,
        is_meant: impl Fn(&Subscription) -> bool,
    ) {
        let mut meant: Vec<_> = self
            .subscriptions()
            .filter(|(_, one)| is_meant(one))
            .map(|(id, _)| id.to_owned())
            .collect();
        if meant.is_empty() {
            meant.extend(self.open.keys().next().cloned());
        }
        self.busy = meant.into_iter().collect();
        for (id, guest) in &mut self.open {
            if self.busy.contains(id) {
                guest.connection.push(frame);
                guest.connection.probe(turn);
            }
        }
    }

    fn poll(&mut self, context: &mut Context<'_>) -> Poll<(String, Option<GuestEvent>)> {
        let mut words = self.open.iter_mut().map(|(id, guest)| {
            let word = pin!(guest.connection.next()).poll(context);
            word.map(|event| (id.clone(), event))
        });
        words.find(Poll::is_ready).unwrap_or(Poll::Pending)
    }

    /// Waits for a word on any of the connections. Can be cancelled.
    pub(super) async fn next(&mut self) -> Said {
        let (id, event) = poll_fn(|context| self.poll(context)).await;
        let was_busy = self.busy.remove(&id);
        match event {
            Some(GuestEvent::Reached(turn)) if was_busy && self.busy.is_empty() => {
                Said::Reached(turn)
            }
            Some(_) => Said::Nothing,
            None => {
                let _closed = self.open.remove(&id);
                if was_busy {
                    Said::Interrupted
                } else {
                    Said::Closed
                }
            }
        }
    }
}

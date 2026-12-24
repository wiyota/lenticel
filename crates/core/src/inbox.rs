//! Events that upstream will not send again, kept until their turns end.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::fence::UpstreamCursor;

/// An upstream event and where it stands in its session.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct ReceivedEvent {
    cursor: UpstreamCursor,
    payload: Vec<u8>,
}

impl ReceivedEvent {
    /// `payload` is what the container is given, in whatever form the connection port keeps it.
    #[must_use]
    pub const fn new(cursor: UpstreamCursor, payload: Vec<u8>) -> Self {
        Self { cursor, payload }
    }

    /// Position of the event in its session.
    #[must_use]
    pub const fn cursor(&self) -> &UpstreamCursor {
        &self.cursor
    }

    /// The event itself.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

/// By what to recognize an event that upstream sends again, and for how long.
///
/// For an upstream that sends an event until it is told that the event arrived. The answer can get
/// lost, or come too late, so the same event comes at another place in the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Identity {
    digest: [u8; 32],
    arrived_ms: u64,
    until_ms: u64,
}

impl Identity {
    /// The event whose name upstream gave has `digest`. It arrived at `arrived_ms`, in milliseconds
    /// since 1970, and upstream does not send it again after `until_ms`.
    #[must_use]
    pub const fn new(digest: [u8; 32], arrived_ms: u64, until_ms: u64) -> Self {
        Self {
            digest,
            arrived_ms,
            until_ms,
        }
    }

    /// When it arrived, in milliseconds since 1970.
    #[must_use]
    pub const fn arrived_ms(&self) -> u64 {
        self.arrived_ms
    }

    /// What the Plot has to remember.
    #[must_use]
    pub const fn known(self) -> KnownEvent {
        KnownEvent {
            until_ms: self.until_ms,
            digest: self.digest,
        }
    }
}

/// An event that the Plot recognizes, also after its turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct KnownEvent {
    until_ms: u64,
    digest: [u8; 32],
}

impl KnownEvent {
    /// The event with this digest of its name, until this time in milliseconds since 1970.
    #[must_use]
    pub const fn new(digest: [u8; 32], until_ms: u64) -> Self {
        Self { until_ms, digest }
    }

    /// Digest of the event's name.
    #[must_use]
    pub const fn digest(&self) -> &[u8; 32] {
        &self.digest
    }

    /// When it can be forgotten, in milliseconds since 1970.
    #[must_use]
    pub const fn until_ms(&self) -> u64 {
        self.until_ms
    }
}

/// What upstream sent, for [`crate::PlotStore::receive`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Arrival {
    /// It becomes a turn.
    Event(ReceivedEvent),
    /// It becomes a turn unless the Plot knows it already, whatever its cursor.
    Named(ReceivedEvent, Identity),
    /// It is no event for the container, but the session has moved past it.
    Passed(UpstreamCursor),
}

impl Arrival {
    /// Where the session stands after it.
    #[must_use]
    pub const fn cursor(&self) -> &UpstreamCursor {
        match self {
            Self::Event(event) | Self::Named(event, _) => event.cursor(),
            Self::Passed(cursor) => cursor,
        }
    }

    /// The event, if it is one for the container.
    #[must_use]
    pub const fn event(&self) -> Option<&ReceivedEvent> {
        match self {
            Self::Event(event) | Self::Named(event, _) => Some(event),
            Self::Passed(_) => None,
        }
    }

    /// By what the event is recognized, if upstream may send it again.
    #[must_use]
    pub const fn identity(&self) -> Option<Identity> {
        match self {
            Self::Named(_, identity) => Some(*identity),
            Self::Event(_) | Self::Passed(_) => None,
        }
    }
}

/// Whether an [`Arrival`] changed anything.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Reception {
    /// The Plot has it now.
    New,
    /// The Plot had it before, from a call whose answer got lost, or because upstream sent it
    /// again. Nothing changed, not even the resume cursor.
    Known,
}

/// What a store has to write for an [`Arrival`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub struct Receipt {
    reception: Reception,
    forgotten: Vec<KnownEvent>,
}

impl Receipt {
    pub(crate) const KNOWN: Self = Self::new(Reception::Known, Vec::new());

    pub(crate) const fn new(reception: Reception, forgotten: Vec<KnownEvent>) -> Self {
        Self {
            reception,
            forgotten,
        }
    }

    /// The answer. Only a [`Reception::New`] arrival is written.
    #[must_use]
    pub const fn reception(&self) -> Reception {
        self.reception
    }

    /// The known events that are no longer needed. The one that arrived is never among them.
    #[must_use]
    pub fn forgotten(&self) -> &[KnownEvent] {
        &self.forgotten
    }
}

/// The events that upstream may send again though the Plot has them.
#[derive(Debug, Clone, Default)]
pub(crate) struct Known {
    until: BTreeMap<[u8; 32], u64>,
    by_time: BTreeSet<KnownEvent>,
}

impl Known {
    /// Adds the event of `identity` and drops those that are no longer needed, or returns `None`
    /// if it is known.
    pub(crate) fn add(&mut self, identity: Identity) -> Option<Vec<KnownEvent>> {
        let until = self.until.get(&identity.digest);
        if until.is_some_and(|until| *until > identity.arrived_ms) {
            return None;
        }
        let mut forgotten = Vec::new();
        while let Some(first) = self.by_time.first().copied()
            && first.until_ms <= identity.arrived_ms
        {
            let _first = self.by_time.pop_first();
            let _until = self.until.remove(&first.digest);
            // The caller writes the new time over the old one.
            if first.digest != identity.digest {
                forgotten.push(first);
            }
        }
        self.insert(identity.known());
        Some(forgotten)
    }

    fn insert(&mut self, event: KnownEvent) {
        let _former = self.until.insert(event.digest, event.until_ms);
        let _is_new = self.by_time.insert(event);
    }

    pub(crate) fn contains(&self, digest: &[u8; 32]) -> bool {
        self.until.contains_key(digest)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = &KnownEvent> {
        self.by_time.iter()
    }
}

impl From<Vec<KnownEvent>> for Known {
    fn from(events: Vec<KnownEvent>) -> Self {
        let mut known = Self::default();
        for event in events {
            known.insert(event);
        }
        known
    }
}

/// Events waiting for their turns, in the order of their arrival.
#[derive(Debug, Clone, Default)]
pub(crate) struct Inbox(VecDeque<ReceivedEvent>);

impl Inbox {
    pub(crate) fn iter(&self) -> impl ExactSizeIterator<Item = &ReceivedEvent> {
        self.0.iter()
    }

    pub(crate) fn next(&self) -> Option<&UpstreamCursor> {
        self.0.front().map(ReceivedEvent::cursor)
    }

    pub(crate) fn push(&mut self, event: ReceivedEvent) {
        self.0.push_back(event);
    }

    pub(crate) fn contains(&self, cursor: &UpstreamCursor) -> bool {
        self.0.iter().any(|event| event.cursor() == cursor)
    }

    /// Drops the events up to the one at `cursor`, which has to be among them.
    pub(crate) fn finish(&mut self, cursor: &UpstreamCursor) {
        while let Some(event) = self.0.pop_front() {
            if event.cursor() == cursor {
                return;
            }
        }
    }
}

impl From<Vec<ReceivedEvent>> for Inbox {
    fn from(events: Vec<ReceivedEvent>) -> Self {
        Self(events.into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn event(name: u8, at: u64) -> Identity {
        Identity::new([name; 32], at, at.saturating_add(10))
    }

    #[test]
    fn an_event_is_known_for_a_while() {
        let mut known = Known::default();
        assert_eq!(known.add(event(1, 0)), Some(vec![]));
        assert_eq!(known.add(event(2, 5)), Some(vec![]));
        assert_eq!(known.add(event(1, 9)), None, "until its time");
        let first = event(1, 0).known();
        assert_eq!(known.add(event(3, 10)), Some(vec![first]), "over");
        assert_eq!(known.add(event(1, 11)), Some(vec![]), "new again");
    }

    #[test]
    fn an_event_that_comes_back_late_is_not_forgotten_with_its_former_self() {
        let mut known = Known::default();
        let _first = known.add(event(1, 0));
        assert_eq!(known.add(event(1, 10)), Some(vec![]));
        assert_eq!(known.iter().collect::<Vec<_>>(), [&event(1, 10).known()]);
        assert_eq!(known.add(event(1, 19)), None);
    }

    #[test]
    fn what_is_known_survives_a_claim() {
        let mut known = Known::default();
        for name in 0..3 {
            let _added = known.add(event(name, name.into()));
        }
        let mut again = Known::from(known.iter().copied().collect::<Vec<_>>());
        assert_eq!(again.add(event(2, 3)), None);
        assert!(again.iter().eq(known.iter()));
    }
}

//! Events that upstream will not send again, kept until their turns end.

use std::collections::VecDeque;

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

/// What upstream sent, for [`crate::PlotStore::receive`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Arrival {
    /// It becomes a turn.
    Event(ReceivedEvent),
    /// It is no event for the container, but the session has moved past it.
    Passed(UpstreamCursor),
}

impl Arrival {
    /// Where the session stands after it.
    #[must_use]
    pub const fn cursor(&self) -> &UpstreamCursor {
        match self {
            Self::Event(event) => event.cursor(),
            Self::Passed(cursor) => cursor,
        }
    }
}

/// Whether an [`Arrival`] changed anything.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reception {
    /// It has to be written.
    New,
    /// It was written before, by a call whose answer got lost.
    Known,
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

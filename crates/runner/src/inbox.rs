//! The events that wait for their turns, whatever service they came from.

use std::collections::VecDeque;

use lenticel_core::{PlotSnapshot, ReceivedEvent, UpstreamCursor};

use crate::worker::Stopped;

/// Events in the Plot; beyond that, no more are taken from the service.
const LIMIT: usize = 256;

/// An event whose turn has not ended. The Plot has it too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Event {
    cursor: UpstreamCursor,
    text: String,
}

impl Event {
    pub(crate) const fn cursor(&self) -> &UpstreamCursor {
        &self.cursor
    }

    pub(crate) fn text(&self) -> &str {
        &self.text
    }
}

impl TryFrom<&ReceivedEvent> for Event {
    type Error = Stopped;

    fn try_from(received: &ReceivedEvent) -> Result<Self, Stopped> {
        let text = String::from_utf8(received.payload().to_vec())
            .map_err(|error| Stopped::Unusable(format!("an event that is no text: {error}")))?;
        Ok(Self {
            cursor: received.cursor().clone(),
            text,
        })
    }
}

/// Whether the inbox takes another event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Room {
    Left,
    Full,
}

/// The kept events of one run, in the order of their arrival.
#[derive(Debug)]
pub(crate) struct Inbox(VecDeque<Event>);

impl Inbox {
    pub(crate) fn new(snapshot: &PlotSnapshot) -> Result<Self, Stopped> {
        let waiting = snapshot.inbox().iter().map(Event::try_from);
        Ok(Self(waiting.collect::<Result<_, _>>()?))
    }

    pub(crate) fn room(&self) -> Room {
        if self.0.len() < LIMIT {
            Room::Left
        } else {
            Room::Full
        }
    }

    /// The Plot has `event` now, and did not have it before.
    pub(crate) fn add(&mut self, event: Event) {
        self.0.push_back(event);
    }

    pub(crate) fn next(&self) -> Option<&Event> {
        self.0.front()
    }

    /// The turn of the next event ended.
    pub(crate) fn finished(&mut self) {
        let _finished = self.0.pop_front();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lenticel_core::{MemoryPlot, PlotStore as _};

    fn event(seq: u16) -> Event {
        let cursor = UpstreamCursor::new(1, seq.to_be_bytes().to_vec());
        Event::try_from(&ReceivedEvent::new(cursor, b"event".to_vec())).expect("text")
    }

    #[test]
    fn the_room_ends() {
        let mut plot = MemoryPlot::new();
        let mut inbox = Inbox::new(&plot.claim().expect("claim")).expect("texts");
        for seq in 1..=256 {
            assert_eq!(inbox.room(), Room::Left);
            inbox.add(event(seq));
        }
        assert_eq!(inbox.room(), Room::Full);
        inbox.finished();
        assert_eq!(inbox.room(), Room::Left);
        assert_eq!(inbox.next(), Some(&event(2)));
    }
}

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
pub(crate) struct Inbox {
    waiting: VecDeque<Event>,
    /// Where the latest event was kept.
    last: Option<UpstreamCursor>,
}

impl Inbox {
    pub(crate) fn new(snapshot: &PlotSnapshot) -> Result<Self, Stopped> {
        Ok(Self {
            waiting: snapshot
                .inbox()
                .iter()
                .map(Event::try_from)
                .collect::<Result<_, _>>()?,
            last: place_of(snapshot),
        })
    }

    pub(crate) fn room(&self) -> Room {
        if self.waiting.len() < LIMIT {
            Room::Left
        } else {
            Room::Full
        }
    }

    /// The Plot has `event`. It is not new if an earlier call wrote it but failed to say so.
    pub(crate) fn add(&mut self, event: Event) {
        if self.last.as_ref() == Some(event.cursor()) {
            return;
        }
        self.last = Some(event.cursor().clone());
        self.waiting.push_back(event);
    }

    pub(crate) fn next(&self) -> Option<&Event> {
        self.waiting.front()
    }

    /// The turn of the next event ended.
    pub(crate) fn finished(&mut self) {
        let _finished = self.waiting.pop_front();
    }
}

/// Up to where the Plot has what the service sent.
pub(crate) fn place_of(snapshot: &PlotSnapshot) -> Option<UpstreamCursor> {
    snapshot
        .effective_resume_point()
        .map(|point| UpstreamCursor::new(point.session_epoch(), point.cursor().to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use lenticel_core::{Arrival, MemoryPlot, PlotStore as _, SessionBootstrap};

    fn received(seq: u16) -> ReceivedEvent {
        let cursor = UpstreamCursor::new(1, seq.to_be_bytes().to_vec());
        ReceivedEvent::new(cursor, format!("event {seq}").into_bytes())
    }

    fn event(seq: u16) -> Event {
        Event::try_from(&received(seq)).expect("text")
    }

    fn waiting(inbox: &Inbox) -> Vec<&str> {
        inbox.waiting.iter().map(Event::text).collect()
    }

    #[test]
    fn an_event_that_the_plot_already_had_is_added_once() {
        let mut plot = MemoryPlot::new();
        let writer = plot.claim().expect("claim").generation();
        let start = SessionBootstrap::new(1, vec![], vec![0], vec![]);
        plot.save_session_bootstrap(writer, &start).expect("saved");
        for seq in [2, 3] {
            plot.receive(writer, &Arrival::Event(received(seq)))
                .expect("received");
        }
        let mut inbox = Inbox::new(&plot.claim().expect("claim")).expect("texts");
        inbox.add(event(3));
        assert_eq!(waiting(&inbox), ["event 2", "event 3"]);
        inbox.add(event(4));
        inbox.finished();
        assert_eq!(waiting(&inbox), ["event 3", "event 4"]);
        assert_eq!(inbox.next(), Some(&event(3)));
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
    }
}

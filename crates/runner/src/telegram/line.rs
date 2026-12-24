//! The program's requests for its events.

use std::time::Duration;

use lenticel_core::{PlotSnapshot, Reception, RecordedResponse};
use lenticel_http::Poll;
use lenticel_ws::telegram::Wanted;
use serde_json::Value;
use tokio::time::{Instant, sleep_until};

use super::answer;
use super::source::{Found, Place, TelegramSource};
use crate::death::{Deadline, Death};
use crate::inbox::{Event, Room};
use crate::line::{Happening, Line, Source, Write};

/// How long a request waits at least, so that a program which does not want to wait at all still
/// gets events.
const SHORTEST_HOLD: Duration = Duration::from_secs(1);
/// As long as Telegram waits.
const LONGEST_HOLD: Duration = Duration::from_secs(50);

/// A request that has no answer yet.
#[derive(Debug)]
struct Held {
    poll: Poll,
    until: Instant,
}

/// An event that belongs to the open turn.
#[derive(Debug, Clone)]
struct Handed {
    turn: u64,
    /// Its `update_id`.
    id: Option<u64>,
    answer: RecordedResponse,
}

/// Where the program is with its events.
#[derive(Debug)]
enum Stage {
    /// The next request waits for an event.
    Waiting,
    /// The next request gets this event.
    Owed(Handed),
    /// The program was sent this event. If its next request is for later ones, it has it.
    Sent(Handed),
    /// It has the event of this turn. Once it asks another time, it also has handed it to
    /// its handlers.
    Probed(u64),
}

/// One program's side of the bot.
#[derive(Debug)]
pub(crate) struct TelegramLine<'a> {
    source: &'a mut TelegramSource,
    stage: Stage,
    held: Option<Held>,
    /// By when the program has to ask.
    deadline: Deadline,
}

impl Source for TelegramSource {
    type Line<'a> = TelegramLine<'a>;

    async fn open<'a>(&'a mut self, snapshot: &'a PlotSnapshot) -> Result<TelegramLine<'a>, Death> {
        self.load(snapshot)?;
        Ok(TelegramLine {
            source: self,
            stage: Stage::Waiting,
            held: None,
            deadline: Deadline::start(),
        })
    }
}

impl TelegramLine<'_> {
    /// Answers `poll` with `event`.
    fn hand(&mut self, poll: Poll, event: Handed) {
        self.deadline = Deadline::start();
        self.stage = match poll.answer(event.answer.clone()) {
            Ok(()) => Stage::Sent(event),
            Err(_abandoned) => Stage::Owed(event),
        };
    }

    /// Answers `poll` as if nothing happened.
    fn dismiss(&mut self, poll: Poll) {
        self.deadline = Deadline::start();
        if let Err(abandoned) = poll.answer(updates("")) {
            tracing::debug!(%abandoned, "too late");
        }
    }

    fn hold(&mut self, poll: Poll) {
        let asked = poll.parameter("timeout").and_then(|text| text.parse().ok());
        let hold = Duration::from_secs(asked.unwrap_or(0)).clamp(SHORTEST_HOLD, LONGEST_HOLD);
        let now = Instant::now();
        let until = now.checked_add(hold).unwrap_or(now);
        self.deadline = Deadline::NONE;
        if let Some(former) = self.held.replace(Held { poll, until }) {
            self.dismiss(former.poll);
            self.deadline = Deadline::NONE;
        }
    }
}

impl Line for TelegramLine<'_> {
    fn route(&self) -> Option<&str> {
        None
    }

    async fn next(&mut self, room: Room) -> Result<Happening, Death> {
        tokio::select! {
            () = self.deadline.passed() => {
                Err(Death::restart("the program did not ask for updates in time"))
            }
            is_abandoned = over(self.held.as_mut()) => {
                if let (Some(held), IsAbandoned::No) = (self.held.take(), is_abandoned) {
                    self.dismiss(held.poll);
                }
                self.deadline = Deadline::start();
                Ok(Happening::Changed)
            }
            found = self.source.next(room) => Ok(match found? {
                Found::Askable => Happening::Connecting,
                Found::Arrival(arrival) => Happening::Write(Write::Arrival(arrival)),
            }),
        }
    }

    fn polled(&mut self, poll: Poll) -> Happening {
        let offset: Option<i64> = poll.parameter("offset").and_then(|text| text.parse().ok());
        if offset.is_some_and(i64::is_negative) {
            // The program wants to skip what waits. It started again, so that would lose events.
            self.dismiss(poll);
            return Happening::Changed;
        }
        let kinds = poll.parameter("allowed_updates");
        let kinds = kinds.and_then(|text| serde_json::from_str::<Value>(&text).ok());
        self.source.want(Wanted::default().of(kinds));
        match std::mem::replace(&mut self.stage, Stage::Waiting) {
            Stage::Waiting => self.hold(poll),
            Stage::Sent(event) if event.is_before(offset) => {
                self.dismiss(poll);
                self.stage = Stage::Probed(event.turn);
            }
            // Or the answer with it got lost.
            Stage::Owed(event) | Stage::Sent(event) => self.hand(poll, event),
            Stage::Probed(turn) => {
                self.hold(poll);
                return Happening::Reached(turn);
            }
        }
        Happening::Changed
    }

    fn connect(&mut self) -> Result<(), Death> {
        self.source.ask();
        Ok(())
    }

    fn written(&mut self, _write: Write, _reception: Reception) -> Result<(), Death> {
        self.source.settled();
        Ok(())
    }

    async fn between_turns(&mut self) -> Result<(), Death> {
        Ok(())
    }

    fn is_ready(&self, _event: &Event) -> bool {
        self.held.is_some()
    }

    fn deliver(&mut self, turn: u64, event: &Event) {
        let event = Handed {
            turn,
            id: Place::of(event.cursor()).map(Place::id),
            answer: updates(event.text()),
        };
        match self.held.take() {
            Some(held) => self.hand(held.poll, event),
            None => self.stage = Stage::Owed(event),
        }
    }
}

impl Handed {
    /// Whether a program that asks for updates from `offset` on has this one.
    fn is_before(&self, offset: Option<i64>) -> bool {
        let offset = offset.and_then(|offset| u64::try_from(offset).ok());
        self.id.zip(offset).is_none_or(|(id, offset)| id < offset)
    }
}

/// Whether the program gave up on a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IsAbandoned {
    Yes,
    No,
}

/// Waits until `held` cannot wait any longer.
async fn over(held: Option<&mut Held>) -> IsAbandoned {
    let Some(Held { poll, until }) = held else {
        return std::future::pending().await;
    };
    tokio::select! {
        () = poll.abandoned() => IsAbandoned::Yes,
        () = sleep_until(*until) => IsAbandoned::No,
    }
}

/// The answer that brings the update `text`, passed on as it came, or none if that is empty.
fn updates(text: &str) -> RecordedResponse {
    answer(200, format!(r#"{{"ok":true,"result":[{text}]}}"#))
}

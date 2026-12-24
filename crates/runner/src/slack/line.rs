//! The program's connection for events.

use std::time::Duration;

use lenticel_core::{PlotSnapshot, Reception};
use lenticel_ws::slack::{GuestConnection, GuestEvent, GuestListener};
use tokio::net::TcpListener;
use tokio::time::{Interval, MissedTickBehavior, interval};

use super::EVENTS;
use super::source::SlackSource;
use crate::death::{Deadline, Death};
use crate::inbox::{Event, Room};
use crate::line::{Happening, Line, Source, Write};

/// How often the program is pinged. Slack's libraries give a connection up after 30 seconds.
const PING: Duration = Duration::from_secs(10);

/// The program's connection for events.
#[derive(Debug)]
enum Door {
    Closed,
    /// It is being greeted.
    Greeting(GuestConnection),
    /// It takes events.
    Open(GuestConnection),
}

impl Door {
    const fn connection(&mut self) -> Option<&mut GuestConnection> {
        match self {
            Self::Closed => None,
            Self::Greeting(connection) | Self::Open(connection) => Some(connection),
        }
    }

    async fn next(&mut self) -> Option<GuestEvent> {
        match self.connection() {
            Some(connection) => connection.next().await,
            None => std::future::pending().await,
        }
    }
}

/// One program's side of the app.
#[derive(Debug)]
pub(crate) struct SlackLine<'a> {
    source: &'a mut SlackSource,
    listener: GuestListener,
    route: String,
    door: Door,
    pings: Interval,
    /// By when the program has to connect.
    deadline: Deadline,
}

impl Source for SlackSource {
    type Line<'a> = SlackLine<'a>;

    async fn open<'a>(&'a mut self, snapshot: &'a PlotSnapshot) -> Result<SlackLine<'a>, Death> {
        self.load(snapshot)?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let mut pings = interval(PING);
        pings.set_missed_tick_behavior(MissedTickBehavior::Delay);
        Ok(SlackLine {
            source: self,
            route: format!("{EVENTS}={}", listener.local_addr()?),
            listener: GuestListener::new(listener),
            door: Door::Closed,
            pings,
            deadline: Deadline::start(),
        })
    }
}

impl SlackLine<'_> {
    /// Takes in what the program sent.
    fn guest(&mut self, event: Option<GuestEvent>) -> Happening {
        match event {
            None => {
                self.door = Door::Closed;
                self.deadline = Deadline::start();
                Happening::Interrupted
            }
            Some(GuestEvent::Replied(reply)) => {
                self.source.answered(reply);
                Happening::Changed
            }
            Some(GuestEvent::Reached(turn)) => self.reached(turn),
            Some(_) => Happening::Changed,
        }
    }

    /// The program has dispatched all frames before a probe.
    fn reached(&mut self, turn: u64) -> Happening {
        match std::mem::replace(&mut self.door, Door::Closed) {
            Door::Greeting(connection) => {
                self.door = Door::Open(connection);
                self.deadline = Deadline::NONE;
                Happening::Changed
            }
            other @ (Door::Closed | Door::Open(_)) => {
                self.door = other;
                Happening::Reached(turn)
            }
        }
    }
}

impl Line for SlackLine<'_> {
    fn route(&self) -> Option<&str> {
        Some(&self.route)
    }

    async fn next(&mut self, room: Room) -> Result<Happening, Death> {
        if !self.source.is_connected() {
            return Ok(Happening::Connecting);
        }
        tokio::select! {
            () = self.deadline.passed() => {
                Err(Death::restart("the program did not connect in time"))
            }
            connected = self.listener.accept() => {
                let mut connection = connected?;
                connection.probe(0);
                self.door = Door::Greeting(connection);
                self.deadline = Deadline::start();
                Ok(Happening::Interrupted)
            }
            event = self.door.next() => Ok(self.guest(event)),
            _ = self.pings.tick() => {
                if let Some(connection) = self.door.connection() {
                    connection.ping();
                }
                Ok(Happening::Changed)
            }
            // The Plot has to have an event before Slack hears of it, also while a turn runs.
            arrival = self.source.next(room) => Ok(arrival?.map_or(Happening::Changed, |arrival| {
                Happening::Write(Write::Arrival(arrival))
            })),
        }
    }

    fn connect(&mut self) -> Result<(), Death> {
        self.source.connect();
        Ok(())
    }

    fn written(&mut self, _write: Write, reception: Reception) -> Result<(), Death> {
        self.source.settled(reception);
        Ok(())
    }

    async fn between_turns(&mut self) -> Result<(), Death> {
        Ok(())
    }

    fn is_ready(&self, _event: &Event) -> bool {
        matches!(self.door, Door::Open(_))
    }

    fn deliver(&mut self, turn: u64, event: &Event) {
        if let Some(connection) = self.door.connection() {
            connection.push(event.text());
            connection.probe(turn);
        }
    }
}

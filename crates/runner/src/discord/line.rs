//! The program's Gateway connection and the session behind it.

use lenticel_core::{PlotSnapshot, Reception};
use lenticel_ws::discord::{GuestConnection, GuestEvent, GuestListener, Notice};
use tokio::net::TcpListener;

use super::GATEWAY;
use super::source::{DiscordSource, SessionChange};
use crate::death::{Deadline, Death};
use crate::inbox::{Event, Room};
use crate::line::{Happening, Line, Source, Write};

/// The program's Gateway connection.
#[derive(Debug)]
enum Gateway {
    Absent,
    /// Connected, but did not identify yet.
    Greeted(GuestConnection),
    /// Identified with this data, for which Discord may have to be connected first.
    Identified(GuestConnection, String),
    /// Waits for a session to start from.
    Waiting(GuestConnection),
    /// It is being sent `READY` and what follows.
    Starting(GuestConnection),
    /// It has dispatched all of that and takes events.
    Live(GuestConnection),
}

impl Gateway {
    const fn connection(&mut self) -> Option<&mut GuestConnection> {
        match self {
            Self::Absent => None,
            Self::Greeted(connection)
            | Self::Identified(connection, _)
            | Self::Waiting(connection)
            | Self::Starting(connection)
            | Self::Live(connection) => Some(connection),
        }
    }

    /// The connection, once its session has started.
    const fn session(&mut self) -> Option<&mut GuestConnection> {
        match self {
            Self::Starting(connection) | Self::Live(connection) => Some(connection),
            Self::Absent | Self::Greeted(_) | Self::Identified(..) | Self::Waiting(_) => None,
        }
    }

    const fn take(&mut self) -> Self {
        std::mem::replace(self, Self::Absent)
    }

    /// Sends more frames of the session's start, if it has started.
    fn show(&mut self, frames: Vec<String>) {
        if let Some(connection) = self.session() {
            for frame in frames {
                connection.push(frame);
            }
        }
    }

    async fn next(&mut self) -> Option<GuestEvent> {
        match self.connection() {
            Some(connection) => connection.next().await,
            None => std::future::pending().await,
        }
    }
}

/// What the program still has to be told about its session, once no turn is open.
#[derive(Debug)]
enum News {
    Nothing,
    /// More frames of the current session's start.
    Frames(Vec<String>),
    /// Discord opened a new session.
    Restart,
}

impl News {
    fn add(&mut self, frame: String) {
        match self {
            Self::Nothing => *self = Self::Frames(vec![frame]),
            Self::Frames(frames) => frames.push(frame),
            // The new session is told as a whole.
            Self::Restart => {}
        }
    }
}

/// One program's side of the bot.
#[derive(Debug)]
pub(crate) struct DiscordLine<'a> {
    source: &'a mut DiscordSource,
    snapshot: &'a PlotSnapshot,
    listener: GuestListener,
    route: String,
    gateway: Gateway,
    news: News,
    /// By when the program has to go on with its session.
    deadline: Deadline,
}

impl Source for DiscordSource {
    type Line<'a> = DiscordLine<'a>;

    async fn open<'a>(&'a mut self, snapshot: &'a PlotSnapshot) -> Result<DiscordLine<'a>, Death> {
        self.load(snapshot);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        Ok(DiscordLine {
            source: self,
            snapshot,
            route: format!("*.discord.gg={}", listener.local_addr()?),
            listener: GuestListener::new(listener, GATEWAY),
            gateway: Gateway::Absent,
            news: News::Nothing,
            deadline: Deadline::start(),
        })
    }
}

/// What a line waits for.
enum Input {
    Overdue,
    Connected(Box<GuestConnection>),
    Guest(Option<GuestEvent>),
    Notice(Notice),
}

impl DiscordLine<'_> {
    /// Gives a program that identified its session, once there is one.
    fn start_session(&mut self) -> Result<(), Death> {
        let Some(saved) = self.source.saved() else {
            // Discord may take long to accept the bot; that is not the program's fault.
            self.deadline = Deadline::NONE;
            return Ok(());
        };
        self.gateway = match self.gateway.take() {
            Gateway::Waiting(mut connection) => {
                connection.start(saved)?;
                // The work that the start of a session causes belongs to no turn.
                connection.probe(0);
                self.deadline = Deadline::start();
                Gateway::Starting(connection)
            }
            other @ (Gateway::Absent
            | Gateway::Greeted(_)
            | Gateway::Identified(..)
            | Gateway::Starting(_)
            | Gateway::Live(_)) => other,
        };
        Ok(())
    }

    /// Has the program identify again, because Discord opened a new session.
    async fn restart_session(&mut self) -> Result<(), Death> {
        self.gateway = match self.gateway.take() {
            Gateway::Starting(mut connection) | Gateway::Live(mut connection) => {
                connection.reset()?;
                connection.flush().await.map_err(|error| {
                    Death::Restart(format!("the program's connection broke: {error}"))
                })?;
                Gateway::Greeted(connection)
            }
            other @ (Gateway::Absent
            | Gateway::Greeted(_)
            | Gateway::Identified(..)
            | Gateway::Waiting(_)) => other,
        };
        self.deadline = Deadline::start();
        Ok(())
    }

    /// Takes in what the program sent.
    fn guest(&mut self, event: Option<GuestEvent>) -> Happening {
        match event {
            None => {
                self.gateway = Gateway::Absent;
                self.deadline = Deadline::start();
                Happening::Interrupted
            }
            Some(GuestEvent::Identified(identify)) => {
                self.gateway = match self.gateway.take() {
                    Gateway::Greeted(connection)
                    | Gateway::Identified(connection, _)
                    | Gateway::Waiting(connection)
                    | Gateway::Starting(connection)
                    | Gateway::Live(connection) => Gateway::Identified(connection, identify),
                    Gateway::Absent => Gateway::Absent,
                };
                Happening::Connecting
            }
            Some(GuestEvent::Forward(frame)) => {
                self.source.command(frame);
                Happening::Changed
            }
            Some(GuestEvent::Reached(turn)) => self.reached(turn),
            Some(_) => Happening::Changed,
        }
    }

    /// The program has dispatched all frames before a probe.
    fn reached(&mut self, turn: u64) -> Happening {
        match self.gateway.take() {
            // Those that started its session.
            Gateway::Starting(connection) => {
                self.gateway = Gateway::Live(connection);
                self.deadline = Deadline::NONE;
                Happening::Changed
            }
            other @ (Gateway::Absent
            | Gateway::Greeted(_)
            | Gateway::Identified(..)
            | Gateway::Waiting(_)
            | Gateway::Live(_)) => {
                self.gateway = other;
                Happening::Reached(turn)
            }
        }
    }

    /// Takes in what Discord sent.
    fn notice(&mut self, notice: Notice) -> Happening {
        if let Some(write) = DiscordSource::write_of(&notice) {
            return Happening::Write(write);
        }
        if let Notice::Show(frame) = notice
            && self.gateway.session().is_some()
        {
            self.news.add(frame);
        }
        self.source.settled();
        Happening::Changed
    }
}

impl Line for DiscordLine<'_> {
    fn route(&self) -> Option<&str> {
        Some(&self.route)
    }

    async fn next(&mut self, room: Room) -> Result<Happening, Death> {
        let input = tokio::select! {
            () = self.deadline.passed() => Input::Overdue,
            connected = self.listener.accept() => Input::Connected(Box::new(connected?)),
            event = self.gateway.next() => Input::Guest(event),
            notice = self.source.notice(), if room == Room::Left => Input::Notice(notice?),
        };
        match input {
            Input::Overdue => Err(Death::restart(
                "the program did not open its session in time",
            )),
            Input::Connected(connection) => {
                self.gateway = Gateway::Greeted(*connection);
                self.deadline = Deadline::start();
                Ok(Happening::Interrupted)
            }
            Input::Guest(event) => Ok(self.guest(event)),
            Input::Notice(notice) => Ok(self.notice(notice)),
        }
    }

    fn connect(&mut self) -> Result<(), Death> {
        self.gateway = match self.gateway.take() {
            Gateway::Identified(connection, identify) => {
                self.source.connect(&identify, self.snapshot)?;
                Gateway::Waiting(connection)
            }
            other @ (Gateway::Absent
            | Gateway::Greeted(_)
            | Gateway::Waiting(_)
            | Gateway::Starting(_)
            | Gateway::Live(_)) => other,
        };
        self.start_session()
    }

    fn written(&mut self, write: Write, _reception: Reception) -> Result<(), Death> {
        match write {
            Write::Session(bootstrap) => {
                let is_new = matches!(self.source.saved_as(bootstrap), SessionChange::New);
                if is_new && self.gateway.session().is_some() {
                    self.news = News::Restart;
                }
                self.start_session()?;
            }
            Write::Arrival(arrival) => self.source.kept(arrival.cursor().clone()),
        }
        self.source.settled();
        Ok(())
    }

    async fn between_turns(&mut self) -> Result<(), Death> {
        match std::mem::replace(&mut self.news, News::Nothing) {
            News::Nothing => {}
            News::Frames(frames) => self.gateway.show(frames),
            News::Restart => self.restart_session().await?,
        }
        Ok(())
    }

    fn is_ready(&self, _event: &Event) -> bool {
        matches!(self.gateway, Gateway::Live(_))
    }

    fn deliver(&mut self, turn: u64, event: &Event) {
        if let Some(connection) = self.gateway.connection() {
            connection.push(event.text());
            connection.probe(turn);
        }
    }
}

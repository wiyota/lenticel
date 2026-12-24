//! What the runner needs of a service that sends events.
//!
//! The service's own protocol stays behind these traits: how it is connected to, what it
//! has to be told before it forgets an event, and how the program is made to believe that it talks
//! to the service itself.

use lenticel_core::{Arrival, PlotSnapshot, Reception, SessionBootstrap};
use lenticel_http::Poll;

use crate::death::Death;
use crate::inbox::{Event, Room};

/// The connection to a service. It outlives the programs that handle its events.
pub(crate) trait Source {
    /// The way from this source to one program.
    type Line<'a>: Line
    where
        Self: 'a;

    /// Prepares for a program that starts from `snapshot`.
    async fn open<'a>(&'a mut self, snapshot: &'a PlotSnapshot) -> Result<Self::Line<'a>, Death>;
}

/// What happened on a [`Line`].
#[derive(Debug)]
pub(crate) enum Happening {
    /// The connection to the service may open now, which can make it forget events. Call
    /// [`Line::connect`] once it is sure that the Plot takes them. May come again.
    Connecting,
    /// Write this, then call [`Line::written`]. It comes again until then, also in a later run.
    Write(Write),
    /// The program has all that was sent before the turn with this number was probed.
    Reached(u64),
    /// The program's connection began or ended, so an open turn cannot be finished.
    Interrupted,
    /// [`Line::is_ready`] or [`Line::between_turns`] may have something new to say.
    Changed,
}

/// What the Plot has to keep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Write {
    Session(SessionBootstrap),
    Arrival(Arrival),
}

/// The events of a service on their way to one program.
pub(crate) trait Line {
    /// Which of the program's connections belong here and where they go, as `LENTICEL_EVENTS`
    /// has it. `None` if the program asks for its events instead.
    fn route(&self) -> Option<&str>;

    /// Waits for what happens next. Can be cancelled.
    ///
    /// Has to be called while a turn runs too. Takes nothing from the service without
    /// [`Room::Left`].
    async fn next(&mut self, room: Room) -> Result<Happening, Death>;

    /// Takes in a request of the program for its events, if the service has such.
    fn polled(&mut self, poll: Poll) -> Happening {
        tracing::warn!(?poll, "nobody answers this");
        Happening::Changed
    }

    /// Connects to the service, unless that is done.
    fn connect(&mut self) -> Result<(), Death>;

    /// The Plot has the last [`Happening::Write`], if this was not there before.
    fn written(&mut self, write: Write, reception: Reception) -> Result<(), Death>;

    /// Tells the program what is not part of any turn. Called only while none is open.
    async fn between_turns(&mut self) -> Result<(), Death>;

    /// Whether the program takes `event` now.
    fn is_ready(&self, event: &Event) -> bool;

    /// Sends the program `event`, and a probe that makes [`Happening::Reached`] `turn`.
    fn deliver(&mut self, turn: u64, event: &Event);
}

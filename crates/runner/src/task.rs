//! What a turn is about.

use lenticel_core::{Job, JobEnd, OpenTurn, PlotSnapshot, TurnOrigin, TurnTrigger};

use crate::inbox::Event;

/// The work of one turn.
#[derive(Debug, Clone)]
pub(crate) enum Task {
    /// An event of the service.
    Event(Event),
    /// A job that another program left.
    Job(Job),
}

impl Task {
    pub(crate) const fn kind(&self) -> Kind {
        match self {
            Self::Event(_) => Kind::Event,
            Self::Job(_) => Kind::Job,
        }
    }

    pub(crate) fn trigger(&self) -> TurnTrigger {
        match self {
            Self::Event(event) => TurnTrigger::Upstream(event.cursor().clone()),
            Self::Job(job) => TurnTrigger::Job(job.id().clone()),
        }
    }

    /// Where the turn came from, for the write that ends it. A job gets `end`.
    pub(crate) const fn origin<'a>(&'a self, end: &'a JobEnd) -> TurnOrigin<'a> {
        match self {
            Self::Event(event) => TurnOrigin::Upstream(event.cursor()),
            Self::Job(job) => TurnOrigin::Job(job.id(), end),
        }
    }

    /// Bytes that no other work of the program has.
    pub(crate) fn bytes(&self) -> Vec<u8> {
        match self {
            Self::Event(event) => event.text().as_bytes().to_vec(),
            // Many jobs may ask for the same.
            Self::Job(job) => {
                let id = job.id().as_bytes();
                let length = id.len().to_be_bytes();
                [b"job", length.as_slice(), id, job.payload()].concat()
            }
        }
    }
}

/// The kinds of [`Task`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Event,
    Job,
}

impl Kind {
    const fn other(self) -> Self {
        match self {
            Self::Event => Self::Job,
            Self::Job => Self::Event,
        }
    }
}

/// Which kind of work comes next, if there is some of both.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Order {
    /// An earlier program did not finish work of this kind, so the Plot takes no other.
    Unfinished(Kind),
    First(Kind),
}

impl Order {
    /// The order for a program that starts from `snapshot`.
    pub(crate) fn of(snapshot: &PlotSnapshot) -> Self {
        match snapshot.open_turn().map(OpenTurn::trigger) {
            Some(TurnTrigger::Upstream(_)) => Self::Unfinished(Kind::Event),
            Some(TurnTrigger::Job(_)) => Self::Unfinished(Kind::Job),
            Some(TurnTrigger::Internal(_) | _) | None => Self::First(Kind::Event),
        }
    }

    /// The order after work of `kind`: they take turns, so that neither waits for all of the other.
    pub(crate) const fn after(kind: Kind) -> Self {
        Self::First(kind.other())
    }

    /// The kinds to look for, one after the other.
    pub(crate) fn kinds(self) -> impl Iterator<Item = Kind> {
        let (first, second) = match self {
            Self::Unfinished(kind) => (kind, None),
            Self::First(kind) => (kind, Some(kind.other())),
        };
        std::iter::once(first).chain(second)
    }
}

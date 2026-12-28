//! No service at all: a program that only takes jobs.

use std::fmt;
use std::future::pending;

use lenticel_core::{PlotSnapshot, Reception};

use crate::death::Death;
use crate::inbox::{Event, Room};
use crate::line::{Happening, Line, Source, Write};
use crate::worker::Stopped;

/// A program that no service sends events. It takes [jobs](crate::Worker::with_jobs) alone.
#[derive(Clone)]
pub struct Quiet {
    secret: String,
}

impl Quiet {
    /// The random values that the program draws in a turn come from `secret`, so nobody else may
    /// know it. It has to stay the same, also on another machine.
    #[must_use]
    pub fn new(secret: impl Into<String>) -> Self {
        Self {
            secret: secret.into(),
        }
    }

    pub(crate) fn secret(&self) -> &str {
        &self.secret
    }
}

impl fmt::Debug for Quiet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Quiet(..)")
    }
}

/// Where no event comes from.
#[derive(Debug)]
pub(crate) struct Silence;

impl Source for Silence {
    type Line<'a> = Self;

    async fn open<'a>(&'a mut self, snapshot: &'a PlotSnapshot) -> Result<Self, Death> {
        if snapshot.inbox().is_empty() {
            Ok(Self)
        } else {
            let why = "the Plot has events of a service, which this worker does not have";
            Err(Stopped::Unusable(why.to_owned()).into())
        }
    }
}

impl Line for Silence {
    fn route(&self) -> Option<&str> {
        None
    }

    async fn next(&mut self, _room: Room) -> Result<Happening, Death> {
        pending().await
    }

    fn connect(&mut self) -> Result<(), Death> {
        Ok(())
    }

    fn written(&mut self, _write: Write, _reception: Reception) -> Result<(), Death> {
        Ok(())
    }

    async fn between_turns(&mut self) -> Result<(), Death> {
        Ok(())
    }

    fn is_ready(&self, _event: &Event) -> bool {
        false
    }

    fn deliver(&mut self, turn: u64, _event: &Event) {
        tracing::error!(turn, "an event without a service");
    }
}

//! Why a program was killed.

use std::io;
use std::time::Duration;

use lenticel_core::PlotError;
use lenticel_http::{DestinationError, EffectError};
use lenticel_ws::discord::LinkError;
use tokio::time::{Instant, sleep_until};

use crate::worker::Stopped;

/// Why the program was killed.
#[derive(Debug)]
pub(crate) enum Death {
    /// Try again with a new generation.
    Restart(String),
    /// Trying again would not help.
    Final(Stopped),
}

impl Death {
    pub(crate) fn restart(reason: &str) -> Self {
        Self::Restart(reason.to_owned())
    }
}

impl From<Stopped> for Death {
    fn from(stopped: Stopped) -> Self {
        Self::Final(stopped)
    }
}

impl From<PlotError> for Death {
    fn from(error: PlotError) -> Self {
        if matches!(error, PlotError::StaleGeneration { .. }) {
            Self::Final(Stopped::Superseded)
        } else {
            Self::Restart(error.to_string())
        }
    }
}

impl From<EffectError> for Death {
    fn from(error: EffectError) -> Self {
        match error {
            EffectError::Plot(plot) => plot.into(),
            EffectError::Ambiguous(slot) => Self::Final(Stopped::Ambiguous(slot)),
            EffectError::StillSending(_)
            | EffectError::Diverged(_)
            | EffectError::UnknownRequest(_)
            | _ => Self::Restart(error.to_string()),
        }
    }
}

impl From<io::Error> for Death {
    fn from(error: io::Error) -> Self {
        Self::Restart(error.to_string())
    }
}

impl From<LinkError> for Death {
    fn from(error: LinkError) -> Self {
        Self::Final(error.into())
    }
}

impl From<DestinationError> for Death {
    fn from(error: DestinationError) -> Self {
        Self::Final(error.into())
    }
}

/// When the program is killed for being silent, if it owes something.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Deadline(Option<Instant>);

impl Deadline {
    /// Nothing is owed.
    pub(crate) const NONE: Self = Self(None);
    /// Longest wait for a started program to connect its hook and to open its session.
    const START: Duration = Duration::from_secs(60);

    pub(crate) fn after(wait: Duration) -> Self {
        Self(Instant::now().checked_add(wait))
    }

    /// For a program that starts, or starts a session.
    pub(crate) fn start() -> Self {
        Self::after(Self::START)
    }

    pub(crate) async fn passed(self) {
        match self.0 {
            Some(deadline) => sleep_until(deadline).await,
            None => std::future::pending().await,
        }
    }
}

//! Places of events from a service that does not number them itself.

use lenticel_core::{PlotSnapshot, UpstreamCursor};

use crate::worker::Stopped;

/// Such a service has no sessions, so all of its events are of one.
const EPOCH: u64 = 1;

/// The place of the last event that the Plot has.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Place(u64);

impl Place {
    /// The place that `snapshot` ends at.
    pub(crate) fn of(snapshot: &PlotSnapshot) -> Result<Self, Stopped> {
        let Some(cursor) = snapshot.upstream_cursor() else {
            return Ok(Self::default());
        };
        let place = cursor.cursor().try_into().map(u64::from_be_bytes);
        let place = place.map_err(|_| "the Plot is one of another platform".to_owned());
        place.map(Self).map_err(Stopped::Unusable)
    }

    /// The place after this one.
    pub(crate) const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }

    pub(crate) fn cursor(self) -> UpstreamCursor {
        UpstreamCursor::new(EPOCH, self.0.to_be_bytes().to_vec())
    }
}

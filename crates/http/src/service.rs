//! Services that answer inside the runner's process.

use std::pin::Pin;

use hyper::Request;
use hyper::body::Bytes;
use lenticel_core::{EffectSlot, RecordedOutcome, TurnNumber};
use sha2::{Digest as _, Sha256};

/// Answers requests of the container without a server to send them to, such as with a client of a
/// database that the runner has at hand.
///
/// A runner that takes over sends a request again if it cannot tell whether the service had it. A
/// service that changes something keeps its replies by their [`RequestNumber`]s, and answers a
/// request that it had before with the first reply.
pub trait Service: Send + Sync {
    /// Starts to answer `request`, whose URI names the host that the container asked for.
    ///
    /// `number` is missing outside of turns. Such a request is never sent again.
    fn serve(&self, request: Request<Bytes>, number: Option<RequestNumber>) -> Serving;
}

/// The answer of a [`Service`], once it is there.
pub type Serving = Pin<Box<dyn Future<Output = RecordedOutcome> + Send>>;

/// Name of one request of a turn: the same each time it is sent, and unlike those of all others.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RequestNumber {
    turn: TurnNumber,
    place: [u8; 32],
}

impl RequestNumber {
    pub(crate) fn new(turn: TurnNumber, slot: &EffectSlot) -> Self {
        let key = slot.key();
        // A line break is in no method and no URI, so that no two slots read alike.
        let place = Sha256::new()
            .chain_update(key.body_digest())
            .chain_update(slot.occurrence().get().to_be_bytes())
            .chain_update(key.method())
            .chain_update(b"\n")
            .chain_update(key.uri())
            .finalize();
        Self {
            turn,
            place: place.into(),
        }
    }

    /// The turn that sends the request. A service may forget its replies to a turn's requests once
    /// it has one of a later turn.
    #[must_use]
    pub const fn turn(self) -> TurnNumber {
        self.turn
    }

    /// What tells the request from the others of its turn.
    #[must_use]
    pub const fn place(self) -> [u8; 32] {
        self.place
    }
}

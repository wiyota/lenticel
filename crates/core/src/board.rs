//! Where runners tell each other what the Plot does not have.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;

use crate::inbox::Identity;

/// The most offers that wait. A [`Board`] refuses more, so that it stays small while nobody owns
/// the Plot.
pub const MOST_OFFERS: usize = 256;

/// An event that a runner heard and the Plot does not know.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Offer {
    identity: Identity,
    payload: Vec<u8>,
}

impl Offer {
    /// The event `payload`, which every runner that hears it recognizes by `identity`.
    #[must_use]
    pub const fn new(identity: Identity, payload: Vec<u8>) -> Self {
        Self { identity, payload }
    }

    /// By what the event is recognized, and when the runner heard it.
    #[must_use]
    pub const fn identity(&self) -> Identity {
        self.identity
    }

    /// The event itself.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

/// The store of a [`Board`] did not answer. The call may or may not have had its effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoardError(String);

impl BoardError {
    /// An error that says `why`.
    #[must_use]
    pub fn new(why: impl Into<String>) -> Self {
        Self(why.into())
    }
}

impl fmt::Display for BoardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the board's store did not answer: {}", self.0)
    }
}

impl Error for BoardError {}

/// Lets every runner of a worker listen to an upstream that sends an event only once.
///
/// The one that owns the Plot keeps what it hears itself. The others hold what they hear, ask which
/// of it the Plot [knows](Self::known), and [leave](Self::leave) the rest here for the owner. So
/// only the owner writes the Plot, under its [`Generation`](crate::Generation), and nothing here
/// is fenced: an offer that comes twice or too late is recognized when the owner keeps it.
///
/// The owner MUST NOT keep an offer whose [`Identity`] is over, because the Plot may have forgotten
/// that it knew the event.
pub trait Board {
    /// Which of the events with these digests the Plot knows.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn known(&mut self, digests: &[[u8; 32]]) -> Result<BTreeSet<[u8; 32]>, BoardError>;

    /// Leaves `offer` for the owner. One with the same digest stays as it is, and with
    /// [`MOST_OFFERS`] others nothing happens.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn leave(&mut self, offer: &Offer) -> Result<(), BoardError>;

    /// What was left and not [removed](Self::remove), in the order in which it was heard.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn offers(&mut self) -> Result<Vec<Offer>, BoardError>;

    /// Removes the offer with `digest`, which the Plot has now or nobody may keep any more.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn remove(&mut self, digest: &[u8; 32]) -> Result<(), BoardError>;

    /// Tells the other runners what to listen to, in whatever form the platform has.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn post(&mut self, notice: &[u8]) -> Result<(), BoardError>;

    /// What was [posted](Self::post) last.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn notice(&mut self) -> Result<Option<Vec<u8>>, BoardError>;
}

/// What a [`Board`] in memory holds, but for the events that the Plot knows.
#[derive(Debug, Clone, Default)]
pub(crate) struct Offers {
    waiting: BTreeMap<[u8; 32], Offer>,
    notice: Option<Vec<u8>>,
}

impl Offers {
    pub(crate) fn leave(&mut self, offer: &Offer) {
        if self.waiting.len() < MOST_OFFERS {
            let digest = *offer.identity().known().digest();
            let _waiting = self.waiting.entry(digest).or_insert_with(|| offer.clone());
        }
    }

    pub(crate) fn all(&self) -> Vec<Offer> {
        let mut offers: Vec<_> = self.waiting.values().cloned().collect();
        offers.sort_by_key(|offer| offer.identity().arrived_ms());
        offers
    }

    pub(crate) fn remove(&mut self, digest: &[u8; 32]) {
        let _removed = self.waiting.remove(digest);
    }

    pub(crate) fn post(&mut self, notice: &[u8]) {
        self.notice = Some(notice.to_vec());
    }

    pub(crate) fn notice(&self) -> Option<Vec<u8>> {
        self.notice.clone()
    }
}

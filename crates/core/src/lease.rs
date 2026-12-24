//! Which of several runners runs a worker for now.

use std::error::Error;
use std::fmt;
use std::hash::{BuildHasher as _, RandomState};
use std::num::NonZeroU64;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

/// One runner that may hold a [`Lease`], told from all others by a random number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Holder(NonZeroU64);

impl Holder {
    /// A holder that no other runner is.
    #[must_use]
    pub fn random() -> Self {
        // The hasher's keys come from the operating system.
        let drawn = RandomState::new().hash_one(Instant::now());
        Self(NonZeroU64::MIN | (drawn & i64::MAX.unsigned_abs()))
    }

    /// Its number, which is at most [`i64::MAX`].
    #[must_use]
    pub const fn get(self) -> NonZeroU64 {
        self.0
    }
}

/// Who holds a [`Lease`] after a call.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum Held {
    /// The caller, for the term it asked for.
    ByCaller,
    /// Another, whose term is not over.
    ByAnother,
}

/// The store of a [`Lease`] did not answer. The call may or may not have had its effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseError(String);

impl LeaseError {
    /// An error that says `why`.
    #[must_use]
    pub fn new(why: impl Into<String>) -> Self {
        Self(why.into())
    }
}

impl fmt::Display for LeaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the lease's store did not answer: {}", self.0)
    }
}

impl Error for LeaseError {}

/// Tells runners which one of them runs a worker, and when it probably died.
///
/// A lease only chooses who starts the program; it protects nothing. A runner
/// that lost it without noticing is kept from writing by its
/// [`Generation`](crate::Generation), as any runner that was replaced.
pub trait Lease {
    /// Gives the lease to `holder` until `term` after the store ran this,
    /// unless another holds it. One that holds it already so renews it.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn hold(&mut self, holder: Holder, term: Duration) -> Result<Held, LeaseError>;

    /// Frees the lease if `holder` has it, so that another need not wait for the end of its term.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn release(&mut self, holder: Holder) -> Result<(), LeaseError>;
}

/// A [`Lease`] among the runners of one process, which share its clones.
#[derive(Debug, Clone, Default)]
pub struct MemoryLease {
    held: Arc<Mutex<Option<(Holder, Instant)>>>,
}

impl MemoryLease {
    /// A lease that nobody holds.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

impl Lease for MemoryLease {
    fn hold(&mut self, holder: Holder, term: Duration) -> Result<Held, LeaseError> {
        let now = Instant::now();
        let end = now
            .checked_add(term)
            .ok_or_else(|| LeaseError::new("the term is too long"))?;
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if held.is_some_and(|(other, until)| other != holder && until > now) {
            return Ok(Held::ByAnother);
        }
        *held = Some((holder, end));
        drop(held);
        Ok(Held::ByCaller)
    }

    fn release(&mut self, holder: Holder) -> Result<(), LeaseError> {
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if held.is_some_and(|(other, _)| other == holder) {
            *held = None;
        }
        drop(held);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::Holder;

    #[test]
    fn holders_differ_and_fit_a_signed_number() {
        let drawn: HashSet<_> = (0..1000).map(|_| Holder::random()).collect();
        assert!(drawn.len() > 990, "{} of 1000", drawn.len());
        for holder in drawn {
            assert!(i64::try_from(holder.get().get()).is_ok(), "{holder:?}");
        }
    }
}

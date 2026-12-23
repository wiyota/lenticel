//! Private per-turn write draft supporting lifetimes and read-your-own-writes isolation.

use std::collections::BTreeMap;
use std::fmt;

/// Failures when applying an integer counter update (`INCR` / `INCRBY`) inside a [`Draft`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum DraftArithError {
    /// Existing value is not a valid base-10 signed 64-bit integer.
    NotAnInteger,
    /// Signed 64-bit addition overflowed.
    Overflow,
}

impl fmt::Display for DraftArithError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAnInteger => f.write_str("value is not a signed 64-bit decimal integer"),
            Self::Overflow => f.write_str("signed 64-bit integer increment overflowed"),
        }
    }
}

impl std::error::Error for DraftArithError {}

/// Lifetime policy attached to a key-value write (`SET EX` / `PX` / `KEEPTTL` / `INCR`).
#[non_exhaustive]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum KeyExpiry {
    /// Key has no expiration deadline (clears any prior TTL, as Redis `SET` without `KEEPTTL` does).
    #[default]
    Persistent,
    /// Retains whatever expiration the key already holds in committed storage
    /// (maps to `oleaph_storage::Lives::AsBefore`, as `INCR` and `SET KEEPTTL` require).
    PreserveExisting,
    /// Relative TTL in milliseconds from commit/apply time (`SET PX` / `EX`).
    AfterMs(u64),
    /// Absolute Unix timestamp in milliseconds (`SET PXAT` / `EXAT`).
    AtUnixMs(u64),
}

/// Owned key-value mutation applied to a Plot.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum WriteOp {
    /// Sets `key` to `value` with `expiry`.
    Put {
        /// Key bytes within the worker's Plot keyspace.
        key: Vec<u8>,
        /// Value bytes stored under `key`.
        value: Vec<u8>,
        /// Expiration policy for `key`.
        expiry: KeyExpiry,
    },
    /// Removes `key` from the worker's Plot keyspace.
    Delete {
        /// Key bytes to delete.
        key: Vec<u8>,
    },
}

impl WriteOp {
    /// Constructs a persistent [`WriteOp::Put`].
    #[must_use]
    pub const fn put(key: Vec<u8>, value: Vec<u8>) -> Self {
        Self::Put {
            key,
            value,
            expiry: KeyExpiry::Persistent,
        }
    }

    /// Constructs a [`WriteOp::Put`] with an explicit [`KeyExpiry`].
    #[must_use]
    pub const fn put_with_expiry(key: Vec<u8>, value: Vec<u8>, expiry: KeyExpiry) -> Self {
        Self::Put { key, value, expiry }
    }

    /// Constructs a [`WriteOp::Delete`].
    #[must_use]
    pub const fn delete(key: Vec<u8>) -> Self {
        Self::Delete { key }
    }
}

/// Borrowed view of a staged key-value mutation inside a [`Draft`].
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOpRef<'a> {
    /// Sets `key` to `value` with `expiry`.
    Put {
        /// Key bytes within the worker's Plot keyspace.
        key: &'a [u8],
        /// Value bytes stored under `key`.
        value: &'a [u8],
        /// Expiration policy for `key`.
        expiry: KeyExpiry,
    },
    /// Removes `key` from the worker's Plot keyspace.
    Delete {
        /// Key bytes to delete.
        key: &'a [u8],
    },
}

/// Result of probing a [`Draft`] before falling back to committed Plot storage.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DraftEntry<'a> {
    /// Key was written during this turn with these bytes and expiry policy.
    Present {
        /// Staged value bytes.
        value: &'a [u8],
        /// Staged expiration policy.
        expiry: KeyExpiry,
    },
    /// Key was explicitly deleted during this turn.
    Deleted,
    /// Key has not been modified during this turn; consult committed storage.
    Untouched,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
enum Staged {
    Put { value: Vec<u8>, expiry: KeyExpiry },
    Deleted,
}

/// Uncommitted key-value mutations buffered while a turn is open.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Draft {
    entries: BTreeMap<Vec<u8>, Staged>,
}

impl Draft {
    /// Empty write draft for a newly opened turn.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Stages a persistent write of `value` to `key` (clearing any earlier TTL, as Redis `SET` does).
    pub fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.put_with_expiry(key, value, KeyExpiry::Persistent);
    }

    /// Stages a write of `value` to `key` with `expiry`.
    pub fn put_with_expiry(&mut self, key: Vec<u8>, value: Vec<u8>, expiry: KeyExpiry) {
        let _previous = self.entries.insert(key, Staged::Put { value, expiry });
    }

    /// Stages a deletion of `key`, replacing any earlier staged write on `key`.
    pub fn delete(&mut self, key: Vec<u8>) {
        let _previous = self.entries.insert(key, Staged::Deleted);
    }

    /// Applies an owned [`WriteOp`] into this draft.
    pub fn apply(&mut self, op: WriteOp) {
        match op {
            WriteOp::Put { key, value, expiry } => self.put_with_expiry(key, value, expiry),
            WriteOp::Delete { key } => self.delete(key),
        }
    }

    /// Stages a Redis/Oleaph-compatible decimal `i64` increment on `key`, preserving both staged and committed TTLs.
    ///
    /// When `key` has not yet been touched in this turn, its staged expiry is set
    /// to [`KeyExpiry::PreserveExisting`] so any TTL already present in committed
    /// storage (such as a rate-limit window) survives `commit_turn`.
    ///
    /// # Errors
    ///
    /// Returns [`DraftArithError::NotAnInteger`] if the current bytes are not
    /// valid ASCII decimal `i64`, or [`DraftArithError::Overflow`] on overflow.
    pub fn incr_by(
        &mut self,
        key: Vec<u8>,
        delta: i64,
        committed_when_untouched: Option<&[u8]>,
    ) -> Result<i64, DraftArithError> {
        let (current_bytes, preserved_expiry) = match self.lookup(&key) {
            DraftEntry::Present { value, expiry } => (Some(value), expiry),
            DraftEntry::Deleted => (None, KeyExpiry::Persistent),
            DraftEntry::Untouched => (committed_when_untouched, KeyExpiry::PreserveExisting),
        };
        let base = match current_bytes {
            None => 0_i64,
            Some(bytes) => parse_decimal_i64(bytes)?,
        };
        let updated = base.checked_add(delta).ok_or(DraftArithError::Overflow)?;
        self.put_with_expiry(key, updated.to_string().into_bytes(), preserved_expiry);
        Ok(updated)
    }

    /// Looks up `key` in the uncommitted draft so reads inside a turn see earlier writes.
    #[must_use]
    pub fn lookup(&self, key: &[u8]) -> DraftEntry<'_> {
        match self.entries.get(key) {
            Some(Staged::Put { value, expiry }) => DraftEntry::Present {
                value: value.as_slice(),
                expiry: *expiry,
            },
            Some(Staged::Deleted) => DraftEntry::Deleted,
            None => DraftEntry::Untouched,
        }
    }

    /// Number of distinct keys modified in this draft.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Whether no keys have been modified in this draft.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Discards all staged mutations.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// Iterates over collapsed staged mutations in deterministic key order.
    pub fn ops(&self) -> impl Iterator<Item = WriteOpRef<'_>> {
        self.entries.iter().map(|(key, staged)| match staged {
            Staged::Put { value, expiry } => WriteOpRef::Put {
                key: key.as_slice(),
                value: value.as_slice(),
                expiry: *expiry,
            },
            Staged::Deleted => WriteOpRef::Delete {
                key: key.as_slice(),
            },
        })
    }
}

/// Parses ASCII base-10 signed 64-bit integer bytes.
pub(crate) fn parse_decimal_i64(bytes: &[u8]) -> Result<i64, DraftArithError> {
    let text = std::str::from_utf8(bytes).map_err(|_| DraftArithError::NotAnInteger)?;
    text.parse::<i64>()
        .map_err(|_| DraftArithError::NotAnInteger)
}

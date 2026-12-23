//! Outbound effect journaling and parallel-safe fingerprint replay matching.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use crate::fence::TurnId;

/// Zero-based occurrence ordinal among identical [`EffectKey`] requests within one turn.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EffectOccurrence(u32);

impl EffectOccurrence {
    /// First occurrence of a given [`EffectKey`] in a turn (`0`).
    pub const FIRST: Self = Self(0);

    /// Wraps a zero-based occurrence index.
    #[must_use]
    pub const fn new(raw: u32) -> Self {
        Self(raw)
    }

    /// Underlying ordinal value.
    #[must_use]
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Next occurrence ordinal for the same [`EffectKey`], or `None` on `u32::MAX` overflow.
    #[must_use]
    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(next) => Some(Self(next)),
            None => None,
        }
    }
}

impl fmt::Display for EffectOccurrence {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "occ:{}", self.0)
    }
}

/// Canonical fingerprint of an outbound request used to match reruns against the journal.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EffectKey {
    method: String,
    uri: String,
    body_digest: [u8; 32],
}

impl EffectKey {
    /// Constructs a canonical request fingerprint from HTTP method, normalized URI and 32-byte body digest.
    #[must_use]
    pub fn new(method: impl Into<String>, uri: impl Into<String>, body_digest: [u8; 32]) -> Self {
        Self {
            method: method.into(),
            uri: uri.into(),
            body_digest,
        }
    }

    /// Canonical request verb (for example `"POST"`).
    #[must_use]
    pub fn method(&self) -> &str {
        &self.method
    }

    /// Canonical target URI without volatile query tokens.
    #[must_use]
    pub fn uri(&self) -> &str {
        &self.uri
    }

    /// 32-byte digest of the canonicalized request payload.
    #[must_use]
    pub const fn body_digest(&self) -> &[u8; 32] {
        &self.body_digest
    }
}

impl fmt::Display for EffectKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.method, self.uri)
    }
}

/// Composite address of one outbound effect inside the Plot journal.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct EffectSlot {
    turn: TurnId,
    key: EffectKey,
    occurrence: EffectOccurrence,
}

impl EffectSlot {
    /// Names the `occurrence`-th request with fingerprint `key` inside `turn`.
    #[must_use]
    pub const fn new(turn: TurnId, key: EffectKey, occurrence: EffectOccurrence) -> Self {
        Self {
            turn,
            key,
            occurrence,
        }
    }

    /// Turn that issued this effect.
    #[must_use]
    pub const fn turn(&self) -> TurnId {
        self.turn
    }

    /// Canonical fingerprint of this effect.
    #[must_use]
    pub const fn key(&self) -> &EffectKey {
        &self.key
    }

    /// Zero-based occurrence of `key` within `turn`.
    #[must_use]
    pub const fn occurrence(&self) -> EffectOccurrence {
        self.occurrence
    }
}

impl fmt::Display for EffectSlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}/{}", self.turn, self.key, self.occurrence)
    }
}

/// HTTP response captured by the Effect port and returned verbatim on replay.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct RecordedResponse {
    status: u16,
    headers: Vec<(String, Vec<u8>)>,
    body: Vec<u8>,
}

impl RecordedResponse {
    /// Captures a status code, header pairs and body bytes for deterministic replay.
    #[must_use]
    pub const fn new(status: u16, headers: Vec<(String, Vec<u8>)>, body: Vec<u8>) -> Self {
        Self {
            status,
            headers,
            body,
        }
    }

    /// HTTP status code (for example `200`).
    #[must_use]
    pub const fn status(&self) -> u16 {
        self.status
    }

    /// Captured response header pairs.
    #[must_use]
    pub fn headers(&self) -> &[(String, Vec<u8>)] {
        &self.headers
    }

    /// Captured response body bytes.
    #[must_use]
    pub fn body(&self) -> &[u8] {
        &self.body
    }
}

/// Category of transport or policy failure recorded when an outbound call fails and returns to the guest.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum FailureKind {
    /// Destination forbidden by policy or Connection refused before bytes were accepted.
    Refused,
    /// Attempt timed out and the timeout error was delivered to the guest handler.
    TimedOut,
    /// TLS handshake failed.
    TlsFailed,
    /// Response exceeded configured body size limit.
    ResponseTooLarge,
}

/// Outcome of an outbound call persisted once the Effect port hands a result back to the guest.
///
/// Recording transport failures alongside HTTP responses prevents a handled
/// error from remaining [`EffectRecord::InFlight`] and falsely appearing
/// ambiguous on a later rerun.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum RecordedOutcome {
    /// Upstream returned a complete HTTP response (persisted after clean stream EOF).
    Response(RecordedResponse),
    /// Outbound call failed and the failure was delivered to the guest.
    TransportFailure {
        /// Category of failure replayed on rerun.
        kind: FailureKind,
        /// Diagnostic description.
        detail: String,
    },
}

/// Durable journal entry for a single [`EffectSlot`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum EffectRecord {
    /// Persisted before bytes were transmitted; runner crashed before recording an outcome.
    InFlight,
    /// Outbound call finished (with response or handled failure) and its outcome was persisted.
    Completed {
        /// Captured outcome replayed to future generations rerunning this turn.
        outcome: RecordedOutcome,
    },
}

/// Result of [`crate::PlotStore::record_intent`], distinguishing a fresh slot from an existing record.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum IntentOutcome {
    /// Slot did not exist and `InFlight` was newly persisted; caller may transmit.
    RecordedNew,
    /// Slot was already present in the Plot; caller MUST NOT transmit as a fresh request.
    AlreadyRecorded(EffectRecord),
}

/// Operator-declared policy when a rerun diverges from the recorded effect journal.
///
/// Divergence is declared only when the turn ends (`UnconsumedEffect`) or when a
/// parked unknown request exceeds its hold timeout with prior records still unconsumed.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MismatchPolicy {
    /// Fail-stop the worker and hold the turn for inspection without sending.
    Halt,
    /// Pause the turn and notify an operator before taking further action.
    Escalate,
}

/// Operator-declared policy when takeover encounters an [`EffectRecord::InFlight`] slot.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AmbiguousPolicy {
    /// Do not re-send automatically; surface the ambiguous effect to the application or operator.
    Halt,
    /// Re-send after verifying ownership via [`crate::PlotStore::prepare_ambiguous_retry`].
    RetrySend,
}

/// Action the Effect port must take when the guest issues `(candidate_key, occurrence)` during a turn.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplayDecision<'a> {
    /// All prior journaled effects for this turn have been consumed; record intent and transmit.
    SendNew,
    /// Matching [`EffectRecord::Completed`] entry found; mark consumed and replay outcome without network I/O.
    Reuse(&'a RecordedOutcome),
    /// Matching [`EffectRecord::InFlight`] entry found; crash occurred inside `[record_intent, record_outcome]`.
    AmbiguousInFlight,
    /// Unknown request arrived while prior journaled effects remain unconsumed.
    ///
    /// In `Promise.all([A, B])` where the earlier run crashed after recording `A`
    /// and before recording `B`, `B` may reach the Effect port before `A` on
    /// rerun. Holding `B` until `A` arrives and consumes its record allows `B`
    /// to proceed cleanly as [`ReplayDecision::SendNew`]; divergence is reported
    /// only if the turn finishes or the hold timer expires with `A` still unused.
    HoldUntilPriorConsumed,
}

/// Evaluates an outbound request against a turn's claim-time effect journal.
#[must_use]
pub fn decide_turn_replay<'a>(
    prior_effects: &'a BTreeMap<(EffectKey, EffectOccurrence), EffectRecord>,
    consumed: &BTreeSet<(EffectKey, EffectOccurrence)>,
    candidate_key: &EffectKey,
    occurrence: EffectOccurrence,
) -> ReplayDecision<'a> {
    let lookup = (candidate_key.clone(), occurrence);
    match prior_effects.get(&lookup) {
        Some(EffectRecord::Completed { outcome }) => ReplayDecision::Reuse(outcome),
        Some(EffectRecord::InFlight) => ReplayDecision::AmbiguousInFlight,
        None => {
            let all_prior_consumed = prior_effects.keys().all(|entry| consumed.contains(entry));
            if all_prior_consumed {
                ReplayDecision::SendNew
            } else {
                ReplayDecision::HoldUntilPriorConsumed
            }
        }
    }
}

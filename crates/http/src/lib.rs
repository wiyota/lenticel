//! Effect port: outbound requests of a turn, sent once and answered again after a crash.
//!
//! [`TurnEffects`] decides for each request of the container whether it goes
//! out, is answered from the journal of an earlier attempt, or has to wait. It
//! has no sockets: a proxy carries out its [`Step`]s.

mod effects;

pub use effects::{EffectError, RequestId, Step, TurnEffects};

//! Effect port: outbound requests of a turn, sent once and answered again after a crash.
//!
//! The container sends its requests to an [`EffectPort`] instead of the real
//! service. [`TurnEffects`] decides for each one whether it goes out, is
//! answered from the journal of an earlier attempt, or has to wait. A [`Poll`] asks for events, so
//! the runner answers it.
//!
//! A [`JobRequest`] goes the other way: it brings the container a job that another program left.

mod body;
mod done;
mod effects;
mod exchange;
mod job;
mod poll;
mod port;
mod service;

pub use body::NonceField;
pub use done::DoneBefore;
pub use effects::{EffectError, RequestId, Step, TurnEffects};
pub use exchange::{Destination, DestinationError, Destinations};
pub use job::{JobReply, JobRequest, Malformed, Unanswered};
pub use poll::{Abandoned, Poll};
pub use port::{EffectPort, PortEvent};
pub use service::{RequestNumber, Service, Serving};

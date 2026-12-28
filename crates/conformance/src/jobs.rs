//! What every store does that takes [`Jobs`].

use lenticel_core::{Job, JobId, Jobs, PlotStore};
use proptest::prelude::*;

use crate::{Call, Sides, calls};

/// A call of whoever leaves jobs, or of the owner of the Plot. A job is its number.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum JobCall {
    /// A call of the owner.
    Plot(Call),
    /// [`Jobs::leave_job`].
    Leave(u8),
    /// [`Jobs::job`].
    Find(u8),
    /// [`Jobs::forget_job`].
    Forget(u8),
}

/// Calls that a [`Vec`] strategy can put in any order.
pub fn job_calls() -> impl Strategy<Value = JobCall> {
    let small = 0..3_u8;
    prop_oneof![
        8 => calls().prop_map(JobCall::Plot),
        3 => Just(JobCall::Plot(Call::NextJob)),
        3 => small.clone().prop_map(|job| JobCall::Plot(Call::OpenJob(job))),
        3 => small.clone().prop_map(JobCall::Leave),
        1 => small.clone().prop_map(JobCall::Find),
        1 => small.prop_map(JobCall::Forget),
    ]
}

pub(crate) fn id(job: u8) -> JobId {
    JobId::new(vec![b'j', job])
}

/// Makes `calls` on `store`, which nobody has claimed yet, and on a
/// [`MemoryPlot`](lenticel_core::MemoryPlot).
///
/// ```
/// use lenticel_conformance::{does_jobs_like_memory, job_calls};
/// use lenticel_core::MemoryPlot;
/// use proptest::prelude::*;
///
/// proptest!(|(calls in prop::collection::vec(job_calls(), 1..60))| {
///     does_jobs_like_memory(&mut MemoryPlot::new(), &calls);
/// });
/// ```
///
/// # Panics
///
/// Panics if the answers differ.
pub fn does_jobs_like_memory(store: &mut (impl PlotStore + Jobs), calls: &[JobCall]) {
    let mut sides = Sides::claim(store);
    for call in calls {
        match call {
            JobCall::Plot(call) => sides.make(call),
            JobCall::Leave(job) => {
                let job = Job::new(id(*job), vec![*job; 300]);
                sides.ask(|side| side.leave_job(&job), |side| side.leave_job(&job));
            }
            JobCall::Find(job) => {
                let id = id(*job);
                sides.ask(|side| side.job(&id), |side| side.job(&id));
            }
            JobCall::Forget(job) => {
                let id = id(*job);
                sides.ask(|side| side.forget_job(&id), |side| side.forget_job(&id));
            }
        }
    }
    sides.end();
}

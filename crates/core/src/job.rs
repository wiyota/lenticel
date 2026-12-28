//! Work that other programs leave for a worker, and how it ended.

use std::collections::{BTreeMap, VecDeque};
use std::error::Error;
use std::fmt;

/// Name of a job, which no other job of the same worker ever has.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct JobId(Vec<u8>);

impl JobId {
    /// The job that whoever leaves it calls `name`.
    #[must_use]
    pub const fn new(name: Vec<u8>) -> Self {
        Self(name)
    }

    /// The name.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.escape_ascii())
    }
}

/// Work for one turn, whose reply goes back to whoever left it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Job {
    id: JobId,
    payload: Vec<u8>,
}

impl Job {
    /// `payload` is what the container is given, in whatever form the runner understands.
    #[must_use]
    pub const fn new(id: JobId, payload: Vec<u8>) -> Self {
        Self { id, payload }
    }

    /// Its name.
    #[must_use]
    pub const fn id(&self) -> &JobId {
        &self.id
    }

    /// The work itself.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }
}

/// How the turn of a job ended.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum JobEnd {
    /// The container replied this.
    Reply(Vec<u8>),
    /// The job was tried as often as it may, and no try came to an end. What the container
    /// did meanwhile stays done.
    GivenUp,
}

/// Where a job is that was left with [`Jobs::leave_job`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub enum JobState {
    /// Its turn has not ended, and may not have begun.
    Waiting,
    /// Its turn ended, and nobody [took](Jobs::forget_job) the end yet.
    Ended(JobEnd),
}

/// The store of the [`Jobs`] did not answer. The call may or may not have had its effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobError(String);

impl JobError {
    /// An error that says `why`.
    #[must_use]
    pub fn new(why: impl Into<String>) -> Self {
        Self(why.into())
    }
}

impl fmt::Display for JobError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the store of the jobs did not answer: {}", self.0)
    }
}

impl Error for JobError {}

/// Where other programs leave jobs for a worker, whether or not it runs.
///
/// Nothing here is fenced by a [`Generation`](crate::Generation): the one who leaves a job does not
/// own the Plot. The owner takes the jobs with [`PlotStore::next_job`](crate::PlotStore::next_job),
/// one per turn, and the write that ends the turn takes the job away and leaves its
/// [`JobEnd`]. So a job ends once, however often it was tried.
pub trait Jobs {
    /// Leaves `job` behind those that wait, and says where it is.
    ///
    /// One that waits or has ended already stays as it is, so whoever lost the answer can leave
    /// it again. After [`Jobs::forget_job`] the store no longer recognizes it.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn leave_job(&mut self, job: &Job) -> Result<JobState, JobError>;

    /// Where the job is, or `None` if it is not here.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn job(&mut self, id: &JobId) -> Result<Option<JobState>, JobError>;

    /// Removes a job, and shows where it was.
    ///
    /// One that has ended was taken. One that waits is withdrawn: its turn, if it is open, can no
    /// longer end, though the container may have done a part of the work.
    ///
    /// # Errors
    ///
    /// Without an answer from the store.
    fn forget_job(&mut self, id: &JobId) -> Result<Option<JobState>, JobError>;
}

/// The [`Jobs`] of a Plot in memory.
#[derive(Debug, Clone, Default)]
pub(crate) struct Desk {
    waiting: VecDeque<Job>,
    ended: BTreeMap<JobId, JobEnd>,
}

impl Desk {
    /// The job called `id` if it waits, else the oldest one.
    pub(crate) fn next(&self, id: Option<&JobId>) -> Option<&Job> {
        id.and_then(|id| self.waiting(id))
            .or_else(|| self.waiting.front())
    }

    pub(crate) fn waiting(&self, id: &JobId) -> Option<&Job> {
        self.waiting.iter().find(|job| job.id() == id)
    }

    pub(crate) fn end(&mut self, id: &JobId, end: &JobEnd) {
        self.waiting.retain(|job| job.id() != id);
        let _none = self.ended.insert(id.clone(), end.clone());
    }

    pub(crate) fn leave(&mut self, job: &Job) -> JobState {
        self.state(job.id()).unwrap_or_else(|| {
            self.waiting.push_back(job.clone());
            JobState::Waiting
        })
    }

    pub(crate) fn state(&self, id: &JobId) -> Option<JobState> {
        self.waiting(id)
            .map(|_waiting| JobState::Waiting)
            .or_else(|| self.ended.get(id).cloned().map(JobState::Ended))
    }

    pub(crate) fn forget(&mut self, id: &JobId) -> Option<JobState> {
        let state = self.state(id);
        self.waiting.retain(|job| job.id() != id);
        let _ended = self.ended.remove(id);
        state
    }
}

//! Runner side: a [`PlotStore`] whose Plot lives in the daemon.

use std::collections::BTreeSet;
use std::io;
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use lenticel_core::{
    Arrival, Board, BoardError, CursorAdvance, EffectSlot, FencedCommand, FencedReply, Generation,
    Held, Holder, InputPos, IntentOutcome, Job, JobError, JobId, JobState, Jobs, Lease, LeaseError,
    Offer, OpenedTurn, PlotError, PlotSnapshot, PlotStore, Reception, RecordedOutcome,
    SessionBootstrap, TurnCommit, TurnId, TurnOrigin, TurnTrigger, UpstreamCursor,
};
use serde::de::DeserializeOwned;

use crate::wire::{
    Advance, BoardRequest, JobRequest, LeaseRequest, Origin, Request, receive, send,
};

/// Connection to the Plot held by `lenticel-plotd`.
///
/// When a call fails in transport it is unknown whether the daemon applied it,
/// so the connection is dropped and every later call fails with
/// [`PlotError::Backend`]. The runner then does what it does for any failed
/// Plot write: kill the container, connect again and claim a new generation.
#[derive(Debug)]
pub struct RemotePlot {
    stream: Mutex<Option<UnixStream>>,
}

impl RemotePlot {
    /// Connects to the daemon listening on `socket`.
    ///
    /// # Errors
    ///
    /// Returns the connection error, for example when the daemon is not up yet.
    pub fn connect(socket: impl AsRef<Path>) -> io::Result<Self> {
        let stream = UnixStream::connect(socket)?;
        Ok(Self {
            stream: Mutex::new(Some(stream)),
        })
    }

    fn call<T: DeserializeOwned>(&self, request: &Request) -> Result<T, PlotError> {
        let mut slot = self.stream.lock().unwrap_or_else(PoisonError::into_inner);
        // Put back only after a complete exchange.
        let stream = slot
            .take()
            .ok_or_else(|| PlotError::Backend("connection lost by an earlier call".to_owned()))?;
        let reply = send(&stream, request)
            .and_then(|()| receive(&stream))
            .map_err(|error| PlotError::Backend(error.to_string()))?;
        *slot = Some(stream);
        drop(slot);
        reply
    }

    fn ask<T: DeserializeOwned>(&self, request: BoardRequest) -> Result<T, BoardError> {
        let answer = self.call(&Request::Board(request));
        answer.map_err(|error| BoardError::new(error.to_string()))
    }

    fn ask_jobs<T: DeserializeOwned>(&self, request: JobRequest) -> Result<T, JobError> {
        let answer = self.call(&Request::Jobs(request));
        answer.map_err(|error| JobError::new(error.to_string()))
    }
}

impl Board for RemotePlot {
    fn known(&mut self, digests: &[[u8; 32]]) -> Result<BTreeSet<[u8; 32]>, BoardError> {
        self.ask(BoardRequest::Known(digests.to_vec()))
    }

    fn leave(&mut self, offer: &Offer) -> Result<(), BoardError> {
        self.ask(BoardRequest::Leave(offer.clone()))
    }

    fn offers(&mut self) -> Result<Vec<Offer>, BoardError> {
        self.ask(BoardRequest::Offers)
    }

    fn remove(&mut self, digest: &[u8; 32]) -> Result<(), BoardError> {
        self.ask(BoardRequest::Remove(*digest))
    }

    fn post(&mut self, notice: &[u8]) -> Result<(), BoardError> {
        self.ask(BoardRequest::Post(notice.to_vec()))
    }

    fn notice(&mut self) -> Result<Option<Vec<u8>>, BoardError> {
        self.ask(BoardRequest::Notice)
    }
}

impl Jobs for RemotePlot {
    fn leave_job(&mut self, job: &Job) -> Result<JobState, JobError> {
        self.ask_jobs(JobRequest::Leave(job.clone()))
    }

    fn job(&mut self, id: &JobId) -> Result<Option<JobState>, JobError> {
        self.ask_jobs(JobRequest::Find(id.clone()))
    }

    fn forget_job(&mut self, id: &JobId) -> Result<Option<JobState>, JobError> {
        self.ask_jobs(JobRequest::Forget(id.clone()))
    }
}

impl Lease for RemotePlot {
    fn hold(&mut self, holder: Holder, term: Duration) -> Result<Held, LeaseError> {
        let answer = self.call(&Request::Lease(LeaseRequest::Hold(holder, term)));
        answer.map_err(|error| LeaseError::new(error.to_string()))
    }

    fn release(&mut self, holder: Holder) -> Result<(), LeaseError> {
        let answer = self.call(&Request::Lease(LeaseRequest::Release(holder)));
        answer.map_err(|error| LeaseError::new(error.to_string()))
    }
}

impl From<CursorAdvance> for Advance {
    fn from(advance: CursorAdvance) -> Self {
        Self::new(advance.expected_pos(), advance.next_pos())
    }
}

impl TryFrom<TurnOrigin<'_>> for Origin {
    type Error = PlotError;

    fn try_from(origin: TurnOrigin<'_>) -> Result<Self, PlotError> {
        match origin {
            TurnOrigin::Upstream(cursor) => Ok(Self::Upstream(cursor.clone())),
            TurnOrigin::Internal => Ok(Self::Internal),
            TurnOrigin::Job(id, end) => Ok(Self::Job(id.clone(), end.clone())),
            other => Err(PlotError::Backend(format!("no wire form for {other:?}"))),
        }
    }
}

impl PlotStore for RemotePlot {
    fn claim(&mut self) -> Result<PlotSnapshot, PlotError> {
        self.call(&Request::Claim)
    }

    fn verify_generation(&self, generation: Generation) -> Result<(), PlotError> {
        self.call(&Request::VerifyGeneration(generation))
    }

    fn next_job(&mut self, generation: Generation) -> Result<Option<Job>, PlotError> {
        self.call(&Request::NextJob(generation))
    }

    fn open_turn(
        &mut self,
        generation: Generation,
        expected_pos: InputPos,
        trigger: TurnTrigger,
    ) -> Result<OpenedTurn, PlotError> {
        self.call(&Request::OpenTurn {
            generation,
            expected_pos,
            trigger,
        })
    }

    fn save_session_bootstrap(
        &mut self,
        generation: Generation,
        bootstrap: &SessionBootstrap,
    ) -> Result<(), PlotError> {
        self.call(&Request::SaveSessionBootstrap {
            generation,
            bootstrap: bootstrap.clone(),
        })
    }

    fn receive(
        &mut self,
        generation: Generation,
        arrival: &Arrival,
    ) -> Result<Reception, PlotError> {
        self.call(&Request::Receive {
            generation,
            arrival: arrival.clone(),
        })
    }

    fn advance_level0_cursor(
        &mut self,
        generation: Generation,
        advance: CursorAdvance,
        cursor: &UpstreamCursor,
    ) -> Result<(), PlotError> {
        self.call(&Request::AdvanceLevel0Cursor {
            generation,
            advance: advance.into(),
            cursor: cursor.clone(),
        })
    }

    fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, PlotError> {
        self.call(&Request::Read(key.to_vec()))
    }

    fn record_intent(
        &mut self,
        generation: Generation,
        slot: EffectSlot,
    ) -> Result<IntentOutcome, PlotError> {
        self.call(&Request::RecordIntent { generation, slot })
    }

    fn prepare_ambiguous_retry(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
    ) -> Result<(), PlotError> {
        self.call(&Request::PrepareAmbiguousRetry {
            generation,
            slot: slot.clone(),
        })
    }

    fn record_outcome(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
        outcome: RecordedOutcome,
    ) -> Result<(), PlotError> {
        self.call(&Request::RecordOutcome {
            generation,
            slot: slot.clone(),
            outcome,
        })
    }

    fn commit_turn(&mut self, commit: &TurnCommit<'_>) -> Result<(), PlotError> {
        self.call(&Request::CommitTurn {
            generation: commit.generation(),
            turn: commit.turn(),
            advance: Advance::new(commit.expected_pos(), commit.next_pos()),
            origin: commit.origin().try_into()?,
            consumed: commit.consumed().clone(),
            draft: commit.draft().clone(),
        })
    }

    fn skip_poison_turn(
        &mut self,
        generation: Generation,
        turn: TurnId,
        advance: CursorAdvance,
        origin: TurnOrigin<'_>,
    ) -> Result<(), PlotError> {
        self.call(&Request::SkipPoisonTurn {
            generation,
            turn,
            advance: advance.into(),
            origin: origin.try_into()?,
        })
    }

    fn execute_fenced(
        &mut self,
        generation: Generation,
        command: &FencedCommand,
    ) -> Result<FencedReply, PlotError> {
        self.call(&Request::ExecuteFenced {
            generation,
            command: command.clone(),
        })
    }
}

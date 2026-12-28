//! Daemon side: one Plot shared by every runner that connects.

use std::io;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::{Arc, Mutex, PoisonError};
use std::thread;

use lenticel_core::{
    Board as _, BoardError, JobError, Jobs as _, Lease as _, LeaseError, MemoryLease, MemoryPlot,
    PlotError, PlotStore, TurnCommit,
};
use serde::Serialize;

use crate::wire::{BoardRequest, JobRequest, LeaseRequest, Request, receive, send};

/// Serves `store` to every connection on `listener`, one thread each.
///
/// Connections are not exclusive: a paused runner and its successor both stay
/// connected, and only the Plot's [`lenticel_core::Generation`] decides who may
/// write. Each call runs to completion under one lock, so a runner killed in
/// the middle of a call leaves it either applied in full or never received.
///
/// # Errors
///
/// Returns the error that stopped `listener` from accepting connections.
pub fn serve(listener: &UnixListener, store: MemoryPlot) -> io::Result<()> {
    let plot = Arc::new(Mutex::new(store));
    let lease = MemoryLease::new();
    loop {
        let (stream, _) = listener.accept()?;
        let (shared, held) = (Arc::clone(&plot), lease.clone());
        // A connection ends when its runner dies; that is the experiment, not a failure.
        let _detached = thread::spawn(move || serve_connection(&stream, &shared, held));
    }
}

fn serve_connection(
    stream: &UnixStream,
    plot: &Mutex<MemoryPlot>,
    mut lease: MemoryLease,
) -> io::Result<()> {
    loop {
        let request = receive(stream)?;
        answer(stream, plot, &mut lease, request)?;
    }
}

fn answer_lease(
    stream: &UnixStream,
    lease: &mut MemoryLease,
    request: LeaseRequest,
) -> io::Result<()> {
    let failed = |error: LeaseError| PlotError::Backend(error.to_string());
    match request {
        LeaseRequest::Hold(holder, term) => send(stream, &lease.hold(holder, term).map_err(failed)),
        LeaseRequest::Release(holder) => send(stream, &lease.release(holder).map_err(failed)),
    }
}

fn answer(
    stream: &UnixStream,
    plot: &Mutex<MemoryPlot>,
    lease: &mut MemoryLease,
    request: Request,
) -> io::Result<()> {
    match request {
        Request::Claim => reply(stream, plot, PlotStore::claim),
        Request::VerifyGeneration(generation) => {
            reply(stream, plot, |store| store.verify_generation(generation))
        }
        Request::NextJob(generation) => reply(stream, plot, |store| store.next_job(generation)),
        Request::OpenTurn {
            generation,
            expected_pos,
            trigger,
        } => reply(stream, plot, |store| {
            store.open_turn(generation, expected_pos, trigger)
        }),
        Request::SaveSessionBootstrap {
            generation,
            bootstrap,
        } => reply(stream, plot, |store| {
            store.save_session_bootstrap(generation, &bootstrap)
        }),
        Request::Receive {
            generation,
            arrival,
        } => reply(stream, plot, |store| store.receive(generation, &arrival)),
        Request::AdvanceLevel0Cursor {
            generation,
            advance,
            cursor,
        } => reply(stream, plot, |store| {
            advance
                .checked()
                .and_then(|advance| store.advance_level0_cursor(generation, advance, &cursor))
        }),
        Request::Read(key) => reply(stream, plot, |store| store.read(&key)),
        Request::RecordIntent { generation, slot } => {
            reply(stream, plot, |store| store.record_intent(generation, slot))
        }
        Request::PrepareAmbiguousRetry { generation, slot } => reply(stream, plot, |store| {
            store.prepare_ambiguous_retry(generation, &slot)
        }),
        Request::RecordOutcome {
            generation,
            slot,
            outcome,
        } => reply(stream, plot, |store| {
            store.record_outcome(generation, &slot, outcome)
        }),
        Request::CommitTurn {
            generation,
            turn,
            advance,
            origin,
            consumed,
            draft,
        } => reply(stream, plot, |store| {
            advance.checked().and_then(|advance| {
                let commit = TurnCommit::new(generation, turn, advance, origin.borrowed(), &draft)
                    .with_consumed(&consumed);
                store.commit_turn(&commit)
            })
        }),
        Request::SkipPoisonTurn {
            generation,
            turn,
            advance,
            origin,
        } => reply(stream, plot, |store| {
            advance.checked().and_then(|advance| {
                store.skip_poison_turn(generation, turn, advance, origin.borrowed())
            })
        }),
        Request::ExecuteFenced {
            generation,
            command,
        } => reply(stream, plot, |store| {
            store.execute_fenced(generation, &command)
        }),
        Request::Lease(request) => answer_lease(stream, lease, request),
        Request::Board(request) => answer_board(stream, plot, request),
        Request::Jobs(request) => answer_jobs(stream, plot, &request),
    }
}

fn answer_board(
    stream: &UnixStream,
    plot: &Mutex<MemoryPlot>,
    request: BoardRequest,
) -> io::Result<()> {
    // The client turns errors back, so that both kinds of calls have the same answers.
    let failed = |error: BoardError| PlotError::Backend(error.to_string());
    match request {
        BoardRequest::Known(digests) => {
            reply(stream, plot, |board| board.known(&digests).map_err(failed))
        }
        BoardRequest::Leave(offer) => {
            reply(stream, plot, |board| board.leave(&offer).map_err(failed))
        }
        BoardRequest::Offers => reply(stream, plot, |board| board.offers().map_err(failed)),
        BoardRequest::Remove(digest) => {
            reply(stream, plot, |board| board.remove(&digest).map_err(failed))
        }
        BoardRequest::Post(notice) => {
            reply(stream, plot, |board| board.post(&notice).map_err(failed))
        }
        BoardRequest::Notice => reply(stream, plot, |board| board.notice().map_err(failed)),
    }
}

fn answer_jobs(
    stream: &UnixStream,
    plot: &Mutex<MemoryPlot>,
    request: &JobRequest,
) -> io::Result<()> {
    let failed = |error: JobError| PlotError::Backend(error.to_string());
    match request {
        JobRequest::Leave(job) => reply(stream, plot, |jobs| jobs.leave_job(job).map_err(failed)),
        JobRequest::Find(id) => reply(stream, plot, |jobs| jobs.job(id).map_err(failed)),
        JobRequest::Forget(id) => reply(stream, plot, |jobs| jobs.forget_job(id).map_err(failed)),
    }
}

/// Runs one store call under the lock and sends its result after releasing it.
fn reply<T: Serialize>(
    stream: &UnixStream,
    plot: &Mutex<MemoryPlot>,
    call: impl FnOnce(&mut MemoryPlot) -> Result<T, PlotError>,
) -> io::Result<()> {
    let result = call(&mut plot.lock().unwrap_or_else(PoisonError::into_inner));
    send(stream, &result)
}

//! The daemon answers every call exactly as a [`MemoryPlot`] in the same process does.

#![cfg(test)]

use std::os::unix::net::UnixListener;
use std::thread;

use lenticel_conformance::{
    answers_like_memory, calls, claim_and_keep, does_jobs_like_memory, job_calls, passes_on_offers,
};
use lenticel_core::MemoryPlot;
use lenticel_harness::{RemotePlot, serve};
use proptest::prelude::*;
use tempfile::TempDir;

/// A new daemon's Plot. The directory has its socket.
fn remote() -> (RemotePlot, TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let socket = dir.path().join("plot.sock");
    let listener = UnixListener::bind(&socket).expect("bind");
    let _daemon = thread::spawn(move || serve(&listener, MemoryPlot::new()));
    (RemotePlot::connect(&socket).expect("connect"), dir)
}

#[test]
fn a_remote_board_passes_on_offers() {
    let (mut remote, _dir) = remote();
    passes_on_offers(&mut remote, claim_and_keep);
}

proptest! {
    #[test]
    fn a_remote_plot_answers_like_a_local_one(calls in prop::collection::vec(calls(), 1..60)) {
        let (mut remote, _dir) = remote();
        answers_like_memory(&mut remote, &calls);
    }

    #[test]
    fn a_remote_plot_does_jobs_like_a_local_one(
        calls in prop::collection::vec(job_calls(), 1..60),
    ) {
        let (mut remote, _dir) = remote();
        does_jobs_like_memory(&mut remote, &calls);
    }
}

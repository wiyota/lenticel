//! The daemon answers every call exactly as a [`MemoryPlot`] in the same process does.

#![cfg(test)]

#[path = "same_as_memory/calls.rs"]
mod calls;

use std::os::unix::net::UnixListener;
use std::thread;

use lenticel_core::MemoryPlot;
use lenticel_harness::{RemotePlot, serve};
use proptest::prelude::*;

proptest! {
    #[test]
    fn a_remote_plot_answers_like_a_local_one(calls in prop::collection::vec(calls::calls(), 1..60)) {
        let dir = tempfile::tempdir().expect("temp dir");
        let socket = dir.path().join("plot.sock");
        let listener = UnixListener::bind(&socket).expect("bind");
        let _daemon = thread::spawn(move || serve(&listener, MemoryPlot::new()));
        let mut remote = RemotePlot::connect(&socket).expect("connect");
        calls::answers_like_memory(&mut remote, &calls);
    }
}

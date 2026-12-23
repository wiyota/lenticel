//! `discord <socket> <token file> <command> [arguments]`: runs a Discord bot, with the Plot in
//! `lenticel-plotd`.
//!
//! `DISCORD_GATEWAY` and `DISCORD_API` name another Discord, such as a simulated one.

use std::env;
use std::error::Error;
use std::ffi::OsString;
use std::path::Path;

use lenticel_core::AmbiguousPolicy;
use lenticel_harness::RemotePlot;
use lenticel_runner::{DiscordWorker, FailedEvent, Program, run};
use tracing_subscriber::filter::LevelFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_max_level(LevelFilter::DEBUG)
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
    let mut args = env::args_os().skip(1);
    let (Some(socket), Some(token), Some(command)) = (args.next(), args.next(), args.next()) else {
        return Err("usage: discord <socket> <token file> <command> [arguments]".into());
    };
    let hooks = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../hooks");
    let mut preload = OsString::from("--require ");
    preload.push(hooks.join("node/preload.cjs"));
    let program = args
        .fold(Program::new(command), Program::arg)
        .env("NODE_OPTIONS", preload)
        .env("PYTHONPATH", hooks.join("python"));
    let mut worker = DiscordWorker::new(program, std::fs::read_to_string(token)?.trim())
        .on_ambiguity(AmbiguousPolicy::RetrySend)
        // Many kills can hit the same event.
        .max_attempts(20)
        .on_failure(FailedEvent::Stop);
    if let (Ok(gateway), Ok(api)) = (env::var("DISCORD_GATEWAY"), env::var("DISCORD_API")) {
        worker = worker.at(gateway, api);
    }
    let stopped = run(&mut RemotePlot::connect(socket)?, &worker).await;
    Err(format!("{stopped:?}").into())
}

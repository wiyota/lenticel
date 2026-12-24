//! `twitch <socket> <credentials file> <command> [arguments]`: runs a bot on Twitch, with the Plot in
//! `lenticel-plotd`. Several of these share one bot.
//!
//! The file has the id of the app, its secret and a refresh token, one a line. `TWITCH_API` names
//! another Twitch, such as a simulated one.

use std::env;
use std::error::Error;
use std::time::Duration;

use lenticel_core::AmbiguousPolicy;
use lenticel_harness::RemotePlot;
use lenticel_runner::{FailedEvent, Hooks, Program, Twitch, TwitchCredentials, Worker, keep};
use tracing_subscriber::filter::LevelFilter;

const TERM: Duration = Duration::from_secs(2);

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_max_level(LevelFilter::DEBUG)
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .init();
    let mut args = env::args_os().skip(1);
    let (Some(socket), Some(credentials), Some(command)) = (args.next(), args.next(), args.next())
    else {
        return Err("usage: twitch <socket> <credentials file> <command> [arguments]".into());
    };
    let hooks = Hooks::unpack(&env::temp_dir().join("lenticel-hooks"))?;
    let program = args
        .fold(Program::new(command), Program::arg)
        .hooked(&hooks)?;
    let credentials = std::fs::read_to_string(credentials)?;
    let mut lines = credentials.lines();
    let (Some(id), Some(secret), Some(token)) = (lines.next(), lines.next(), lines.next()) else {
        return Err("the credentials are the app's id, its secret and a refresh token".into());
    };
    let mut bot = Twitch::new(TwitchCredentials::new(id, secret, token))
        .with_board(RemotePlot::connect(&socket)?);
    if let Ok(url) = env::var("TWITCH_API") {
        bot = bot.at(url);
    }
    let worker = Worker::new(program, bot)
        .on_ambiguity(AmbiguousPolicy::RetrySend)
        // Many kills can hit the same event.
        .max_attempts(20)
        .on_failure(FailedEvent::Stop);
    let lease = RemotePlot::connect(&socket)?;
    let mut plot = RemotePlot::connect(&socket)?;
    let stopped = keep(&mut plot, &worker, lease, TERM, std::future::pending()).await;
    Err(format!("{stopped:?}").into())
}

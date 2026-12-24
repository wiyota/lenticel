//! `telegram <socket> <token file> <command> [arguments]`: runs a bot on Telegram, with the Plot in
//! `lenticel-plotd`.
//!
//! `TELEGRAM_API` names another Telegram, such as a simulated one.

use std::env;
use std::error::Error;

use lenticel_core::AmbiguousPolicy;
use lenticel_harness::RemotePlot;
use lenticel_runner::{FailedEvent, Hooks, Program, Telegram, Worker, run};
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
        return Err("usage: telegram <socket> <token file> <command> [arguments]".into());
    };
    let hooks = Hooks::unpack(&env::temp_dir().join("lenticel-hooks"))?;
    let program = args
        .fold(Program::new(command), Program::arg)
        .hooked(&hooks)?;
    let token = std::fs::read_to_string(token)?;
    let mut bot = Telegram::new(token.trim());
    if let Ok(url) = env::var("TELEGRAM_API") {
        bot = bot.at(url);
    }
    let worker = Worker::new(program, bot)
        .on_ambiguity(AmbiguousPolicy::RetrySend)
        // Many kills can hit the same event.
        .max_attempts(20)
        .on_failure(FailedEvent::Stop);
    let stopped = run(&mut RemotePlot::connect(socket)?, &worker).await;
    Err(format!("{stopped:?}").into())
}

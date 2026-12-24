//! `slack <socket> <token file> <command> [arguments]`: runs an app on Slack, with the Plot in
//! `lenticel-plotd`.
//!
//! The file has the app's token (`xapp-`) in its first line and the bot's (`xoxb-`) in its second.
//! `SLACK_API` names another Slack, such as a simulated one.

use std::env;
use std::error::Error;

use lenticel_core::AmbiguousPolicy;
use lenticel_harness::RemotePlot;
use lenticel_runner::{FailedEvent, Hooks, Program, Slack, Worker, run};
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
        return Err("usage: slack <socket> <token file> <command> [arguments]".into());
    };
    let hooks = Hooks::unpack(&env::temp_dir().join("lenticel-hooks"))?;
    let program = args
        .fold(Program::new(command), Program::arg)
        .hooked(&hooks)?;
    let tokens = std::fs::read_to_string(token)?;
    let mut tokens = tokens.split_whitespace();
    let (Some(app_token), Some(bot_token)) = (tokens.next(), tokens.next()) else {
        return Err("the file needs two tokens".into());
    };
    let mut app = Slack::new(app_token, bot_token);
    if let Ok(url) = env::var("SLACK_API") {
        app = app.at(url);
    }
    let worker = Worker::new(program, app)
        .on_ambiguity(AmbiguousPolicy::RetrySend)
        // Many kills can hit the same event.
        .max_attempts(20)
        .on_failure(FailedEvent::Stop);
    let stopped = run(&mut RemotePlot::connect(socket)?, &worker).await;
    Err(format!("{stopped:?}").into())
}

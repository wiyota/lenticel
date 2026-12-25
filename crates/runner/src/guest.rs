//! The program as a process.

use std::ffi::OsString;
use std::io;
use std::process::Stdio;

use rustix::process::{Pid, Signal, kill_process_group};
use tokio::process::{Child, Command};

use crate::hooks::Hooks;

/// How to start the program.
#[derive(Debug, Clone)]
pub struct Program {
    command: OsString,
    args: Vec<OsString>,
    env: Vec<(OsString, OsString)>,
}

impl Program {
    /// A program that is started with `command`.
    #[must_use]
    pub fn new(command: impl Into<OsString>) -> Self {
        Self {
            command: command.into(),
            args: Vec::new(),
            env: Vec::new(),
        }
    }

    /// Adds an argument.
    #[must_use]
    pub fn arg(mut self, arg: impl Into<OsString>) -> Self {
        self.args.push(arg.into());
        self
    }

    /// Sets an environment variable, on top of the runner's own.
    #[must_use]
    pub fn env(mut self, name: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        self.env.push((name.into(), value.into()));
        self
    }

    /// Has a Node.js, Bun or Python program load `hooks`, beside what its `NODE_OPTIONS`,
    /// `BUN_OPTIONS` and `PYTHONPATH` name. Other programs do not mind.
    ///
    /// # Errors
    ///
    /// If the path of the hooks cannot be in a `PYTHONPATH`.
    pub fn hooked(self, hooks: &Hooks) -> io::Result<Self> {
        let node = hooks.node_options(self.setting("NODE_OPTIONS").as_deref());
        let bun = hooks.bun_options(self.setting("BUN_OPTIONS").as_deref());
        let python = hooks.python_path(self.setting("PYTHONPATH").as_deref())?;
        Ok(self
            .env("NODE_OPTIONS", node)
            .env("BUN_OPTIONS", bun)
            .env("PYTHONPATH", python))
    }

    /// The environment variable `name` as the program would get it.
    fn setting(&self, name: &str) -> Option<OsString> {
        let own = self.env.iter().rev().find(|(other, _)| other == name);
        own.map(|(_, value)| value.clone())
            .or_else(|| std::env::var_os(name))
    }

    pub(crate) fn start(&self, ports: Vec<(&str, String)>) -> io::Result<Guest> {
        let child = Command::new(&self.command)
            .args(&self.args)
            .envs(self.env.iter().map(|(name, value)| (name, value)))
            .envs(ports)
            .stdin(Stdio::null())
            // Its own process group, so that its children are killed with it.
            .process_group(0)
            .kill_on_drop(true)
            .spawn()?;
        Ok(Guest { child })
    }
}

/// The running program.
#[derive(Debug)]
pub(crate) struct Guest {
    child: Child,
}

impl Guest {
    /// Waits until the program ends by itself. Can be cancelled.
    pub(crate) async fn ended(&mut self) {
        match self.child.wait().await {
            Ok(status) => tracing::warn!(%status, "the program ended"),
            Err(error) => tracing::error!(%error, "cannot wait for the program"),
        }
    }

    /// Kills the program and its children, and waits until it is gone.
    pub(crate) async fn kill(mut self) {
        self.kill_group();
        if let Err(error) = self.child.kill().await {
            tracing::error!(%error, "cannot kill the program");
        }
    }

    /// Kills the program and its children, unless it is known to have ended.
    fn kill_group(&self) {
        let group = self
            .child
            .id()
            .and_then(|id| i32::try_from(id).ok())
            .and_then(Pid::from_raw);
        if let Some(Err(error)) = group.map(|group| kill_process_group(group, Signal::KILL)) {
            tracing::warn!(%error, "cannot kill the program's children");
        }
    }
}

impl Drop for Guest {
    /// For a runner that is cancelled.
    fn drop(&mut self) {
        self.kill_group();
    }
}

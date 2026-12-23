//! The address where the program finds its server.

use std::io;
use std::net::TcpListener as StdListener;
use std::sync::Arc;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread::{Builder, JoinHandle};

use lenticel_core::PlotError;
use tokio::net::TcpListener;
use tokio::runtime;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinSet;

use crate::hub::Hub;
use crate::program::serve;

enum Command {
    /// Accept connections for a new owner of the Plot, once the server refuses the former ones.
    Serve(Arc<Hub>, SyncSender<io::Result<()>>),
    /// Close all connections.
    Stop(SyncSender<io::Result<()>>),
}

/// Handle to the port's thread; dropping it stops the port and waits for the thread.
#[derive(Debug)]
pub(crate) struct Port {
    commands: Option<UnboundedSender<Command>>,
    thread: Option<JoinHandle<()>>,
}

impl Port {
    pub(crate) fn start(listener: StdListener) -> Result<Self, PlotError> {
        let failed = |error: io::Error| PlotError::Backend(error.to_string());
        listener.set_nonblocking(true).map_err(failed)?;
        let runtime = runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(failed)?;
        let listener = {
            let _inside = runtime.enter();
            TcpListener::from_std(listener).map_err(failed)?
        };
        let (commands, queue) = unbounded_channel();
        let thread = Builder::new()
            .name("lenticel-redis-port".to_owned())
            .spawn(move || runtime.block_on(run(&listener, queue)))
            .map_err(failed)?;
        Ok(Self {
            commands: Some(commands),
            thread: Some(thread),
        })
    }

    pub(crate) fn serve(&self, hub: Arc<Hub>) -> Result<(), PlotError> {
        self.ask(|done| Command::Serve(hub, done))
    }

    pub(crate) fn stop(&self) -> Result<(), PlotError> {
        self.ask(Command::Stop)
    }

    fn ask(
        &self,
        command: impl FnOnce(SyncSender<io::Result<()>>) -> Command,
    ) -> Result<(), PlotError> {
        let gone = || PlotError::Backend("the Redis port ended".to_owned());
        let (answer, wait) = sync_channel(1);
        self.commands
            .as_ref()
            .ok_or_else(gone)?
            .send(command(answer))
            .map_err(|_| gone())?;
        wait.recv()
            .map_err(|_| gone())?
            .map_err(|error| PlotError::Backend(format!("Redis: {error}")))
    }
}

impl Drop for Port {
    fn drop(&mut self) {
        drop(self.commands.take());
        if let Some(thread) = self.thread.take() {
            // The thread's panic was already reported by the panic hook.
            drop(thread.join());
        }
    }
}

/// Connections of the program that one owner of the Plot serves.
struct Life {
    hub: Arc<Hub>,
    connections: JoinSet<()>,
}

async fn run(listener: &TcpListener, mut queue: UnboundedReceiver<Command>) {
    let mut life: Option<Life> = None;
    loop {
        tokio::select! {
            command = queue.recv() => match command {
                Some(command) => obey(&mut life, command).await,
                None => return,
            },
            accepted = listener.accept() => {
                if let (Ok((stream, _)), Some(living)) = (accepted, &mut life) {
                    while living.connections.try_join_next().is_some() {}
                    let hub = Arc::clone(&living.hub);
                    let _handle = living
                        .connections
                        .spawn(async move { serve(&hub, stream).await });
                }
            }
        }
    }
}

async fn obey(life: &mut Option<Life>, command: Command) {
    let (done, answer) = match command {
        Command::Serve(hub, done) => {
            let fenced = hub.fence().await;
            if fenced.is_ok() {
                *life = Some(Life {
                    hub,
                    connections: JoinSet::new(),
                });
            }
            (done, fenced)
        }
        Command::Stop(done) => {
            if let Some(mut ending) = life.take() {
                ending.connections.shutdown().await;
            }
            (done, Ok(()))
        }
    };
    if done.send(answer).is_err() {
        tracing::debug!("nobody waits for the Redis port");
    }
}

//! The Data port: the address where the program finds its database.

use std::io;
use std::net::TcpListener as StdListener;
use std::sync::Arc;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::thread::{Builder, JoinHandle};

use lenticel_core::PlotError;
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinSet;

use crate::hub::{Committed, Hub};
use crate::program::serve;
use crate::sql::Sequences;

enum Command {
    /// Accept connections for a new owner of the Plot.
    Serve(Box<Hub>, SyncSender<()>),
    /// Close all connections, and lose what an open turn wrote.
    Stop(SyncSender<()>),
    OpenTurn(SyncSender<()>),
    /// Asks where the turn found the sequences, if it has run a statement.
    Sequences(SyncSender<Option<Sequences>>),
    Commit(String, SyncSender<io::Result<Committed>>),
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
            .name("lenticel-data-port".to_owned())
            .spawn(move || runtime.block_on(run(&listener, queue)))
            .map_err(failed)?;
        Ok(Self {
            commands: Some(commands),
            thread: Some(thread),
        })
    }

    pub(crate) fn serve(&self, hub: Hub) -> Result<(), PlotError> {
        self.ask(|done| Command::Serve(Box::new(hub), done))
    }

    pub(crate) fn stop(&self) -> Result<(), PlotError> {
        self.ask(Command::Stop)
    }

    /// Statements that arrive after this returns belong to the turn.
    pub(crate) fn open_turn(&self) -> Result<(), PlotError> {
        self.ask(Command::OpenTurn)
    }

    /// Where the turn found the sequences. The ones it used have to be in the journal before a
    /// request is sent, because that can contain numbers from them.
    pub(crate) fn sequences(&self) -> Result<Option<Sequences>, PlotError> {
        self.ask(Command::Sequences)
    }

    /// Closes the turn: commits its writes together with `movement`.
    pub(crate) fn commit(&self, movement: String) -> Result<Committed, PlotError> {
        self.ask(|done| Command::Commit(movement, done))?
            .map_err(|error| PlotError::Backend(error.to_string()))
    }

    fn ask<T>(&self, command: impl FnOnce(SyncSender<T>) -> Command) -> Result<T, PlotError> {
        let gone = || PlotError::Backend("the Data port ended".to_owned());
        let (answer, wait) = sync_channel(1);
        self.commands
            .as_ref()
            .ok_or_else(gone)?
            .send(command(answer))
            .map_err(|_| gone())?;
        wait.recv().map_err(|_| gone())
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
    let mut number = 0_i32;
    loop {
        tokio::select! {
            command = queue.recv() => match command {
                Some(command) => obey(&mut life, command).await,
                None => return,
            },
            accepted = listener.accept() => {
                if let (Ok((stream, _)), Some(living)) = (accepted, &mut life) {
                    number = number.wrapping_add(1);
                    living.connect(stream, number);
                }
            }
        }
    }
}

async fn obey(life: &mut Option<Life>, command: Command) {
    match command {
        Command::Serve(hub, done) => {
            *life = Some(Life {
                hub: Arc::from(hub),
                connections: JoinSet::new(),
            });
            tell(&done, ());
        }
        Command::Stop(done) => {
            if let Some(mut ending) = life.take() {
                ending.connections.shutdown().await;
            }
            tell(&done, ());
        }
        Command::OpenTurn(done) => {
            if let Some(living) = life {
                living.hub.open_turn();
            }
            tell(&done, ());
        }
        Command::Sequences(done) => {
            let found = life.as_ref().and_then(|living| living.hub.sequences());
            tell(&done, found);
        }
        Command::Commit(movement, done) => {
            let committed = match life {
                Some(living) => living.hub.commit(&movement).await,
                None => Ok(Committed::Nothing),
            };
            tell(&done, committed);
        }
    }
}

/// Answers a command, unless its sender is gone.
fn tell<T>(done: &SyncSender<T>, answer: T) {
    if done.send(answer).is_err() {
        tracing::debug!("nobody waits for the Data port");
    }
}

impl Life {
    fn connect(&mut self, stream: TcpStream, number: i32) {
        while self.connections.try_join_next().is_some() {}
        let hub = Arc::clone(&self.hub);
        let _handle = self
            .connections
            .spawn(async move { serve(&hub, stream, number).await });
    }
}

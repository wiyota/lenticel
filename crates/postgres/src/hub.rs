//! The one session with the server that all connections of the program share.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use lenticel_core::Generation;
use tokio::sync::{Mutex as AsyncMutex, MutexGuard};
use tokio::time::timeout;

use crate::backend::Backend;
use crate::dial::{Key, Server, field, refused};
use crate::frame::Frame;
use crate::sql::{Plot, Sequences, UNFENCED};
use crate::translate::{Mode, Point};

const BEGIN: &str = "BEGIN ISOLATION LEVEL READ COMMITTED READ WRITE";

/// Reading all sequences fails if one is dropped at that moment, so it is tried again this often.
const TRIES: usize = 3;

/// How long to wait for another connection of the program to end its transaction.
const PATIENCE: Duration = Duration::from_secs(10);

/// Field of an `ErrorResponse` with the `SQLSTATE`.
const CODE_FIELD: u8 = b'C';

/// Whether the statements of the program belong to a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Turn {
    Closed,
    Open,
}

/// Where the shared session is while no connection uses it.
enum Session {
    /// Outside of any transaction; `None` until a connection needs it.
    Free(Option<Backend>),
    /// In the transaction of the open turn.
    InTurn(Backend, Point, Sequences),
    /// Lost with the writes of the open turn, or in use.
    Lost,
}

/// What became of the writes of a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Committed {
    /// Together with the new position.
    Together,
    /// There were none, so the position is still to be written.
    Nothing,
    /// Undone, because another generation owns the Plot.
    Unfenced,
}

/// Data port of one generation.
pub(crate) struct Hub {
    server: Server,
    plot: Plot,
    generation: Generation,
    session: AsyncMutex<Session>,
    turn: Mutex<Turn>,
    /// Where the open turn found the sequences, once it has run a statement.
    sequences: Mutex<Option<Sequences>>,
    /// What the server told about itself, for the start of each connection.
    parameters: Mutex<BTreeMap<Bytes, Frame>>,
    /// The program's connection that uses the session, and the session's own key.
    active: Mutex<Option<(Key, Key)>>,
}

/// Exclusive use of the shared session.
///
/// Dropping it without [`Use::end`] closes the session, with the writes of the turn.
pub(crate) struct Use<'hub> {
    hub: &'hub Hub,
    slot: MutexGuard<'hub, Session>,
    backend: Backend,
    mode: Mode,
    /// Of the open turn.
    sequences: Option<Sequences>,
}

impl Hub {
    pub(crate) fn new(server: Server, plot: Plot, generation: Generation) -> Self {
        Self {
            server,
            plot,
            generation,
            session: AsyncMutex::new(Session::Free(None)),
            turn: Mutex::new(Turn::Closed),
            sequences: Mutex::new(None),
            parameters: Mutex::new(BTreeMap::new()),
            active: Mutex::new(None),
        }
    }

    /// Statements that start from now on belong to a turn.
    pub(crate) fn open_turn(&self) {
        *self.turn.lock().unwrap_or_else(PoisonError::into_inner) = Turn::Open;
    }

    /// Waits for the session, and opens it with `asked` if there is none.
    pub(crate) async fn enter(
        &self,
        program: Key,
        asked: &[(String, String)],
    ) -> io::Result<Use<'_>> {
        let mut slot = self.wait().await?;
        let turn = *self.turn.lock().unwrap_or_else(PoisonError::into_inner);
        let (backend, mode, sequences) = match std::mem::replace(&mut *slot, Session::Lost) {
            Session::Free(backend) => {
                *slot = Session::Free(None);
                let backend = match backend {
                    Some(backend) => backend,
                    None => self.open(asked).await?,
                };
                match turn {
                    Turn::Closed => (backend, Mode::Direct, None),
                    Turn::Open => {
                        *slot = Session::Lost;
                        let (backend, sequences) = self.begin(backend).await?;
                        (backend, Mode::Turn(Point::Released), Some(sequences))
                    }
                }
            }
            Session::InTurn(backend, point, sequences) => {
                (backend, Mode::Turn(point), Some(sequences))
            }
            Session::Lost => return Err(io::Error::other("the writes of this turn were lost")),
        };
        self.set_active(Some((program, backend.key())));
        Ok(Use {
            hub: self,
            slot,
            backend,
            mode,
            sequences,
        })
    }

    /// Where the open turn found the sequences, if it has run a statement.
    pub(crate) fn sequences(&self) -> Option<Sequences> {
        self.sequences
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// What the server told about itself, if the session was open before.
    pub(crate) fn parameters(&self) -> Vec<Frame> {
        self.parameters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
            .cloned()
            .collect()
    }

    /// Remembers a `ParameterStatus` message.
    pub(crate) fn learn(&self, parameter: &Frame) -> io::Result<()> {
        let (name, _) = parameter.first_text()?;
        let _former = self
            .parameters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name, parameter.clone());
        Ok(())
    }

    /// Passes a cancel request on if it names the connection that uses the session.
    pub(crate) async fn cancel(&self, program: Key) -> io::Result<()> {
        let active = *self.active.lock().unwrap_or_else(PoisonError::into_inner);
        match active {
            Some((running, own)) if running == program => self.server.cancel(own).await,
            Some(_) | None => Ok(()),
        }
    }

    /// Commits what the open turn wrote, together with `movement`, and closes the turn.
    pub(crate) async fn commit(&self, movement: &str) -> io::Result<Committed> {
        let mut slot = self.wait().await?;
        let held = std::mem::replace(&mut *slot, Session::Lost);
        let (backend, committed) = match held {
            Session::Free(backend) => {
                *slot = Session::Free(backend);
                self.close_turn();
                drop(slot);
                return Ok(Committed::Nothing);
            }
            Session::Lost => return Err(io::Error::other("the writes of this turn were lost")),
            Session::InTurn(mut backend, point, sequences) => {
                let sql = format!("{};{movement}", sequences.settle());
                let committed = commit(&mut backend, point, &sql).await?;
                if committed == Committed::Unfenced {
                    let _undone = backend.run("ROLLBACK").await?;
                }
                (backend, committed)
            }
        };
        *slot = Session::Free(Some(backend));
        self.close_turn();
        drop(slot);
        Ok(committed)
    }

    /// Starts the transaction of a turn, with the sequences where its first attempt found them.
    async fn begin(&self, mut backend: Backend) -> io::Result<(Backend, Sequences)> {
        let sql = format!("{BEGIN};{}", self.plot.rewind_sequences());
        let mut tries = 0..TRIES;
        loop {
            let error = match backend.run(&sql).await? {
                Ok(ran) => {
                    let found = Sequences::new(ran.into_value().unwrap_or_default());
                    self.set_sequences(Some(found.clone()));
                    return Ok((backend, found));
                }
                Err(error) => error,
            };
            let _undone = backend.run("ROLLBACK").await?;
            if tries.next().is_none() {
                return Err(refused(&error));
            }
        }
    }

    fn set_sequences(&self, found: Option<Sequences>) {
        *self
            .sequences
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = found;
    }

    fn close_turn(&self) {
        self.set_sequences(None);
        *self.turn.lock().unwrap_or_else(PoisonError::into_inner) = Turn::Closed;
    }

    async fn wait(&self) -> io::Result<MutexGuard<'_, Session>> {
        timeout(PATIENCE, self.session.lock()).await.map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "another connection of the program keeps its transaction open",
            )
        })
    }

    fn set_active(&self, active: Option<(Key, Key)>) {
        *self.active.lock().unwrap_or_else(PoisonError::into_inner) = active;
    }

    /// Opens the session, and registers it so that the next owner of the Plot can end it.
    async fn open(&self, asked: &[(String, String)]) -> io::Result<Backend> {
        let (mut backend, parameters) = self.server.dial(asked).await?;
        for parameter in &parameters {
            self.learn(parameter)?;
        }
        match backend.run(&self.plot.register(self.generation)).await? {
            Ok(ran) if ran.tag() == "UPDATE 1" => Ok(backend),
            Ok(_) => Err(io::Error::other("another generation owns the Plot")),
            Err(error) => Err(refused(&error)),
        }
    }
}

impl Use<'_> {
    pub(crate) const fn backend(&mut self) -> &mut Backend {
        &mut self.backend
    }

    pub(crate) const fn mode(&self) -> Mode {
        self.mode
    }

    /// Hands the session back without having sent anything.
    pub(crate) fn leave_unused(self) {
        let point = match self.mode {
            Mode::Direct => Point::Released,
            Mode::Turn(point) => point,
        };
        self.end(point);
    }

    /// Hands the session back, with the savepoint as `point` says if a turn is open.
    pub(crate) fn end(mut self, point: Point) {
        self.hub.set_active(None);
        *self.slot = match self.sequences {
            None => Session::Free(Some(self.backend)),
            Some(sequences) => Session::InTurn(self.backend, point, sequences),
        };
    }
}

async fn commit(backend: &mut Backend, point: Point, movement: &str) -> io::Result<Committed> {
    let tidy = point.tidy().map(|undo| format!("{undo};"));
    let sql = format!("{}{movement};COMMIT", tidy.unwrap_or_default());
    match backend.run(&sql).await? {
        Ok(ran) if ran.tag() == "COMMIT" => Ok(Committed::Together),
        Ok(_) => Err(io::Error::other("the server undid the turn")),
        Err(error) if field(&error, CODE_FIELD).as_deref() == Some(UNFENCED) => {
            Ok(Committed::Unfenced)
        }
        Err(error) => Err(refused(&error)),
    }
}

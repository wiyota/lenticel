//! A database session on a thread of its own.
//!
//! [`PlotStore`](lenticel_core::PlotStore) calls block, and the runner makes them from an async
//! task, where the blocking `PostgreSQL` client must not run.

use std::sync::mpsc::{Receiver, Sender, channel, sync_channel};
use std::thread::{Builder, JoinHandle};

use lenticel_core::PlotError;

use crate::session::Session;

type Job = Box<dyn FnOnce(&mut Session) + Send>;

/// Handle to the thread; dropping it closes the session and waits for the thread.
#[derive(Debug)]
pub(crate) struct Link {
    jobs: Option<Sender<Job>>,
    thread: Option<JoinHandle<()>>,
}

impl Link {
    /// Starts the thread, which opens its session with `open`, and returns what `open` found.
    pub(crate) fn start<T: Send + 'static>(
        open: impl FnOnce() -> Result<(Session, T), PlotError> + Send + 'static,
    ) -> Result<(Self, T), PlotError> {
        let (jobs, queue) = channel();
        let (opened, wait) = sync_channel(1);
        let thread = Builder::new()
            .name("lenticel-postgres".to_owned())
            .spawn(move || match open() {
                Ok((session, found)) => {
                    if opened.send(Ok(found)).is_ok() {
                        serve(session, &queue);
                    }
                }
                Err(error) => drop(opened.send(Err(error))),
            })
            .map_err(|error| PlotError::Backend(error.to_string()))?;
        let link = Self {
            jobs: Some(jobs),
            thread: Some(thread),
        };
        let found = wait.recv().map_err(|_| gone())??;
        Ok((link, found))
    }

    /// Runs `job` on the session and waits for its answer.
    pub(crate) fn call<T: Send + 'static>(
        &self,
        job: impl FnOnce(&mut Session) -> Result<T, PlotError> + Send + 'static,
    ) -> Result<T, PlotError> {
        let (answer, wait) = sync_channel(1);
        self.jobs
            .as_ref()
            .ok_or_else(gone)?
            .send(Box::new(move |session| drop(answer.send(job(session)))))
            .map_err(|_| gone())?;
        wait.recv().map_err(|_| gone())?
    }
}

impl Drop for Link {
    fn drop(&mut self) {
        drop(self.jobs.take());
        if let Some(thread) = self.thread.take() {
            // The thread's panic was already reported by the panic hook.
            drop(thread.join());
        }
    }
}

fn serve(mut session: Session, queue: &Receiver<Job>) {
    for job in queue {
        job(&mut session);
    }
}

fn gone() -> PlotError {
    PlotError::Backend("the database thread ended".to_owned())
}

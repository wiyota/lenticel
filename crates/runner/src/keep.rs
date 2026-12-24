//! Runs a worker on one of several machines at a time.

use std::pin::pin;
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, channel};
use std::time::Duration;

use lenticel_core::{Held, Holder, Lease, PlotStore};
use tokio::sync::watch;
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::{Instant, sleep, sleep_until};

use crate::path::{self, Path};
use crate::worker::{Stopped, Worker, run_until};

/// How often the lease is asked for within its term, so that one lost answer does not cost it.
const ASKED_PER_TERM: u32 = 3;

/// Runs `worker` as [`run`](crate::run) does whenever this runner holds `lease`, until something needs an
/// operator or `asked` is over.
///
/// Call it on every machine that may run the worker. One of them starts the program;
/// the others wait. When that one dies, another starts the program at most a
/// term and a third later. A runner that finds that it lost the lease, or that could not renew it
/// for a `term`, kills its program and waits as the others do. If a runner without the lease claims
/// the Plot, the one that has it claims it back.
///
/// A runner asks for the lease only while its machine reaches the platform. If the machine of the one
/// that has it no longer does, it offers the lease: it frees it for a moment and takes it back
/// unless another took it. So the program goes on where it is while no machine reaches it.
///
/// Calls to `store` block the task, and those to `lease` a thread of their own. When `asked`
/// is over, such as when the machine shuts down, the lease is free before this returns. When
/// this is cancelled, the program is killed at once, and the lease freed soon after.
pub async fn keep(
    store: &mut impl PlotStore,
    worker: &Worker,
    lease: impl Lease + Send + 'static,
    term: Duration,
    asked: impl Future<Output = ()>,
) -> Stopped {
    let services = match worker.needed() {
        Ok(services) => services,
        Err(stopped) => return stopped,
    };
    if let Err(stopped) = worker.listen() {
        return stopped;
    }
    let (told, path) = watch::channel(Path::Doubtful);
    tokio::select! {
        stopped = hold(store, worker, Tenure::start(lease, term, path), term, asked) => stopped,
        never = path::watch(&services, term, &told) => match never {},
    }
}

/// Runs `worker` whenever `tenure` lasts.
async fn hold(
    store: &mut impl PlotStore,
    worker: &Worker,
    mut tenure: Tenure,
    term: Duration,
    asked: impl Future<Output = ()>,
) -> Stopped {
    let mut asked = pin!(asked);
    let stopped = loop {
        let has_begun = tokio::select! {
            has_begun = tenure.begun() => has_begun,
            () = &mut asked => break Stopped::Asked,
        };
        if !has_begun {
            break Stopped::Unusable("the thread that renews the lease ended".to_owned());
        }
        tracing::info!("this runner holds the lease");
        let stopped = tokio::select! {
            stopped = run_until(store, worker, &mut asked) => stopped,
            () = tenure.ended() => {
                tracing::warn!("this runner lost the lease");
                continue;
            }
        };
        match stopped {
            // The store may be back soon.
            Stopped::Plot(error) => {
                tracing::warn!(%error, "cannot claim the Plot");
                tokio::select! {
                    () = sleep(pause(term)) => {}
                    () = &mut asked => break Stopped::Asked,
                }
            }
            // Either its writes were refused before it saw that the lease was gone, or it has the
            // lease and a claim came through late, of a runner that had it before.
            Stopped::Superseded => {
                if tenure.is_current() {
                    tracing::warn!("another runner claimed the Plot without the lease");
                }
                tokio::select! {
                    () = sleep(pause(term)) => {}
                    () = &mut asked => break Stopped::Asked,
                }
            }
            other @ (Stopped::Asked
            | Stopped::Refused(_)
            | Stopped::Quarantined(_)
            | Stopped::Ambiguous(_)
            | Stopped::Unusable(_)) => break other,
        }
    };
    tenure.finish().await;
    stopped
}

fn pause(term: Duration) -> Duration {
    term.checked_div(ASKED_PER_TERM).unwrap_or(term)
}

/// How long the lease is free when it is offered: longer than the others wait before they ask again.
fn offer(term: Duration) -> Duration {
    term.checked_div(2).unwrap_or(term)
}

/// Asks for `lease` again and again until the sender of `stopped` is dropped, then frees it.
fn renew(
    lease: &mut impl Lease,
    term: Duration,
    told: &watch::Sender<Option<Instant>>,
    path: &watch::Receiver<Path>,
    stopped: &Receiver<()>,
) {
    let holder = Holder::random();
    loop {
        let has_lease = told.borrow().is_some_and(|end| end > Instant::now());
        let path = *path.borrow();
        if !has_lease && path != Path::Open {
            if stopped.recv_timeout(pause(term)) != Err(RecvTimeoutError::Timeout) {
                break;
            }
            continue;
        }
        if has_lease && path == Path::Cut {
            tracing::warn!("no way to the platform: offering the lease");
            // The program goes on meanwhile. Whoever takes the lease claims the Plot, which
            // stops this one if it still writes.
            let _former = told.send_replace(Instant::now().checked_add(term));
            if let Err(error) = lease.release(holder) {
                tracing::warn!(%error, "cannot offer the lease");
            }
            if stopped.recv_timeout(offer(term)) != Err(RecvTimeoutError::Timeout) {
                break;
            }
        }
        // The store counts the term from later on, so this ends first.
        let end = Instant::now().checked_add(term);
        match lease.hold(holder, term) {
            Ok(Held::ByCaller) => drop(told.send_replace(end)),
            Ok(Held::ByAnother | _) => drop(told.send_replace(None)),
            Err(error) => tracing::warn!(%error, "cannot ask for the lease"),
        }
        if stopped.recv_timeout(pause(term)) != Err(RecvTimeoutError::Timeout) {
            break;
        }
    }
    if let Err(error) = lease.release(holder) {
        tracing::warn!(%error, "the lease ends with its term");
    }
}

/// A lease that a thread of its own asks for until this is dropped.
#[derive(Debug)]
struct Tenure {
    /// When the lease ends unless it is renewed, if this runner has it.
    until: watch::Receiver<Option<Instant>>,
    /// Nothing is sent: the thread ends when this is dropped.
    stop: Sender<()>,
    renewal: JoinHandle<()>,
}

impl Tenure {
    fn start(
        mut lease: impl Lease + Send + 'static,
        term: Duration,
        path: watch::Receiver<Path>,
    ) -> Self {
        let (told, until) = watch::channel(None);
        let (stop, stopped) = channel();
        let renewal = spawn_blocking(move || renew(&mut lease, term, &told, &path, &stopped));
        Self {
            until,
            stop,
            renewal,
        }
    }

    fn is_current(&self) -> bool {
        self.until.borrow().is_some_and(|end| end > Instant::now())
    }

    /// Waits until this runner has the lease: whether it ever will.
    async fn begun(&mut self) -> bool {
        self.until
            .wait_for(|until| until.is_some_and(|end| end > Instant::now()))
            .await
            .is_ok()
    }

    /// Waits until this runner no longer has the lease.
    async fn ended(&mut self) {
        loop {
            let until = *self.until.borrow_and_update();
            let Some(end) = until.filter(|end| *end > Instant::now()) else {
                return;
            };
            tokio::select! {
                () = sleep_until(end) => {}
                changed = self.until.changed() => if changed.is_err() {
                    return;
                },
            }
        }
    }

    /// Frees the lease, and waits until that is done.
    async fn finish(self) {
        drop(self.stop);
        if let Err(error) = self.renewal.await {
            tracing::error!(%error, "the thread that renews the lease failed");
        }
    }
}

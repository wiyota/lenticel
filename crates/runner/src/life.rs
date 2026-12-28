//! One run of the program, under one generation.

use std::convert::Infallible;
use std::net::SocketAddr;

use lenticel_core::{
    CursorAdvance, Draft, Generation, InputPos, Job, JobEnd, PlotError, PlotSnapshot, PlotStore,
    Reception, TurnCommit, TurnId,
};
use lenticel_http::{Destinations, EffectPort, JobReply, PortEvent};
use tokio::net::TcpListener;

use crate::control::{Control, Report};
use crate::death::{Deadline, Death};
use crate::front::{Front, Hands, Knock};
use crate::guest::Guest;
use crate::inbox::{Event, Inbox};
use crate::line::{Happening, Line, Source, Write};
use crate::task::{Kind, Order, Task};
use crate::worker::{FailedEvent, Requests, Stopped, Worker};

/// The turn that is open.
#[derive(Debug)]
struct Running {
    turn: TurnId,
    task: Task,
    /// How the task ends if it is a job.
    end: JobEnd,
    /// The program is idle, but the runner still sends one of its requests.
    is_waiting_for_requests: Draining,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Draining {
    No,
    Yes,
}

/// The connections of one run.
#[derive(Debug)]
struct Ports<L> {
    line: L,
    effects: EffectPort,
    control: Control,
    /// If the program takes jobs.
    front: Option<Front>,
}

impl<L: Line> Ports<L> {
    /// Gives the program the task of `turn`.
    fn deliver(&mut self, turn: u64, task: &Task) {
        match (task, &mut self.front) {
            (Task::Event(event), _) => self.line.deliver(turn, event),
            (Task::Job(job), Some(front)) => front.hand(job.clone()),
            (Task::Job(_), None) => tracing::error!(turn, "a job without a server"),
        }
    }
}

/// What a run waits for.
enum Input {
    Gone,
    Overdue,
    Line(Happening),
    Request(Option<PortEvent>),
    Report(Report),
    Front(Knock),
}

/// One run of the program.
#[derive(Debug)]
pub(crate) struct Life<'a> {
    worker: &'a Worker,
    generation: Generation,
    position: InputPos,
    inbox: Inbox,
    order: Order,
    running: Option<Running>,
    deadline: Deadline,
}

/// Runs the program from `snapshot` until it has to die, and returns the position it reached.
pub(crate) async fn live(
    worker: &Worker,
    snapshot: &PlotSnapshot,
    store: &mut impl PlotStore,
    source: &mut impl Source,
    asked: &mut (impl Future<Output = ()> + Unpin),
) -> (InputPos, Death) {
    let inbox = match Inbox::new(snapshot) {
        Ok(inbox) => inbox,
        Err(stopped) => return (snapshot.input_pos(), stopped.into()),
    };
    let mut life = Life {
        worker,
        generation: snapshot.generation(),
        position: snapshot.input_pos(),
        inbox,
        order: Order::of(snapshot),
        running: None,
        deadline: Deadline::start(),
    };
    let death = match life.run(snapshot, store, source, asked).await {
        Ok(never) => match never {},
        Err(death) => death,
    };
    (life.position, death)
}

impl Life<'_> {
    async fn run(
        &mut self,
        snapshot: &PlotSnapshot,
        store: &mut impl PlotStore,
        source: &mut impl Source,
        asked: &mut (impl Future<Output = ()> + Unpin),
    ) -> Result<Infallible, Death> {
        let line = source.open(snapshot).await?;
        let effects = TcpListener::bind("127.0.0.1:0").await?;
        let control = Control::listen().await?;
        let destinations = self.worker.destinations()?;
        let (front, reserved) = self.worker.front().await?.unzip();
        if front.is_none() && self.order == Order::Unfinished(Kind::Job) {
            let why = "the Plot has an unfinished job, which this worker does not take";
            return Err(Stopped::Unusable(why.to_owned()).into());
        }
        let port = front.as_ref().map(|front| front.port().to_string());
        let mut settings = vec![
            (
                "LENTICEL_EVENTS",
                line.route().unwrap_or_default().to_owned(),
            ),
            (
                "LENTICEL_ROUTES",
                routes(&destinations, effects.local_addr()?),
            ),
            (
                "LENTICEL_POLLS",
                destinations.polls().collect::<Vec<_>>().join(","),
            ),
            ("LENTICEL_CONTROL", control.address().to_string()),
        ];
        if let Some(port) = port {
            settings.extend([("PORT", port.clone()), ("LENTICEL_SERVES", port)]);
        }
        drop(reserved);
        let mut guest = self.worker.start(settings)?;
        let mut ports = Ports {
            line,
            effects: EffectPort::new(self.generation, effects, destinations)?,
            control,
            front,
        };
        let death = tokio::select! {
            death = self.serve(&mut ports, &mut guest, store) => death,
            () = asked => Err(Death::Final(Stopped::Asked)),
        };
        guest.kill().await;
        if matches!(death, Err(Death::Restart(_) | Death::Final(Stopped::Asked))) {
            ports.effects.settle(store).await?;
        }
        death
    }

    async fn serve(
        &mut self,
        ports: &mut Ports<impl Line>,
        guest: &mut Guest,
        store: &mut impl PlotStore,
    ) -> Result<Infallible, Death> {
        loop {
            if self.running.is_none() {
                ports.line.between_turns().await?;
            }
            self.open_turn(ports, store).await?;
            let room = self.inbox.room();
            let hands = if self.running.is_some() {
                Hands::Full
            } else {
                Hands::Free
            };
            let input = tokio::select! {
                () = guest.ended() => Input::Gone,
                () = self.deadline.passed() => Input::Overdue,
                happening = ports.line.next(room) => Input::Line(happening?),
                request = ports.effects.next() => Input::Request(request),
                report = ports.control.next() => Input::Report(report?),
                Some(knock) = knock(ports.front.as_mut(), hands) => Input::Front(knock?),
            };
            self.react(input, ports, store).await?;
        }
    }

    async fn react(
        &mut self,
        input: Input,
        ports: &mut Ports<impl Line>,
        store: &mut impl PlotStore,
    ) -> Result<(), Death> {
        match input {
            Input::Gone => Err(Death::restart("the program ended")),
            Input::Overdue if ports.effects.is_holding() => Err(Death::restart(
                "the program did not repeat a request of an earlier attempt",
            )),
            Input::Overdue => Err(Death::restart("the program did not answer in time")),
            Input::Line(happening) => self.happened(happening, ports, store).await,
            Input::Request(None) => Err(Death::restart("the effect port stopped")),
            Input::Request(Some(request)) => {
                if let Some(poll) = ports.effects.handle(store, request)? {
                    // It says nothing about how the turn goes on.
                    let happening = ports.line.polled(poll);
                    return self.happened(happening, ports, store).await;
                }
                self.extend_turn(&ports.effects);
                self.wait_again(ports).await
            }
            Input::Report(report) => self.report(report, ports, store),
            Input::Front(Knock::Changed) => Ok(()),
            Input::Front(Knock::Replied(reply)) => self.replied(&reply, ports).await,
        }
    }

    async fn happened(
        &mut self,
        happening: Happening,
        ports: &mut Ports<impl Line>,
        store: &mut impl PlotStore,
    ) -> Result<(), Death> {
        match happening {
            Happening::Connecting => {
                store.verify_generation(self.generation)?;
                ports.line.connect()
            }
            Happening::Write(write) => {
                let reception = self.keep(&write, store)?;
                ports.line.written(write, reception)
            }
            Happening::Reached(turn) => {
                if self.has_event() {
                    ports.control.wait(turn).await?;
                }
                Ok(())
            }
            // The program may reconnect between turns.
            Happening::Interrupted if self.has_event() => Err(Death::restart(
                "the program lost its connection during a turn",
            )),
            Happening::Interrupted | Happening::Changed => Ok(()),
        }
    }

    /// Whether the open turn is about an event of the service.
    fn has_event(&self) -> bool {
        let running = self.running.as_ref();
        running.is_some_and(|running| running.task.kind() == Kind::Event)
    }

    /// Keeps what the service sent before the service may forget it, also while a turn is open.
    fn keep(&mut self, write: &Write, store: &mut impl PlotStore) -> Result<Reception, Death> {
        match write {
            Write::Session(bootstrap) => {
                store.save_session_bootstrap(self.generation, bootstrap)?;
                Ok(Reception::New)
            }
            Write::Arrival(arrival) => {
                let reception = store.receive(self.generation, arrival)?;
                if let (Reception::New, Some(event)) = (reception, arrival.event()) {
                    self.inbox.add(Event::try_from(event)?);
                }
                Ok(reception)
            }
        }
    }

    /// Opens a turn for the next event or job if the program is ready for it.
    ///
    /// Those that failed too often are given up on the way.
    async fn open_turn(
        &mut self,
        ports: &mut Ports<impl Line>,
        store: &mut impl PlotStore,
    ) -> Result<(), Death> {
        while ports.control.is_connected() && self.running.is_none() {
            let Some(task) = self.next_task(ports, store)? else {
                break;
            };
            self.begin(task, ports, store).await?;
        }
        Ok(())
    }

    fn next_task(
        &mut self,
        ports: &mut Ports<impl Line>,
        store: &mut impl PlotStore,
    ) -> Result<Option<Task>, Death> {
        for kind in self.order.kinds() {
            let task = match kind {
                Kind::Event => {
                    let event = self.inbox.next();
                    let event = event.filter(|event| ports.line.is_ready(event));
                    event.cloned().map(Task::Event)
                }
                Kind::Job => self.next_job(ports.front.as_mut(), store)?.map(Task::Job),
            };
            if task.is_some() {
                return Ok(task);
            }
        }
        Ok(None)
    }

    fn next_job(
        &mut self,
        front: Option<&mut Front>,
        store: &mut impl PlotStore,
    ) -> Result<Option<Job>, Death> {
        let Some(front) = front.filter(|front| front.is_looking()) else {
            return Ok(None);
        };
        let job = store.next_job(self.generation)?;
        if job.is_none() {
            front.found_none();
            // One that an earlier program did not finish was withdrawn.
            self.order = Order::First(Kind::Event);
        }
        Ok(job)
    }

    async fn begin(
        &mut self,
        task: Task,
        ports: &mut Ports<impl Line>,
        store: &mut impl PlotStore,
    ) -> Result<(), Death> {
        let generation = self.generation;
        let opened = match store.open_turn(generation, self.position, task.trigger()) {
            // It was withdrawn just now.
            Err(PlotError::JobGone { .. }) => return Ok(()),
            opened => opened?,
        };
        let turn = opened.turn();
        let bytes = task.bytes();
        let effects = self.worker.effects(generation, &opened, &bytes);
        let Some(effects) = effects else {
            return self.give_up(turn, &task, store);
        };
        ports.effects.begin(effects);
        tracing::debug!(%turn, attempt = opened.attempts(), "turn opened");
        ports.control.begin(turn, self.worker.seed(&bytes)).await?;
        self.running = Some(Running {
            turn,
            task,
            end: JobEnd::GivenUp,
            is_waiting_for_requests: Draining::No,
        });
        self.extend_turn(&ports.effects);
        Ok(())
    }

    /// Ends the turn of a task that failed as often as it may.
    fn give_up(
        &mut self,
        turn: TurnId,
        task: &Task,
        store: &mut impl PlotStore,
    ) -> Result<(), Death> {
        // Whoever left a job learns how it ended, so it needs no operator.
        if task.kind() == Kind::Event && self.worker.failed_event() == FailedEvent::Stop {
            return Err(Death::Final(Stopped::Quarantined(turn)));
        }
        let next = InputPos::new(turn.get());
        let step = CursorAdvance::try_new(self.position, next)?;
        let origin = task.origin(&JobEnd::GivenUp);
        store.skip_poison_turn(self.generation, turn, step, origin)?;
        self.finished(next, task.kind());
        tracing::error!(%turn, kind = ?task.kind(), "gave up what failed too often");
        Ok(())
    }

    /// The turn of work of `kind` ended at `position`.
    fn finished(&mut self, position: InputPos, kind: Kind) {
        self.position = position;
        self.order = Order::after(kind);
        if kind == Kind::Event {
            self.inbox.finished();
        }
    }

    fn extend_turn(&mut self, effects: &EffectPort) {
        if self.running.is_some() {
            let requests = if effects.is_holding() {
                Requests::Held
            } else {
                Requests::Going
            };
            self.deadline = Deadline::after(self.worker.longest_silence(requests));
        }
    }

    fn report(
        &mut self,
        report: Report,
        ports: &mut Ports<impl Line>,
        store: &mut impl PlotStore,
    ) -> Result<(), Death> {
        let Some(running) = &mut self.running else {
            // The program owes its hook only once.
            self.deadline = Deadline::NONE;
            return Ok(());
        };
        match report {
            Report::Begun(turn) if turn == running.turn.get() => {
                ports.deliver(turn, &running.task);
                Ok(())
            }
            Report::Idle(turn) if turn == running.turn.get() => {
                if ports.effects.is_sending() {
                    running.is_waiting_for_requests = Draining::Yes;
                    return Ok(());
                }
                self.commit(ports, store)
            }
            Report::Connected | Report::Begun(_) | Report::Idle(_) => Ok(()),
        }
    }

    /// The program replied to the job of the open turn, but may still work on it.
    async fn replied(
        &mut self,
        reply: &JobReply,
        ports: &mut Ports<impl Line>,
    ) -> Result<(), Death> {
        if let Some(running) = &mut self.running {
            running.end = JobEnd::Reply(reply.encode());
            ports.control.wait(running.turn.get()).await?;
        }
        self.extend_turn(&ports.effects);
        Ok(())
    }

    /// Asks the program again once its last request has an answer to work on.
    async fn wait_again(&mut self, ports: &mut Ports<impl Line>) -> Result<(), Death> {
        if let Some(running) = &mut self.running
            && running.is_waiting_for_requests == Draining::Yes
            && !ports.effects.is_sending()
        {
            running.is_waiting_for_requests = Draining::No;
            ports.control.wait(running.turn.get()).await?;
        }
        Ok(())
    }

    fn commit(
        &mut self,
        ports: &mut Ports<impl Line>,
        store: &mut impl PlotStore,
    ) -> Result<(), Death> {
        let Some(running) = self.running.take() else {
            return Ok(());
        };
        let consumed = ports.effects.end()?;
        let next = InputPos::new(running.turn.get());
        let step = CursorAdvance::try_new(self.position, next)?;
        let origin = running.task.origin(&running.end);
        let draft = Draft::new();
        let generation = self.generation;
        let commit = TurnCommit::new(generation, running.turn, step, origin, &draft);
        store.commit_turn(&commit.with_consumed(&consumed))?;
        self.finished(next, running.task.kind());
        tracing::debug!(turn = %running.turn, requests = consumed.len(), "turn committed");
        self.deadline = Deadline::NONE;
        Ok(())
    }
}

/// Waits for `front`, if there is one.
async fn knock(front: Option<&mut Front>, hands: Hands) -> Option<Result<Knock, Death>> {
    Some(front?.next(hands).await)
}

/// The setting that sends requests for each destination to `port`.
fn routes(destinations: &Destinations, port: SocketAddr) -> String {
    let routes: Vec<_> = destinations
        .hosts()
        .map(|host| format!("{host}={port}"))
        .collect();
    routes.join(",")
}

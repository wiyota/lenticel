//! One run of the program, under one generation.

use std::convert::Infallible;
use std::net::SocketAddr;

use lenticel_core::{
    CursorAdvance, Draft, Generation, InputPos, PlotSnapshot, PlotStore, Reception, TurnCommit,
    TurnId, TurnOrigin, TurnTrigger,
};
use lenticel_http::{Destinations, EffectPort, PortEvent};
use tokio::net::TcpListener;

use crate::control::{Control, Report};
use crate::death::{Deadline, Death};
use crate::guest::Guest;
use crate::inbox::{Event, Inbox};
use crate::line::{Happening, Line, Source, Write};
use crate::worker::{FailedEvent, Requests, Stopped, Worker};

/// The turn that is open.
#[derive(Debug)]
struct Running {
    turn: TurnId,
    event: Event,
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
}

/// What a run waits for.
enum Input {
    Gone,
    Overdue,
    Line(Happening),
    Request(Option<PortEvent>),
    Report(Report),
}

/// One run of the program.
#[derive(Debug)]
pub(crate) struct Life<'a> {
    worker: &'a Worker,
    generation: Generation,
    position: InputPos,
    inbox: Inbox,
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
        let mut guest = self.worker.start(vec![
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
        ])?;
        let mut ports = Ports {
            line,
            effects: EffectPort::new(self.generation, effects, destinations)?,
            control,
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
            let input = tokio::select! {
                () = guest.ended() => Input::Gone,
                () = self.deadline.passed() => Input::Overdue,
                happening = ports.line.next(room) => Input::Line(happening?),
                request = ports.effects.next() => Input::Request(request),
                report = ports.control.next() => Input::Report(report?),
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
                if self.running.is_some() {
                    ports.control.wait(turn).await?;
                }
                Ok(())
            }
            // The program may reconnect between turns.
            Happening::Interrupted => match &self.running {
                Some(_) => Err(Death::restart(
                    "the program lost its connection during a turn",
                )),
                None => Ok(()),
            },
            Happening::Changed => Ok(()),
        }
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

    /// Opens a turn for the next event if the program is ready for it.
    ///
    /// Events that failed too often are given up on the way.
    async fn open_turn(
        &mut self,
        ports: &mut Ports<impl Line>,
        store: &mut impl PlotStore,
    ) -> Result<(), Death> {
        while ports.control.is_connected()
            && self.running.is_none()
            && self
                .inbox
                .next()
                .is_some_and(|event| ports.line.is_ready(event))
        {
            self.try_next(ports, store).await?;
        }
        Ok(())
    }

    async fn try_next(
        &mut self,
        ports: &mut Ports<impl Line>,
        store: &mut impl PlotStore,
    ) -> Result<(), Death> {
        let Some(event) = self.inbox.next().cloned() else {
            return Ok(());
        };
        let generation = self.generation;
        let trigger = TurnTrigger::Upstream(event.cursor().clone());
        let opened = store.open_turn(generation, self.position, trigger)?;
        let turn = opened.turn();
        let Some(effects) = self.worker.effects(generation, &opened, event.text()) else {
            return self.give_up(turn, store);
        };
        ports.effects.begin(effects);
        tracing::debug!(%turn, attempt = opened.attempts(), "turn opened");
        let seed = self.worker.seed(event.text());
        ports.control.begin(turn, seed).await?;
        self.running = Some(Running {
            turn,
            event,
            is_waiting_for_requests: Draining::No,
        });
        self.extend_turn(&ports.effects);
        Ok(())
    }

    /// Handles an event that failed as often as it may.
    fn give_up(&mut self, turn: TurnId, store: &mut impl PlotStore) -> Result<(), Death> {
        let (FailedEvent::Skip, Some(event)) = (self.worker.failed_event(), self.inbox.next())
        else {
            return Err(Death::Final(Stopped::Quarantined(turn)));
        };
        let next = InputPos::new(turn.get());
        let step = CursorAdvance::try_new(self.position, next)?;
        let origin = TurnOrigin::Upstream(event.cursor());
        store.skip_poison_turn(self.generation, turn, step, origin)?;
        self.position = next;
        self.inbox.finished();
        tracing::error!(%turn, "gave up an event that failed too often");
        Ok(())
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
                ports.line.deliver(turn, &running.event);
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
        let origin = TurnOrigin::Upstream(running.event.cursor());
        let draft = Draft::new();
        let generation = self.generation;
        let commit = TurnCommit::new(generation, running.turn, step, origin, &draft);
        store.commit_turn(&commit.with_consumed(&consumed))?;
        self.position = next;
        tracing::debug!(turn = %running.turn, requests = consumed.len(), "turn committed");
        self.deadline = Deadline::NONE;
        self.inbox.finished();
        Ok(())
    }
}

/// The setting that sends requests for each destination to `port`.
fn routes(destinations: &Destinations, port: SocketAddr) -> String {
    let routes: Vec<_> = destinations
        .hosts()
        .map(|host| format!("{host}={port}"))
        .collect();
    routes.join(",")
}

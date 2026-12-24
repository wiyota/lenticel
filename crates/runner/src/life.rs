//! One run of the program, under one generation.

use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use lenticel_core::{
    Arrival, CursorAdvance, Draft, InputPos, PlotError, PlotSnapshot, PlotStore, TurnCommit,
    TurnId, TurnOrigin, TurnTrigger,
};
use lenticel_http::{DestinationError, Destinations, EffectError, EffectPort, PortEvent};
use lenticel_ws::discord::{
    GuestConnection, GuestEvent, GuestListener, LinkError, Notice, Stopped as SessionStopped,
};
use tokio::net::TcpListener;
use tokio::time::{Instant, sleep_until};

use crate::control::{Control, Report};
use crate::source::{Event, SessionChange, Source};
use crate::worker::{DiscordWorker, FailedEvent, Requests, Stopped};

/// The host that the program's Gateway connections go to. Any would do: the hook redirects them.
const GATEWAY: &str = "wss://gateway.discord.gg";
/// Longest wait for a started program to identify and to connect its hook.
const START: Duration = Duration::from_secs(60);

/// Why the program was killed.
#[derive(Debug)]
pub(crate) enum Death {
    /// Try again with a new generation.
    Restart(String),
    /// Trying again would not help.
    Final(Stopped),
}

impl From<PlotError> for Death {
    fn from(error: PlotError) -> Self {
        if matches!(error, PlotError::StaleGeneration { .. }) {
            Self::Final(Stopped::Superseded)
        } else {
            Self::Restart(error.to_string())
        }
    }
}

impl From<EffectError> for Death {
    fn from(error: EffectError) -> Self {
        match error {
            EffectError::Plot(plot) => plot.into(),
            EffectError::Ambiguous(slot) => Self::Final(Stopped::Ambiguous(slot)),
            EffectError::StillSending(_)
            | EffectError::Diverged(_)
            | EffectError::UnknownRequest(_)
            | _ => Self::Restart(error.to_string()),
        }
    }
}

impl From<io::Error> for Death {
    fn from(error: io::Error) -> Self {
        Self::Restart(error.to_string())
    }
}

impl From<LinkError> for Death {
    fn from(error: LinkError) -> Self {
        Self::Final(error.into())
    }
}

impl From<DestinationError> for Death {
    fn from(error: DestinationError) -> Self {
        Self::Final(error.into())
    }
}

/// The program's Gateway connection.
#[derive(Debug)]
enum Gateway {
    Absent,
    /// Connected; `Waiting` for a session to start from once it identified.
    Greeted(GuestConnection),
    Waiting(GuestConnection),
    /// It is being sent `READY` and what follows.
    Starting(GuestConnection),
    /// It has dispatched all of that and takes events.
    Live(GuestConnection),
}

impl Gateway {
    const fn connection(&mut self) -> Option<&mut GuestConnection> {
        match self {
            Self::Absent => None,
            Self::Greeted(connection)
            | Self::Waiting(connection)
            | Self::Starting(connection)
            | Self::Live(connection) => Some(connection),
        }
    }

    /// The connection, once its session has started.
    const fn session(&mut self) -> Option<&mut GuestConnection> {
        match self {
            Self::Starting(connection) | Self::Live(connection) => Some(connection),
            Self::Absent | Self::Greeted(_) | Self::Waiting(_) => None,
        }
    }
}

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

/// What the program still has to be told about its session, once no turn is open.
#[derive(Debug)]
enum News {
    Nothing,
    /// More frames of the current session's start.
    Frames(Vec<String>),
    /// Discord opened a new session.
    Restart,
}

impl News {
    fn add(&mut self, frame: String) {
        match self {
            Self::Nothing => *self = Self::Frames(vec![frame]),
            Self::Frames(frames) => frames.push(frame),
            // The new session is told as a whole.
            Self::Restart => {}
        }
    }
}

/// The connections of one run.
#[derive(Debug)]
struct Ports {
    listener: GuestListener,
    gateway: Gateway,
    effects: EffectPort,
    control: Control,
}

/// What a run waits for.
enum Input {
    Gone,
    Overdue,
    Connected(Box<GuestConnection>),
    Guest(Option<GuestEvent>),
    Request(Option<PortEvent>),
    Report(Report),
    Notice(Result<Notice, Option<SessionStopped>>),
}

/// One run of the program.
#[derive(Debug)]
pub(crate) struct Life<'a> {
    worker: &'a DiscordWorker,
    snapshot: PlotSnapshot,
    position: InputPos,
    running: Option<Running>,
    news: News,
    /// When the program is killed for being silent, if it owes something.
    deadline: Option<Instant>,
}

impl<'a> Life<'a> {
    pub(crate) fn new(worker: &'a DiscordWorker, snapshot: PlotSnapshot) -> Self {
        Self {
            worker,
            position: snapshot.input_pos(),
            snapshot,
            running: None,
            news: News::Nothing,
            deadline: after(START),
        }
    }

    /// Runs the program until it has to die, and returns the position it reached.
    pub(crate) async fn run(
        mut self,
        store: &mut impl PlotStore,
        source: &mut Source,
        asked: &mut (impl Future<Output = ()> + Unpin),
    ) -> (InputPos, Death) {
        let death = match self.live(store, source, asked).await {
            Ok(never) => match never {},
            Err(death) => death,
        };
        (self.position, death)
    }

    async fn live(
        &mut self,
        store: &mut impl PlotStore,
        source: &mut Source,
        asked: &mut (impl Future<Output = ()> + Unpin),
    ) -> Result<std::convert::Infallible, Death> {
        source.load(&self.snapshot)?;
        let gateway = TcpListener::bind("127.0.0.1:0").await?;
        let effects = TcpListener::bind("127.0.0.1:0").await?;
        let control = Control::listen().await?;
        let destinations = self.worker.destinations(GATEWAY)?;
        let mut guest = self.worker.start(vec![
            (
                "LENTICEL_EVENTS",
                format!("*.discord.gg={}", gateway.local_addr()?),
            ),
            (
                "LENTICEL_ROUTES",
                routes(&destinations, effects.local_addr()?),
            ),
            ("LENTICEL_CONTROL", control.address().to_string()),
        ])?;
        let mut ports = Ports {
            listener: GuestListener::new(gateway, GATEWAY),
            gateway: Gateway::Absent,
            effects: EffectPort::new(self.snapshot.generation(), effects, destinations)?,
            control,
        };
        let served = self.serve(&mut ports, &mut guest, store, source);
        let death = tokio::select! {
            death = served => death,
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
        ports: &mut Ports,
        guest: &mut crate::guest::Guest,
        store: &mut impl PlotStore,
        source: &mut Source,
    ) -> Result<std::convert::Infallible, Death> {
        loop {
            self.tell_news(ports).await?;
            self.open_turn(ports, store, source).await?;
            let may_read_notices = source.has_room();
            let input = tokio::select! {
                () = guest.ended() => Input::Gone,
                () = overdue(self.deadline) => Input::Overdue,
                connected = ports.listener.accept() => Input::Connected(Box::new(connected?)),
                event = guest_event(&mut ports.gateway) => Input::Guest(event),
                request = ports.effects.next() => Input::Request(request),
                report = ports.control.next() => Input::Report(report?),
                notice = source.notice(), if may_read_notices => Input::Notice(notice),
            };
            self.react(input, ports, store, source).await?;
        }
    }

    async fn react(
        &mut self,
        input: Input,
        ports: &mut Ports,
        store: &mut impl PlotStore,
        source: &mut Source,
    ) -> Result<(), Death> {
        match input {
            Input::Gone => Err(restart("the program ended")),
            Input::Overdue if ports.effects.is_holding() => Err(restart(
                "the program did not repeat a request of an earlier attempt",
            )),
            Input::Overdue => Err(restart("the program did not answer in time")),
            Input::Connected(connection) => {
                self.lost_connection()?;
                ports.gateway = Gateway::Greeted(*connection);
                self.deadline = after(START);
                Ok(())
            }
            Input::Guest(None) => {
                self.lost_connection()?;
                ports.gateway = Gateway::Absent;
                self.deadline = after(START);
                Ok(())
            }
            Input::Guest(Some(event)) => {
                if matches!(event, GuestEvent::Identified(_)) {
                    // Discord may connect now, and sends what was missed only once. So the Plot
                    // has to be there to keep it.
                    store.verify_generation(self.snapshot.generation())?;
                }
                self.guest(event, ports, source).await
            }
            Input::Request(None) => Err(restart("the effect port stopped")),
            Input::Request(Some(request)) => {
                ports.effects.handle(store, request)?;
                self.extend_turn(ports);
                self.wait_again(ports).await
            }
            Input::Report(report) => self.report(report, ports, store, source),
            Input::Notice(Ok(notice)) => self.notice(notice, ports, store, source),
            Input::Notice(Err(stopped)) => Err(Death::Final(stopped.into())),
        }
    }

    /// The program may reconnect between turns, but an open turn cannot be finished then.
    fn lost_connection(&self) -> Result<(), Death> {
        match &self.running {
            Some(_) => Err(restart("the program lost its connection during a turn")),
            None => Ok(()),
        }
    }

    async fn guest(
        &mut self,
        event: GuestEvent,
        ports: &mut Ports,
        source: &mut Source,
    ) -> Result<(), Death> {
        if let GuestEvent::Reached(probe) = event {
            if self.running.is_some() {
                return Ok(ports.control.wait(probe).await?);
            }
            self.started(ports);
            return Ok(());
        }
        match event {
            GuestEvent::Identified(identify) => {
                source.connect(&identify, &self.snapshot)?;
                ports.gateway = match std::mem::replace(&mut ports.gateway, Gateway::Absent) {
                    Gateway::Greeted(connection)
                    | Gateway::Waiting(connection)
                    | Gateway::Starting(connection)
                    | Gateway::Live(connection) => Gateway::Waiting(connection),
                    Gateway::Absent => Gateway::Absent,
                };
                self.start_session(ports, source)
            }
            GuestEvent::Forward(frame) => {
                source.command(frame);
                Ok(())
            }
            GuestEvent::Reached(_) | _ => Ok(()),
        }
    }

    /// Gives a program that identified its session, once there is one.
    fn start_session(&mut self, ports: &mut Ports, source: &Source) -> Result<(), Death> {
        let Some(saved) = source.saved() else {
            // Discord may take long to accept the bot; that is not the program's fault.
            self.deadline = None;
            return Ok(());
        };
        ports.gateway = match std::mem::replace(&mut ports.gateway, Gateway::Absent) {
            Gateway::Waiting(mut connection) => {
                connection.start(saved)?;
                // The work that the start of a session causes belongs to no turn.
                connection.probe(self.position.get());
                self.deadline = after(START);
                Gateway::Starting(connection)
            }
            other @ (Gateway::Absent
            | Gateway::Greeted(_)
            | Gateway::Starting(_)
            | Gateway::Live(_)) => other,
        };
        Ok(())
    }

    /// Has the program identify again, because Discord opened a new session.
    async fn restart_session(&mut self, ports: &mut Ports) -> Result<(), Death> {
        ports.gateway = match std::mem::replace(&mut ports.gateway, Gateway::Absent) {
            Gateway::Starting(mut connection) | Gateway::Live(mut connection) => {
                connection.reset()?;
                connection.flush().await.map_err(gone)?;
                Gateway::Greeted(connection)
            }
            other @ (Gateway::Absent | Gateway::Greeted(_) | Gateway::Waiting(_)) => other,
        };
        self.deadline = after(START);
        Ok(())
    }

    /// The program has dispatched all frames that started its session.
    fn started(&mut self, ports: &mut Ports) {
        ports.gateway = match std::mem::replace(&mut ports.gateway, Gateway::Absent) {
            Gateway::Starting(connection) => Gateway::Live(connection),
            other @ (Gateway::Absent
            | Gateway::Greeted(_)
            | Gateway::Waiting(_)
            | Gateway::Live(_)) => other,
        };
        self.ready(ports);
    }

    /// The program owes nothing once it is live and its hook is connected.
    const fn ready(&mut self, ports: &Ports) {
        if ports.control.is_connected() && matches!(ports.gateway, Gateway::Live(_)) {
            self.deadline = None;
        }
    }

    /// Keeps what Discord sent before Discord may forget it, also while a turn is open.
    fn notice(
        &mut self,
        notice: Notice,
        ports: &mut Ports,
        store: &mut impl PlotStore,
        source: &mut Source,
    ) -> Result<(), Death> {
        match notice {
            Notice::Save(bootstrap) => {
                store.save_session_bootstrap(self.snapshot.generation(), &bootstrap)?;
                let is_new = matches!(source.saved_as(bootstrap), SessionChange::New);
                if is_new && ports.gateway.session().is_some() {
                    self.news = News::Restart;
                }
                self.start_session(ports, source)?;
            }
            Notice::Show(frame) => {
                if ports.gateway.session().is_some() {
                    self.news.add(frame);
                }
            }
            Notice::Deliver { cursor, text } => {
                let event = Event::new(cursor, text);
                store.receive(self.snapshot.generation(), &event.arrival())?;
                source.queue(event);
            }
            Notice::Pass(cursor) => {
                let arrival = Arrival::Passed(cursor.clone());
                store.receive(self.snapshot.generation(), &arrival)?;
                source.kept(cursor);
            }
            Notice::CaughtUp | _ => {}
        }
        source.settled();
        Ok(())
    }

    /// Tells the program what changed in its session, but never in the middle of a turn.
    async fn tell_news(&mut self, ports: &mut Ports) -> Result<(), Death> {
        if self.running.is_some() {
            return Ok(());
        }
        match std::mem::replace(&mut self.news, News::Nothing) {
            News::Nothing => Ok(()),
            News::Frames(frames) => {
                let Some(connection) = ports.gateway.session() else {
                    return Ok(());
                };
                for frame in frames {
                    connection.push(frame);
                }
                Ok(())
            }
            News::Restart => self.restart_session(ports).await,
        }
    }

    /// Opens a turn for the next event if the program is ready for it.
    ///
    /// Events that failed too often are given up on the way.
    async fn open_turn(
        &mut self,
        ports: &mut Ports,
        store: &mut impl PlotStore,
        source: &mut Source,
    ) -> Result<(), Death> {
        let is_ready = matches!(ports.gateway, Gateway::Live(_)) && ports.control.is_connected();
        while is_ready && self.running.is_none() && source.next().is_some() {
            self.try_next(ports, store, source).await?;
        }
        Ok(())
    }

    async fn try_next(
        &mut self,
        ports: &mut Ports,
        store: &mut impl PlotStore,
        source: &mut Source,
    ) -> Result<(), Death> {
        let Some(event) = source.next() else {
            return Ok(());
        };
        let generation = self.snapshot.generation();
        let trigger = TurnTrigger::Upstream(event.cursor().clone());
        let opened = store.open_turn(generation, self.position, trigger)?;
        let turn = opened.turn();
        let Some(effects) = self.worker.effects(generation, &opened, event.text()) else {
            return self.give_up(turn, store, source);
        };
        ports.effects.begin(effects);
        tracing::debug!(%turn, attempt = opened.attempts(), "turn opened");
        let seed = self.worker.seed(event.text());
        ports.control.begin(turn, seed).await?;
        self.running = Some(Running {
            turn,
            event: event.clone(),
            is_waiting_for_requests: Draining::No,
        });
        self.extend_turn(ports);
        Ok(())
    }

    /// Handles an event that failed as often as it may.
    fn give_up(
        &mut self,
        turn: TurnId,
        store: &mut impl PlotStore,
        source: &mut Source,
    ) -> Result<(), Death> {
        let (FailedEvent::Skip, Some(event)) = (self.worker.failed_event(), source.next()) else {
            return Err(Death::Final(Stopped::Quarantined(turn)));
        };
        let next = InputPos::new(turn.get());
        let step = CursorAdvance::try_new(self.position, next)?;
        let origin = TurnOrigin::Upstream(event.cursor());
        store.skip_poison_turn(self.snapshot.generation(), turn, step, origin)?;
        self.position = next;
        source.finished();
        tracing::error!(%turn, "gave up an event that failed too often");
        Ok(())
    }

    fn extend_turn(&mut self, ports: &Ports) {
        if self.running.is_some() {
            let requests = if ports.effects.is_holding() {
                Requests::Held
            } else {
                Requests::Going
            };
            self.deadline = after(self.worker.longest_silence(requests));
        }
    }

    fn report(
        &mut self,
        report: Report,
        ports: &mut Ports,
        store: &mut impl PlotStore,
        source: &mut Source,
    ) -> Result<(), Death> {
        let Some(running) = &mut self.running else {
            self.ready(ports);
            return Ok(());
        };
        match report {
            Report::Begun(turn) if turn == running.turn.get() => {
                if let Some(connection) = ports.gateway.connection() {
                    connection.push(running.event.text());
                    connection.probe(turn);
                }
                Ok(())
            }
            Report::Idle(turn) if turn == running.turn.get() => {
                if ports.effects.is_sending() {
                    running.is_waiting_for_requests = Draining::Yes;
                    return Ok(());
                }
                self.commit(ports, store, source)
            }
            Report::Connected | Report::Begun(_) | Report::Idle(_) => Ok(()),
        }
    }

    /// Asks the program again once its last request has an answer to work on.
    async fn wait_again(&mut self, ports: &mut Ports) -> Result<(), Death> {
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
        ports: &mut Ports,
        store: &mut impl PlotStore,
        source: &mut Source,
    ) -> Result<(), Death> {
        let Some(running) = self.running.take() else {
            return Ok(());
        };
        let consumed = ports.effects.end()?;
        let next = InputPos::new(running.turn.get());
        let step = CursorAdvance::try_new(self.position, next)?;
        let origin = TurnOrigin::Upstream(running.event.cursor());
        let draft = Draft::new();
        let generation = self.snapshot.generation();
        let commit = TurnCommit::new(generation, running.turn, step, origin, &draft);
        store.commit_turn(&commit.with_consumed(&consumed))?;
        self.position = next;
        tracing::debug!(turn = %running.turn, requests = consumed.len(), "turn committed");
        self.deadline = None;
        source.finished();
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

fn restart(reason: &str) -> Death {
    Death::Restart(reason.to_owned())
}

fn gone(error: impl std::fmt::Display) -> Death {
    Death::Restart(format!("the program's connection broke: {error}"))
}

fn after(wait: Duration) -> Option<Instant> {
    Instant::now().checked_add(wait)
}

async fn overdue(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

async fn guest_event(gateway: &mut Gateway) -> Option<GuestEvent> {
    match gateway.connection() {
        Some(connection) => connection.next().await,
        None => std::future::pending().await,
    }
}

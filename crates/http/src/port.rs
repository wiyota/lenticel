//! The server the container sends its requests to.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::mem;

use http_body_util::{BodyExt as _, Full, Limited};
use hyper::body::{Bytes, Incoming};
use hyper::header::{HeaderName, HeaderValue};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use lenticel_core::{
    EffectKey, EffectOccurrence, FailureKind, Generation, PlotStore, RecordedOutcome,
    RecordedResponse,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;

use crate::effects::{Attempt, EffectError, RequestId, Step, TurnEffects};
use crate::exchange::{Cause, DestinationError, Destinations, Outbound, Sender};
use crate::poll::Poll;

/// Largest request accepted from the container.
const LARGEST_REQUEST: usize = 32 * 1024 * 1024;
/// Requests that may wait for the runner; more wait in their connections.
const QUEUE: usize = 64;

type Reply = oneshot::Sender<RecordedOutcome>;

/// Something for [`EffectPort::handle`].
#[derive(Debug)]
pub struct PortEvent(Event);

#[derive(Debug)]
enum Event {
    /// The container sent a request.
    Arrived(Outbound, Reply),
    /// The service answered a request of the turn.
    Finished(RequestId, RecordedOutcome),
    /// A request outside of turns is over.
    Untracked,
}

/// Serves one container: its requests to the [`Destinations`].
///
/// Requests during a turn belong to that turn and go through its journal,
/// unless their header `lenticel-turn` says `none`. Those and requests between
/// turns, such as those of a starting bot, are only fenced and may repeat after
/// a crash.
///
/// Dropping the port closes the container's connections.
#[derive(Debug)]
pub struct EffectPort {
    generation: Generation,
    sender: Sender,
    destinations: Destinations,
    arrivals: mpsc::Receiver<(Outbound, Reply)>,
    exchanges: JoinSet<Event>,
    turn: Option<TurnEffects>,
    waiting: BTreeMap<RequestId, (Outbound, Reply)>,
    /// Accepts connections until the port is dropped.
    _server: JoinSet<()>,
}

impl EffectPort {
    /// Serves requests from `listener` for the container of `generation`.
    ///
    /// # Errors
    ///
    /// Returns [`DestinationError`] if TLS cannot be set up.
    pub fn new(
        generation: Generation,
        listener: TcpListener,
        destinations: Destinations,
    ) -> Result<Self, DestinationError> {
        let (queue, arrivals) = mpsc::channel(QUEUE);
        let mut server = JoinSet::new();
        let _serving = server.spawn(serve(listener, queue));
        Ok(Self {
            generation,
            sender: Sender::new()?,
            destinations,
            arrivals,
            exchanges: JoinSet::new(),
            turn: None,
            waiting: BTreeMap::new(),
            _server: server,
        })
    }

    /// Starts a turn: requests from now on belong to it.
    pub fn begin(&mut self, effects: TurnEffects) {
        self.turn = Some(effects);
    }

    /// Whether a request of the turn has no outcome yet, so that the turn cannot end.
    #[must_use]
    pub fn is_sending(&self) -> bool {
        self.turn.as_ref().is_some_and(TurnEffects::is_sending)
    }

    /// Whether a request waits for one that the container has not repeated yet.
    #[must_use]
    pub fn is_holding(&self) -> bool {
        self.turn.as_ref().is_some_and(TurnEffects::is_holding)
    }

    /// The container is dead: records the outcomes of the requests it left behind.
    ///
    /// Called before the next generation is claimed, this leaves no request
    /// that may or may not have been sent.
    ///
    /// # Errors
    ///
    /// Returns [`EffectError`] if an outcome cannot be recorded.
    pub async fn settle(&mut self, store: &mut impl PlotStore) -> Result<(), EffectError> {
        while self.is_sending() {
            let Some(finished) = self.exchanges.join_next().await else {
                break;
            };
            let _no_poll = self.handle(store, PortEvent(finished.unwrap_or(Event::Untracked)))?;
        }
        Ok(())
    }

    /// Ends the turn and returns what [`lenticel_core::TurnCommit::with_consumed`] takes.
    ///
    /// # Errors
    ///
    /// Returns [`EffectError::Diverged`] or [`EffectError::StillSending`].
    pub fn end(&mut self) -> Result<BTreeSet<(EffectKey, EffectOccurrence)>, EffectError> {
        self.waiting.clear();
        self.turn
            .take()
            .map_or_else(|| Ok(BTreeSet::new()), TurnEffects::close)
    }

    /// Next thing to pass to [`EffectPort::handle`]. Can be cancelled.
    ///
    /// Returns `None` if the server stopped.
    pub async fn next(&mut self) -> Option<PortEvent> {
        tokio::select! {
            arrived = self.arrivals.recv() => {
                arrived.map(|(outbound, reply)| PortEvent(Event::Arrived(outbound, reply)))
            }
            Some(finished) = self.exchanges.join_next() => {
                Some(PortEvent(finished.unwrap_or(Event::Untracked)))
            }
        }
    }

    /// Carries out one event, journaling it in `store`, or returns a [`Poll`] for the caller to answer.
    ///
    /// # Errors
    ///
    /// Returns [`EffectError`] if the turn cannot go on.
    pub fn handle(
        &mut self,
        store: &mut impl PlotStore,
        PortEvent(event): PortEvent,
    ) -> Result<Option<Poll>, EffectError> {
        match event {
            Event::Untracked => {}
            Event::Arrived(outbound, reply) if self.is_poll(&outbound) => {
                return Ok(Some(Poll::new(outbound, reply)));
            }
            Event::Arrived(outbound, reply) => self.arrived(store, outbound, reply)?,
            Event::Finished(request, outcome) => {
                if let Some(turn) = &mut self.turn {
                    turn.finished(store, request, outcome.clone())?;
                }
                self.answer(request, outcome);
            }
        }
        Ok(None)
    }

    fn is_poll(&self, outbound: &Outbound) -> bool {
        let destination = self.destinations.of(outbound);
        destination.is_some_and(|destination| destination.is_polled_by(outbound))
    }

    fn arrived(
        &mut self,
        store: &mut impl PlotStore,
        outbound: Outbound,
        reply: Reply,
    ) -> Result<(), EffectError> {
        let Some(destination) = self.destinations.of(&outbound) else {
            tracing::warn!(?outbound, "request for a host that is not a destination");
            respond(reply, misdirected());
            return Ok(());
        };
        if let Some(response) = destination.answer(&outbound) {
            respond(reply, RecordedOutcome::Response(response.clone()));
            return Ok(());
        }
        let turn = self.turn.as_mut();
        let Some(turn) = turn.filter(|_| outbound.cause() == Cause::Turn) else {
            store.verify_generation(self.generation)?;
            tracing::debug!(request = %destination.key(&outbound), "request outside of a turn");
            let (sender, destination) = (self.sender.clone(), destination.clone());
            let _exchange = self.exchanges.spawn(async move {
                let attempt = Attempt::First;
                let outcome = sender.send(&destination, outbound, None, attempt).await;
                respond(reply, outcome);
                Event::Untracked
            });
            return Ok(());
        };
        let (request, steps) = turn.ask(store, destination.key(&outbound))?;
        let _absent = self.waiting.insert(request, (outbound, reply));
        for step in steps {
            match step {
                Step::Answer(answered, outcome) => self.answer(answered, outcome),
                Step::Send(sent) => self.send(sent),
            }
        }
        Ok(())
    }

    fn answer(&mut self, request: RequestId, outcome: RecordedOutcome) {
        if let Some((_, reply)) = self.waiting.remove(&request) {
            respond(reply, outcome);
        }
    }

    fn send(&mut self, request: RequestId) {
        let Some((outbound, _)) = self.waiting.get(&request) else {
            return;
        };
        let Some(destination) = self.destinations.of(outbound).cloned() else {
            return;
        };
        let mut outbound = outbound.clone();
        if let Some((seed, slot)) = self.turn.as_ref().and_then(|turn| turn.origin(request)) {
            outbound = destination.stamped(outbound, seed, slot);
        }
        let turn = self.turn.as_ref();
        let attempt = turn.map_or(Attempt::First, |turn| turn.attempt(request));
        let number = turn.and_then(|turn| turn.number(request));
        let sender = self.sender.clone();
        let _exchange = self.exchanges.spawn(async move {
            let outcome = sender.send(&destination, outbound, number, attempt).await;
            Event::Finished(request, outcome)
        });
    }
}

/// The answer to a request for a host that the port does not serve.
const fn misdirected() -> RecordedOutcome {
    let status = StatusCode::MISDIRECTED_REQUEST.as_u16();
    RecordedOutcome::Response(RecordedResponse::new(status, Vec::new(), Vec::new()))
}

/// Answers the container, if it still waits.
fn respond(reply: Reply, outcome: RecordedOutcome) {
    if reply.send(outcome).is_err() {
        tracing::debug!("the container gave up on a request");
    }
}

async fn serve(listener: TcpListener, queue: mpsc::Sender<(Outbound, Reply)>) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => match accepted {
                Ok((stream, _address)) => {
                    let _connection = connections.spawn(connection(stream, queue.clone()));
                }
                Err(error) => {
                    tracing::error!(%error, "cannot accept connections from the container");
                    return;
                }
            },
            Some(_) = connections.join_next() => {}
        }
    }
}

async fn connection(stream: TcpStream, queue: mpsc::Sender<(Outbound, Reply)>) {
    let service = service_fn(|request| async {
        Ok::<_, Infallible>(relay(request, &queue).await.unwrap_or_else(plain))
    });
    let serving = http1::Builder::new().serve_connection(TokioIo::new(stream), service);
    if let Err(error) = serving.await {
        tracing::debug!(%error, "a connection from the container ended early");
    }
}

/// Passes one request to the runner and waits for its outcome.
async fn relay(
    request: Request<Incoming>,
    queue: &mpsc::Sender<(Outbound, Reply)>,
) -> Result<Response<Full<Bytes>>, StatusCode> {
    let (parts, body) = request.into_parts();
    let body = Limited::new(body, LARGEST_REQUEST)
        .collect()
        .await
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    let outbound = Outbound::new(parts.method, &parts.uri, parts.headers, body.to_bytes());
    let (reply, outcome) = oneshot::channel();
    let queued = queue.send((outbound, reply)).await;
    queued.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let outcome = outcome.await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    match outcome {
        RecordedOutcome::Response(recorded) => {
            replay(&recorded).map_err(|_| StatusCode::BAD_GATEWAY)
        }
        RecordedOutcome::TransportFailure {
            kind: FailureKind::TimedOut,
            ..
        } => Err(StatusCode::GATEWAY_TIMEOUT),
        RecordedOutcome::TransportFailure { .. } | _ => Err(StatusCode::BAD_GATEWAY),
    }
}

fn replay(recorded: &RecordedResponse) -> Result<Response<Full<Bytes>>, hyper::http::Error> {
    let body = Full::new(Bytes::copy_from_slice(recorded.body()));
    let mut response = Response::builder().status(recorded.status()).body(body)?;
    for (name, value) in recorded.headers() {
        let _new = response.headers_mut().append(
            HeaderName::from_bytes(name.as_bytes())?,
            HeaderValue::from_bytes(value)?,
        );
    }
    Ok(response)
}

fn plain(status: StatusCode) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::new()));
    let _previous = mem::replace(response.status_mut(), status);
    response
}

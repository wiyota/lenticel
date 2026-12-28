//! [`PlotStore`] that also tells the port about claims and turns.

use std::net::TcpListener;
use std::sync::Arc;

use lenticel_core::{
    Arrival, CursorAdvance, EffectSlot, FencedCommand, FencedReply, Generation, InputPos,
    IntentOutcome, Job, OpenedTurn, PlotError, PlotSnapshot, PlotStore, Reception, RecordedOutcome,
    SessionBootstrap, TurnCommit, TurnId, TurnOrigin, TurnTrigger, UpstreamCursor,
};
use lenticel_tls::public_authorities;
use rustls::ClientConfig;

use crate::dial::Server;
use crate::hub::Hub;
use crate::port::Port;

/// A Plot, and the address where the program finds its `Redis` server.
///
/// The Plot itself stays in `P`. The server only keeps two keys of Lenticel, in database 0:
/// the newest generation, and the replies of the open turn.
#[derive(Debug)]
pub struct RedisPort<P> {
    plot: P,
    server: Server,
    name: String,
    port: Port,
    /// Since the last claim.
    hub: Option<Arc<Hub>>,
}

impl<P: PlotStore> RedisPort<P> {
    /// Serves the program on `listener`, with the server at `address`, such as
    /// `redis://user:password@host:6379/0`. `rediss://` stands for TLS, for which the server
    /// needs a certificate of a public authority; see [`RedisPort::with_tls`] for others.
    ///
    /// `name` is the name of the Worker, which no other Worker at this server may have.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::Backend`] if `address` cannot be read or the port cannot start.
    pub fn new(
        plot: P,
        name: impl Into<String>,
        address: &str,
        listener: TcpListener,
    ) -> Result<Self, PlotError> {
        let tls = public_authorities().map_err(|error| PlotError::Backend(error.to_string()))?;
        Ok(Self {
            plot,
            server: Server::new(address, tls)?,
            name: name.into(),
            port: Port::start(listener)?,
            hub: None,
        })
    }

    /// Uses `tls`, for example to trust a private certificate authority.
    #[must_use]
    pub fn with_tls(mut self, tls: ClientConfig) -> Self {
        self.server = self.server.with_tls(tls);
        self
    }

    fn close_turn(&self) {
        if let Some(hub) = &self.hub {
            hub.close_turn();
        }
    }
}

impl<P: PlotStore> PlotStore for RedisPort<P> {
    fn claim(&mut self) -> Result<PlotSnapshot, PlotError> {
        self.hub = None;
        self.port.stop()?;
        let snapshot = self.plot.claim()?;
        let hub = Arc::new(Hub::new(
            self.server.clone(),
            &self.name,
            snapshot.generation(),
        ));
        self.port.serve(Arc::clone(&hub))?;
        self.hub = Some(hub);
        Ok(snapshot)
    }

    fn verify_generation(&self, generation: Generation) -> Result<(), PlotError> {
        self.plot.verify_generation(generation)
    }

    fn next_job(&mut self, generation: Generation) -> Result<Option<Job>, PlotError> {
        self.plot.next_job(generation)
    }

    fn open_turn(
        &mut self,
        generation: Generation,
        expected_pos: InputPos,
        trigger: TurnTrigger,
    ) -> Result<OpenedTurn, PlotError> {
        let opened = self
            .plot
            .open_turn(generation, expected_pos, trigger.clone())?;
        if let Some(hub) = &self.hub {
            hub.open_turn(opened.turn(), &trigger);
        }
        Ok(opened)
    }

    fn save_session_bootstrap(
        &mut self,
        generation: Generation,
        bootstrap: &SessionBootstrap,
    ) -> Result<(), PlotError> {
        self.plot.save_session_bootstrap(generation, bootstrap)
    }

    fn receive(
        &mut self,
        generation: Generation,
        arrival: &Arrival,
    ) -> Result<Reception, PlotError> {
        self.plot.receive(generation, arrival)
    }

    fn advance_level0_cursor(
        &mut self,
        generation: Generation,
        advance: CursorAdvance,
        cursor: &UpstreamCursor,
    ) -> Result<(), PlotError> {
        self.plot.advance_level0_cursor(generation, advance, cursor)
    }

    fn read(&self, key: &[u8]) -> Result<Option<Vec<u8>>, PlotError> {
        self.plot.read(key)
    }

    fn record_intent(
        &mut self,
        generation: Generation,
        slot: EffectSlot,
    ) -> Result<IntentOutcome, PlotError> {
        self.plot.record_intent(generation, slot)
    }

    fn prepare_ambiguous_retry(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
    ) -> Result<(), PlotError> {
        self.plot.prepare_ambiguous_retry(generation, slot)
    }

    fn record_outcome(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
        outcome: RecordedOutcome,
    ) -> Result<(), PlotError> {
        self.plot.record_outcome(generation, slot, outcome)
    }

    fn commit_turn(&mut self, commit: &TurnCommit<'_>) -> Result<(), PlotError> {
        self.plot.commit_turn(commit)?;
        self.close_turn();
        Ok(())
    }

    fn skip_poison_turn(
        &mut self,
        generation: Generation,
        turn: TurnId,
        advance: CursorAdvance,
        origin: TurnOrigin<'_>,
    ) -> Result<(), PlotError> {
        self.plot
            .skip_poison_turn(generation, turn, advance, origin)?;
        self.close_turn();
        Ok(())
    }

    fn execute_fenced(
        &mut self,
        generation: Generation,
        command: &FencedCommand,
    ) -> Result<FencedReply, PlotError> {
        self.plot.execute_fenced(generation, command)
    }
}

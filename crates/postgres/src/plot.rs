//! [`PlotStore`] over the tables.

use std::fmt;

use lenticel_core::{
    CursorAdvance, EffectRecord, EffectSlot, FencedCommand, FencedReply, Generation, InputPos,
    IntentOutcome, OpenedTurn, PlotError, PlotSnapshot, PlotState, PlotStore, RecordedOutcome,
    SessionBootstrap, TurnCommit, TurnId, TurnOrigin, TurnTrigger, UpstreamCursor,
};
use postgres::Config;
use rustls::ClientConfig;

use crate::link::Link;
use crate::session::{Change, Journal, Session};
use crate::tls::public_authorities;

/// Plot of one Worker in a `PostgreSQL` database.
///
/// Each [`PlotStore::claim`] connects anew. When a later call fails in the
/// database, it is unknown whether the change was written, so the connection is
/// dropped and every call until the next claim fails with [`PlotError::Backend`].
///
/// It holds no key-value data: the program's data are its own tables.
pub struct PostgresPlot {
    config: Config,
    tls: ClientConfig,
    name: String,
    owned: Option<Owned>,
}

/// State since the last claim, equal to the tables, and the way to change both.
#[derive(Debug)]
struct Owned {
    state: PlotState,
    link: Link,
}

impl fmt::Debug for PostgresPlot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresPlot")
            .field("name", &self.name)
            .field("owned", &self.owned)
            .finish_non_exhaustive()
    }
}

impl PostgresPlot {
    /// Plot called `name` in the database of `config`; connects at the first claim.
    ///
    /// Over TLS the server needs a certificate of a public authority; see
    /// [`PostgresPlot::with_tls`] for others.
    ///
    /// # Errors
    ///
    /// Returns [`PlotError::Backend`] if TLS cannot be set up.
    pub fn new(config: Config, name: impl Into<String>) -> Result<Self, PlotError> {
        let (mut config, name) = (config, name.into());
        // An operator sees in `pg_stat_activity` whose session it is.
        let _config = config.application_name(&name);
        Ok(Self {
            config,
            tls: public_authorities()?,
            name,
            owned: None,
        })
    }

    /// Uses `tls`, for example to trust a private certificate authority.
    #[must_use]
    pub fn with_tls(mut self, tls: ClientConfig) -> Self {
        self.tls = tls;
        self
    }

    /// Decides a change on the state, then writes it, or only checks the fence if refused.
    fn change<T>(
        &mut self,
        generation: Generation,
        decide: impl FnOnce(&mut PlotState) -> Result<(T, Change), PlotError>,
    ) -> Result<T, PlotError> {
        let mut owned = self.owned.take().ok_or_else(not_owned)?;
        let (answer, change) = match decide(&mut owned.state) {
            Ok((answer, change)) => (Ok(answer), change),
            Err(refusal) => (Err(refusal), Change::Unchanged),
        };
        let written = owned
            .link
            .call(move |session| session.write(generation, &change));
        let answer = written.and(answer);
        // After such a failure the state and the tables may differ.
        if !matches!(answer, Err(PlotError::Backend(_))) {
            self.owned = Some(owned);
        }
        answer
    }
}

impl PlotStore for PostgresPlot {
    fn claim(&mut self) -> Result<PlotSnapshot, PlotError> {
        self.owned = None;
        let (config, tls, name) = (self.config.clone(), self.tls.clone(), self.name.clone());
        let (link, (state, snapshot)) = Link::start(move || {
            let (session, state, snapshot) = Session::claim(&config, tls, name)?;
            Ok((session, (state, snapshot)))
        })?;
        self.owned = Some(Owned { state, link });
        Ok(snapshot)
    }

    fn verify_generation(&self, generation: Generation) -> Result<(), PlotError> {
        self.owned
            .as_ref()
            .ok_or_else(not_owned)?
            .link
            .call(move |session| session.write(generation, &Change::Unchanged))
    }

    fn open_turn(
        &mut self,
        generation: Generation,
        expected_pos: InputPos,
        trigger: TurnTrigger,
    ) -> Result<OpenedTurn, PlotError> {
        self.change(generation, |state| {
            let opened = state.open_turn(generation, expected_pos, trigger)?;
            let journal = match opened.abandoned() {
                Some(_) => Journal::Prune,
                None => Journal::Keep,
            };
            let change = Change::moved(state, journal)?;
            Ok((opened, change))
        })
    }

    fn save_session_bootstrap(
        &mut self,
        generation: Generation,
        bootstrap: &SessionBootstrap,
    ) -> Result<(), PlotError> {
        self.change(generation, |state| {
            state.save_session_bootstrap(generation, bootstrap)?;
            Ok(((), Change::session(bootstrap)?))
        })
    }

    fn advance_level0_cursor(
        &mut self,
        generation: Generation,
        advance: CursorAdvance,
        cursor: &UpstreamCursor,
    ) -> Result<(), PlotError> {
        self.change(generation, |state| {
            state.advance_level0_cursor(generation, advance, cursor)?;
            Ok(((), Change::moved(state, Journal::Prune)?))
        })
    }

    fn read(&self, _key: &[u8]) -> Result<Option<Vec<u8>>, PlotError> {
        Err(no_key_value_data())
    }

    fn record_intent(
        &mut self,
        generation: Generation,
        slot: EffectSlot,
    ) -> Result<IntentOutcome, PlotError> {
        self.change(generation, |state| {
            let outcome = state.record_intent(generation, slot.clone())?;
            let change = if outcome == IntentOutcome::RecordedNew {
                Change::effect(&slot, &EffectRecord::InFlight)?
            } else {
                Change::Unchanged
            };
            Ok((outcome, change))
        })
    }

    fn prepare_ambiguous_retry(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
    ) -> Result<(), PlotError> {
        self.change(generation, |state| {
            state.prepare_ambiguous_retry(generation, slot)?;
            Ok(((), Change::Unchanged))
        })
    }

    fn record_outcome(
        &mut self,
        generation: Generation,
        slot: &EffectSlot,
        outcome: RecordedOutcome,
    ) -> Result<(), PlotError> {
        self.change(generation, |state| {
            state.record_outcome(generation, slot, outcome.clone())?;
            let change = Change::effect(slot, &EffectRecord::Completed { outcome })?;
            Ok(((), change))
        })
    }

    fn commit_turn(&mut self, commit: &TurnCommit<'_>) -> Result<(), PlotError> {
        if commit.draft().ops().next().is_some() {
            return Err(no_key_value_data());
        }
        self.change(commit.generation(), |state| {
            state.commit_turn(commit)?;
            Ok(((), Change::moved(state, Journal::Prune)?))
        })
    }

    fn skip_poison_turn(
        &mut self,
        generation: Generation,
        turn: TurnId,
        advance: CursorAdvance,
        origin: TurnOrigin<'_>,
    ) -> Result<(), PlotError> {
        self.change(generation, |state| {
            state.skip_poison_turn(generation, turn, advance, origin)?;
            Ok(((), Change::moved(state, Journal::Prune)?))
        })
    }

    fn execute_fenced(
        &mut self,
        generation: Generation,
        command: &FencedCommand,
    ) -> Result<FencedReply, PlotError> {
        self.verify_generation(generation)?;
        match command {
            FencedCommand::Native { protocol, .. } => Err(PlotError::UnsupportedNativeCommand {
                protocol: protocol.clone(),
            }),
            FencedCommand::Write(_) | FencedCommand::AddI64 { .. } | _ => Err(no_key_value_data()),
        }
    }
}

fn not_owned() -> PlotError {
    PlotError::Backend("not claimed, or the connection was lost since".to_owned())
}

fn no_key_value_data() -> PlotError {
    PlotError::Backend("a PostgreSQL Plot holds no key-value data".to_owned())
}

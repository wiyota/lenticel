//! The statements: what the Plot looks like in tables, and the fence on every write.

use std::collections::BTreeMap;
use std::error::Error as _;

use lenticel_core::{
    Arrival, EffectRecord, EffectSlot, Generation, Identity, InputPos, KnownEvent, OpenTurn,
    PlotError, PlotSnapshot, PlotState, ReceivedEvent, SessionBootstrap, UpstreamCursor,
};
use postgres::error::SqlState;
use postgres::{Client, Config, Row, Statement};
use rustls::ClientConfig;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::sql::{Journal, Movement, Plot, Sequences, UNFENCED, Waiting};

/// Version of the tables and of the `postcard` encoding in their `bytea` columns.
const FORMAT: i32 = 1;

/// A server that lost power must not forget an answered write.
const DURABLE: &str = "SELECT set_config('synchronous_commit', 'on', false)
    WHERE current_setting('synchronous_commit') = 'off'";

const TABLES_EXIST: &str = "SELECT to_regclass('lenticel.known') IS NOT NULL";

/// `inbox` has a row for each arrival: one without `event` only moves the resume cursor.
///
/// `known` has the events that upstream may send again though the Plot has them.
///
/// `slot` holds a request's URI, which can be too long for an index, hence `digest`.
///
/// The lock keeps two runners from creating the schema at once.
const CREATE_TABLES: &str = "
    SELECT pg_advisory_xact_lock(hashtextextended('lenticel schema', 0));
    CREATE SCHEMA IF NOT EXISTS lenticel;
    CREATE TABLE IF NOT EXISTS lenticel.plots (
        name text PRIMARY KEY,
        format integer NOT NULL,
        generation bigint NOT NULL,
        input_pos bigint NOT NULL,
        open_turn bytea,
        upstream_cursor bytea,
        session_bootstrap bytea,
        sequences jsonb,
        data_process integer,
        data_since timestamptz
    );
    CREATE TABLE IF NOT EXISTS lenticel.effects (
        plot text NOT NULL REFERENCES lenticel.plots (name) ON DELETE CASCADE,
        digest bytea NOT NULL,
        slot bytea NOT NULL,
        record bytea NOT NULL,
        PRIMARY KEY (plot, digest)
    );
    CREATE TABLE IF NOT EXISTS lenticel.inbox (
        plot text NOT NULL REFERENCES lenticel.plots (name) ON DELETE CASCADE,
        place bigint NOT NULL,
        cursor bytea NOT NULL,
        event bytea,
        PRIMARY KEY (plot, place)
    );
    CREATE TABLE IF NOT EXISTS lenticel.known (
        plot text NOT NULL REFERENCES lenticel.plots (name) ON DELETE CASCADE,
        digest bytea NOT NULL,
        until_ms bigint NOT NULL,
        PRIMARY KEY (plot, digest)
    );";

const CLAIM: &str = "
    INSERT INTO lenticel.plots AS plot (name, format, generation, input_pos)
    VALUES ($1, $2, 1, 0)
    ON CONFLICT (name) DO UPDATE SET generation = plot.generation + 1
    RETURNING format, generation, input_pos, open_turn, upstream_cursor, session_bootstrap";

const JOURNAL: &str = "SELECT slot, record FROM lenticel.effects WHERE plot = $1";

const INBOX: &str = "SELECT cursor, event FROM lenticel.inbox WHERE plot = $1 ORDER BY place";

const KNOWN: &str = "
    SELECT digest, until_ms FROM lenticel.known WHERE plot = $1 ORDER BY until_ms, digest";

const CURRENT: &str = "SELECT generation FROM lenticel.plots WHERE name = $1";

/// Ends the statements an earlier owner still runs, or it could hold rows for as long as it lives.
const END_FORMER: &str = "
    SELECT pg_terminate_backend(activity.pid)
    FROM lenticel.plots JOIN pg_stat_activity AS activity
        ON activity.pid = data_process AND activity.backend_start = data_since
    WHERE name = $1";

const STORE_BOOTSTRAP: &str = "
    UPDATE lenticel.plots SET session_bootstrap = $3 WHERE name = $1 AND generation = $2";

/// The shared lock makes a claim wait for this write, so that the claim reads it.
const STORE_EFFECT: &str = "
    INSERT INTO lenticel.effects (plot, digest, slot, record)
    SELECT name, sha256($3::bytea), $3, $4 FROM lenticel.plots
    WHERE name = $1 AND generation = $2 FOR SHARE
    ON CONFLICT (plot, digest) DO UPDATE SET record = excluded.record";

/// It leaves the row of the Plot alone, which the program's transaction may change next: at the
/// isolation level `REPEATABLE READ` that would fail after an update by this session.
const STORE_ARRIVAL: &str = "
    WITH fenced AS (
        SELECT name FROM lenticel.plots WHERE name = $1 AND generation = $2 FOR SHARE
    ), forgotten AS (
        DELETE FROM lenticel.known USING fenced
        WHERE plot = fenced.name AND digest = ANY($5::bytea[])
    ), named AS (
        INSERT INTO lenticel.known (plot, digest, until_ms)
        SELECT name, $6, $7 FROM fenced WHERE $6::bytea IS NOT NULL
        ON CONFLICT (plot, digest) DO UPDATE SET until_ms = excluded.until_ms
    )
    INSERT INTO lenticel.inbox (plot, place, cursor, event)
    SELECT name, (SELECT COALESCE(max(place), 0) + 1 FROM lenticel.inbox WHERE plot = $1), $3, $4
    FROM fenced";

/// What a change of the [`PlotState`] leaves to write.
#[derive(Debug)]
pub(crate) enum Change {
    /// Nothing, but the caller must still own the Plot.
    Unchanged,
    Moved(Movement),
    Session(Vec<u8>),
    Effect {
        slot: Vec<u8>,
        record: Vec<u8>,
    },
    Arrival {
        cursor: Vec<u8>,
        event: Option<Vec<u8>>,
        forgotten: Vec<Vec<u8>>,
        /// What to recognize the event by, and until when.
        known: Option<(Vec<u8>, i64)>,
    },
}

impl Change {
    pub(crate) fn moved(state: &PlotState, journal: Journal) -> Result<Self, PlotError> {
        movement(state, journal).map(Self::Moved)
    }

    /// The end of a turn. `before` are the events that waited until then, its own first.
    pub(crate) fn ended(
        state: &PlotState,
        mut before: Vec<UpstreamCursor>,
    ) -> Result<Self, PlotError> {
        before.truncate(before.len().saturating_sub(state.inbox().len()));
        let finished = before.iter().map(encode).collect::<Result<_, _>>()?;
        let to = movement(state, Journal::Prune)?;
        Ok(Self::Moved(to.finishing(finished)))
    }

    pub(crate) fn arrival(arrival: &Arrival, forgotten: &[KnownEvent]) -> Result<Self, PlotError> {
        let known = arrival.identity().map(Identity::known);
        Ok(Self::Arrival {
            cursor: encode(arrival.cursor())?,
            event: arrival.event().map(|event| event.payload().to_vec()),
            forgotten: forgotten
                .iter()
                .map(|event| event.digest().to_vec())
                .collect(),
            known: known
                .map(|event| Ok((event.digest().to_vec(), stored(event.until_ms())?)))
                .transpose()?,
        })
    }

    pub(crate) fn session(bootstrap: &SessionBootstrap) -> Result<Self, PlotError> {
        encode(bootstrap).map(Self::Session)
    }

    pub(crate) fn effect(slot: &EffectSlot, record: &EffectRecord) -> Result<Self, PlotError> {
        Ok(Self::Effect {
            slot: encode(slot)?,
            record: encode(record)?,
        })
    }
}

fn movement(state: &PlotState, journal: Journal) -> Result<Movement, PlotError> {
    let waiting = if state.inbox().len() == 0 {
        Waiting::Nothing
    } else {
        Waiting::Events
    };
    Ok(Movement::new(
        state.input_pos().get(),
        state.open_turn_record().map(encode).transpose()?,
        state.upstream_cursor().map(encode).transpose()?,
        journal,
        waiting,
    ))
}

/// Connection to the database for the Plot itself.
pub(crate) struct Session {
    client: Client,
    plot: Plot,
    current: Statement,
    store_bootstrap: Statement,
    store_effect: Statement,
    store_arrival: Statement,
}

impl Session {
    /// Connects, raises the generation of the Plot `name` and reads the state behind that fence.
    pub(crate) fn claim(
        config: &Config,
        tls: ClientConfig,
        plot: Plot,
    ) -> Result<(Self, PlotState, PlotSnapshot), PlotError> {
        let mut client = config
            .connect(MakeRustlsConnect::new(tls))
            .map_err(|error| failed(&error))?;
        let (snapshot, effects) = take_over(&mut client, plot.name())?;
        let state = PlotState::claimed(snapshot.clone(), effects);
        let mut prepare = |text| client.prepare(text).map_err(|error| failed(&error));
        let current = prepare(CURRENT)?;
        let (store_bootstrap, store_effect) = (prepare(STORE_BOOTSTRAP)?, prepare(STORE_EFFECT)?);
        let store_arrival = prepare(STORE_ARRIVAL)?;
        let session = Self {
            client,
            plot,
            current,
            store_bootstrap,
            store_effect,
            store_arrival,
        };
        Ok((session, state, snapshot))
    }

    /// Writes `change` if `generation` still owns the Plot; durable when this returns.
    pub(crate) fn write(
        &mut self,
        generation: Generation,
        change: &Change,
    ) -> Result<(), PlotError> {
        let owner = stored(generation.get())?;
        let written = match change {
            Change::Unchanged => return self.verify(generation),
            Change::Moved(to) => {
                let sql = self.plot.movement(generation, to);
                match self.client.batch_execute(&sql) {
                    Err(error) if error.code().map(SqlState::code) == Some(UNFENCED) => Ok(0),
                    done => done.map(|()| 1),
                }
            }
            Change::Session(bootstrap) => self.client.execute(
                &self.store_bootstrap,
                &[&self.plot.name(), &owner, bootstrap],
            ),
            Change::Effect { slot, record } => self.client.execute(
                &self.store_effect,
                &[&self.plot.name(), &owner, slot, record],
            ),
            Change::Arrival {
                cursor,
                event,
                forgotten,
                known,
            } => {
                let (digest, until) = known
                    .as_ref()
                    .map(|(digest, until)| (digest, until))
                    .unzip();
                self.client.execute(
                    &self.store_arrival,
                    &[
                        &self.plot.name(),
                        &owner,
                        cursor,
                        event,
                        forgotten,
                        &digest,
                        &until,
                    ],
                )
            }
        }
        .map_err(|error| failed(&error))?;
        if written == 0 {
            return self.verify(generation).and_then(|()| {
                Err(PlotError::Backend(
                    "the owner's write changed nothing".to_owned(),
                ))
            });
        }
        Ok(())
    }

    /// Notes where the open turn found the sequences it used so far.
    pub(crate) fn save_sequences(
        &mut self,
        generation: Generation,
        before: &Sequences,
    ) -> Result<(), PlotError> {
        let sql = self.plot.save_sequences(generation, before);
        self.client
            .batch_execute(&sql)
            .map_err(|error| failed(&error))
    }

    fn verify(&mut self, attempted: Generation) -> Result<(), PlotError> {
        let row = self
            .client
            .query_opt(&self.current, &[&self.plot.name()])
            .map_err(|error| failed(&error))?;
        let current = row
            .map(|found| column(&found, "generation").and_then(generation_of))
            .transpose()?;
        if current == Some(attempted) {
            return Ok(());
        }
        Err(PlotError::StaleGeneration { attempted, current })
    }
}

fn take_over(
    client: &mut Client,
    name: &str,
) -> Result<(PlotSnapshot, BTreeMap<EffectSlot, EffectRecord>), PlotError> {
    let database = |error: postgres::Error| failed(&error);
    client.batch_execute(DURABLE).map_err(database)?;
    // The statement after the raised generation has to see what the last owner wrote before it.
    let mut work = client
        .build_transaction()
        .isolation_level(postgres::IsolationLevel::ReadCommitted)
        .start()
        .map_err(database)?;
    let exist: bool = work
        .query_one(TABLES_EXIST, &[])
        .and_then(|row| row.try_get(0))
        .map_err(database)?;
    if !exist {
        work.batch_execute(CREATE_TABLES).map_err(database)?;
    }
    let plot = work.query_one(CLAIM, &[&name, &FORMAT]).map_err(database)?;
    let format: i32 = column(&plot, "format")?;
    if format != FORMAT {
        return Err(PlotError::Backend(format!(
            "plot '{name}' has format {format}, this version reads {FORMAT}"
        )));
    }
    let journal = work.query(JOURNAL, &[&name]).map_err(database)?;
    let effects = journal
        .iter()
        .map(|row| Ok((decode(row, "slot")?, decode(row, "record")?)))
        .collect::<Result<_, PlotError>>()?;
    // The row of the Plot has the cursor as of the last turn, later arrivals have newer ones.
    let mut upstream_cursor = decode_null(&plot, "upstream_cursor")?;
    let mut inbox = Vec::new();
    for row in work.query(INBOX, &[&name]).map_err(database)? {
        let cursor: UpstreamCursor = decode(&row, "cursor")?;
        if let Some(payload) = column::<Option<Vec<u8>>>(&row, "event")? {
            inbox.push(ReceivedEvent::new(cursor.clone(), payload));
        }
        upstream_cursor = Some(cursor);
    }
    let known = work
        .query(KNOWN, &[&name])
        .map_err(database)?
        .iter()
        .map(known_event)
        .collect::<Result<_, _>>()?;
    let input_pos = u64::try_from(column::<i64>(&plot, "input_pos")?)
        .map_err(|error| PlotError::Backend(error.to_string()))?;
    let snapshot = PlotSnapshot::new(
        generation_of(column(&plot, "generation")?)?,
        InputPos::new(input_pos),
        decode_null::<OpenTurn>(&plot, "open_turn")?,
    )
    .with_session_state(decode_null(&plot, "session_bootstrap")?, upstream_cursor)
    .with_inbox(inbox)
    .with_known(known);
    work.commit().map_err(database)?;
    let _ended = client.query(END_FORMER, &[&name]).map_err(database)?;
    Ok((snapshot, effects))
}

fn known_event(row: &Row) -> Result<KnownEvent, PlotError> {
    let digest = column::<&[u8]>(row, "digest")?
        .try_into()
        .map_err(|error| PlotError::Backend(format!("digest: {error}")))?;
    let until = u64::try_from(column::<i64>(row, "until_ms")?)
        .map_err(|error| PlotError::Backend(error.to_string()))?;
    Ok(KnownEvent::new(digest, until))
}

fn generation_of(raw: i64) -> Result<Generation, PlotError> {
    u64::try_from(raw)
        .ok()
        .and_then(Generation::from_raw)
        .ok_or_else(|| PlotError::Backend(format!("stored generation {raw}")))
}

fn stored(number: u64) -> Result<i64, PlotError> {
    i64::try_from(number).map_err(|error| PlotError::Backend(error.to_string()))
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>, PlotError> {
    postcard::to_stdvec(value).map_err(|error| PlotError::Backend(error.to_string()))
}

fn column<'row, T: postgres::types::FromSql<'row>>(
    row: &'row Row,
    name: &str,
) -> Result<T, PlotError> {
    row.try_get(name).map_err(|error| failed(&error))
}

fn decode_null<T: DeserializeOwned>(row: &Row, name: &str) -> Result<Option<T>, PlotError> {
    column::<Option<&[u8]>>(row, name)?
        .map(postcard::from_bytes)
        .transpose()
        .map_err(|error| PlotError::Backend(format!("{name}: {error}")))
}

fn decode<T: DeserializeOwned>(row: &Row, name: &str) -> Result<T, PlotError> {
    decode_null(row, name)?.ok_or_else(|| PlotError::Backend(format!("{name} is null")))
}

/// Keeps the cause: the client's own message is only "db error" or "error connecting to server".
fn failed(error: &postgres::Error) -> PlotError {
    PlotError::Backend(
        error
            .source()
            .map_or_else(|| error.to_string(), |cause| format!("{error}: {cause}")),
    )
}

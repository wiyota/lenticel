//! Statements about a Plot that both sessions run: the one of the journal and the one of the program.

use lenticel_core::Generation;
use postgres_protocol::escape::escape_literal;

/// `SQLSTATE` with which a statement of [`Plot::movement`] fails if another generation owns the Plot.
pub(crate) const UNFENCED: &str = "22012";

/// Names the rows of one Plot.
#[derive(Debug, Clone)]
pub(crate) struct Plot {
    name: String,
}

/// Every sequence with the number it gives next; one that is used up is left out.
const NEXT_NUMBERS: &str = "
    SELECT name, next, increment_by FROM (
        SELECT format('%I.%I', schemaname, sequencename) AS name, increment_by,
            COALESCE(last_value::numeric + increment_by, start_value) AS next,
            min_value, max_value
        FROM pg_sequences
    ) AS every WHERE next BETWEEN min_value AND max_value";

/// The number each sequence gives next, at some moment, as a JSON object.
#[derive(Debug, Clone)]
pub(crate) struct Sequences(String);

impl Sequences {
    pub(crate) fn new(json: String) -> Self {
        // The aggregate of no rows is null.
        Self(if json.is_empty() {
            "{}".to_owned()
        } else {
            json
        })
    }

    /// Moves every sequence that is behind these numbers to them.
    ///
    /// At the end of a turn whose sequences were set back, others may have used numbers since.
    pub(crate) fn settle(&self) -> String {
        format!(
            "SELECT setval(now.name::regclass, value::bigint, false) FROM ({NEXT_NUMBERS}) AS now
            JOIN json_each_text({}::json) ON key = now.name
            WHERE sign(increment_by) * (value::numeric - next) > 0",
            escape_literal(&self.0)
        )
    }
}

/// What happens to the journal when the position or the open turn changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Journal {
    Keep,
    Prune,
}

/// What is left in the inbox after a movement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Waiting {
    /// The newest row has the resume cursor.
    Events,
    /// The row of the Plot has the resume cursor, so rows without an event can go.
    Nothing,
}

/// New position, open turn and cursor of a Plot, encoded.
#[derive(Debug)]
pub(crate) struct Movement {
    input_pos: u64,
    open_turn: Option<Vec<u8>>,
    upstream_cursor: Option<Vec<u8>>,
    journal: Journal,
    waiting: Waiting,
    /// Cursors of the events that leave the inbox.
    finished: Vec<Vec<u8>>,
}

impl Movement {
    pub(crate) const fn new(
        input_pos: u64,
        open_turn: Option<Vec<u8>>,
        upstream_cursor: Option<Vec<u8>>,
        journal: Journal,
        waiting: Waiting,
    ) -> Self {
        Self {
            input_pos,
            open_turn,
            upstream_cursor,
            journal,
            waiting,
            finished: Vec::new(),
        }
    }

    /// Takes the events at `cursors` out of the inbox too.
    pub(crate) fn finishing(mut self, cursors: Vec<Vec<u8>>) -> Self {
        self.finished = cursors;
        self
    }

    /// Whether no turn is open after it.
    pub(crate) const fn leaves_no_turn(&self) -> bool {
        self.open_turn.is_none()
    }
}

impl Plot {
    pub(crate) const fn new(name: String) -> Self {
        Self { name }
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// Writes `to`. Dividing by the number of rows changed makes the statement fail, and with
    /// it the transaction it is in, if `generation` does not own the Plot.
    pub(crate) fn movement(&self, generation: Generation, to: &Movement) -> String {
        let prune = match to.journal {
            Journal::Keep => "false",
            Journal::Prune => "true",
        };
        let clear = match to.waiting {
            Waiting::Events => "false",
            Waiting::Nothing => "event IS NULL",
        };
        let finished: Vec<String> = to.finished.iter().map(|at| bytes(Some(at))).collect();
        format!(
            "WITH fenced AS (
                UPDATE lenticel.plots
                SET input_pos = {}, open_turn = {}, upstream_cursor = {},
                    sequences = CASE WHEN {prune} THEN NULL ELSE sequences END
                WHERE {} RETURNING name
            ), pruned AS (
                DELETE FROM lenticel.effects USING fenced WHERE plot = fenced.name AND {prune}
            ), finished AS (
                DELETE FROM lenticel.inbox USING fenced
                WHERE plot = fenced.name AND ({clear} OR cursor = ANY(ARRAY[{}]::bytea[]))
            )
            SELECT 1 / count(*) FROM fenced",
            to.input_pos,
            bytes(to.open_turn.as_deref()),
            bytes(to.upstream_cursor.as_deref()),
            self.owned_by(generation),
            finished.join(", "),
        )
    }

    /// Notes which session writes for `generation`, so that the next owner can end it.
    pub(crate) fn register(&self, generation: Generation) -> String {
        format!(
            "UPDATE lenticel.plots SET data_process = pg_backend_pid(), data_since = (
                SELECT backend_start FROM pg_stat_activity WHERE pid = pg_backend_pid()
            ) WHERE {}",
            self.owned_by(generation)
        )
    }

    /// Notes where the open turn found the sequences that gave a number since.
    ///
    /// What an earlier attempt noted stays. Those sequences are not even looked at, because
    /// the turn holds a lock on them; see [`Plot::rewind_sequences`].
    pub(crate) fn save_sequences(&self, generation: Generation, before: &Sequences) -> String {
        format!(
            "UPDATE lenticel.plots SET sequences = COALESCE(sequences, '{{}}') || COALESCE((
                SELECT jsonb_object_agg(key, value::numeric)
                FROM json_each_text({}::json) JOIN pg_sequence ON seqrelid = to_regclass(key)
                WHERE CASE
                    WHEN COALESCE(sequences ? key, false) THEN false
                    WHEN NOT has_sequence_privilege(seqrelid, 'SELECT,USAGE') THEN false
                    ELSE value::numeric <> COALESCE(
                        pg_sequence_last_value(seqrelid)::numeric + seqincrement, seqstart)
                END
            ), '{{}}') WHERE {}",
            escape_literal(&before.0),
            self.owned_by(generation)
        )
    }

    /// Sets the sequences back to where an earlier attempt of the turn found them, and returns
    /// where they were until now, as for [`Sequences::new`].
    ///
    /// A sequence does not roll back, so without this the attempts would get different numbers,
    /// and a request that contains one could not be told to be the same. `ALTER SEQUENCE` does
    /// roll back, and lets nobody else use the sequence before the turn ends. A sequence that
    /// belongs to someone else stays as it is.
    pub(crate) fn rewind_sequences(&self) -> String {
        format!(
            "SELECT json_object_agg(name, next) FROM ({NEXT_NUMBERS}) AS now;
            DO $lenticel$ DECLARE moved record; BEGIN
                FOR moved IN
                    SELECT now.name, value FROM ({NEXT_NUMBERS}) AS now
                    JOIN lenticel.plots AS plot ON plot.name = {}
                    JOIN jsonb_each_text(plot.sequences) ON key = now.name
                    WHERE value::numeric <> next
                LOOP BEGIN
                    EXECUTE format('ALTER SEQUENCE %s RESTART WITH %s', moved.name, moved.value);
                EXCEPTION WHEN insufficient_privilege THEN NULL;
                END; END LOOP;
            END $lenticel$",
            escape_literal(&self.name)
        )
    }

    fn owned_by(&self, generation: Generation) -> String {
        let name = escape_literal(&self.name);
        format!("name = {name} AND generation = {}", generation.get())
    }
}

fn bytes(value: Option<&[u8]>) -> String {
    value.map_or_else(
        || "NULL".to_owned(),
        |bytes| {
            let digits = bytes
                .iter()
                .flat_map(|byte| [byte >> 4, byte & 0xf])
                .filter_map(|digit| char::from_digit(digit.into(), 16));
            let mut text = "'\\x".to_owned();
            text.extend(digits);
            text.push_str("'::bytea");
            text
        },
    )
}

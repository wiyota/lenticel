//! Fits what one connection of the program says into the session that all of them share.
//!
//! [`Translator`] has no sockets. It takes each message of the program and of the
//! server, and says what to pass on:
//!
//! - During a turn the server is in one transaction from the first statement to the
//!   commit of the turn. Each transaction of the program, and each statement outside
//!   of one, runs behind the savepoint [`POINT`] instead, so it still fails or rolls
//!   back alone. `BEGIN`, `COMMIT` and `ROLLBACK` become steps of that savepoint, and
//!   the program sees the answers it expects.
//! - Prepared statements and portals get names of their own, because every connection
//!   of a pool uses the same ones.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::mem;
use std::str;

use bytes::{BufMut as _, Bytes, BytesMut};

use crate::frame::{Frame, malformed, split_text};
use crate::statement::{Kind, statements};

const SET_POINT: &str = "SAVEPOINT lenticel";
const KEEP: &str = "RELEASE SAVEPOINT lenticel";
const KEEP_AND_SET_POINT: &str = "RELEASE SAVEPOINT lenticel;SAVEPOINT lenticel";
/// Leaves the savepoint set.
const UNDO: &str = "ROLLBACK TO SAVEPOINT lenticel";
/// Takes the place of a statement that has nothing left to do.
const NOTHING: &str = "SET lenticel.nothing = ''";
/// Fails in the server, which reports it in the way that fits the protocol at that point.
const REFUSAL: &str = "\"not supported through the Lenticel Data port\"";

/// Whether statements run in the transaction of a turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Between turns: transactions are the program's own.
    Direct,
    /// During a turn; the state the savepoint was left in.
    Turn(Point),
}

/// The savepoint after the last transaction of a program's connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Point {
    /// Not set: what ran before stays.
    Released,
    /// Still set, and what ran behind it stays.
    Set,
    /// Still set, and what ran behind it has to be undone.
    Failed,
}

impl Point {
    /// Statements that put the transaction in order, if there are any to run.
    pub(crate) const fn tidy(self) -> Option<&'static str> {
        match self {
            Self::Released | Self::Set => None,
            Self::Failed => Some(UNDO),
        }
    }
}

/// The two ways to run a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Protocol {
    Simple,
    Extended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    /// The server waits for the next statement.
    Ready,
    /// The program is sending the messages up to a `Sync`.
    Talking,
    /// The server is answering, and the program's next message can wait.
    Waiting(Protocol),
    /// The program is sending the data of a `COPY` that a simple query started.
    Copying,
}

/// Whether the statements that [`Translator::enter`] added have run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Entry {
    Awaited,
    Done,
}

/// Whether the connection is inside a transaction it began.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transaction {
    None,
    Open,
}

/// State of the server's transaction in the last `ReadyForQuery`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Health {
    Good,
    /// Only a rollback is accepted.
    Failed,
}

/// `ParseComplete` or `CloseComplete` that the server owes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ack {
    Asked,
    /// The program did not send the message this answers.
    Hidden,
}

/// End of a statement that the server owes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    Asked,
    Hidden,
    Begun,
    Committed,
    RolledBack,
    /// Shown to the program under this name.
    Named(&'static str),
}

#[derive(Debug, Clone)]
struct Prepared {
    name: String,
    kind: Kind,
}

/// One connection of the program, for as long as it lasts.
#[derive(Debug)]
pub(crate) struct Translator {
    /// Start of all its names in the shared session.
    prefix: String,
    names: u64,
    prepared: HashMap<Bytes, Prepared>,
    portals: HashMap<Bytes, Prepared>,
    mode: Mode,
    phase: Phase,
    transaction: Transaction,
    health: Health,
    point: Point,
    entry: Entry,
    acks: VecDeque<Ack>,
    ends: VecDeque<End>,
}

impl Translator {
    pub(crate) fn new(connection: i32) -> Self {
        Self {
            prefix: format!("lenticel_{connection}_"),
            names: 0,
            prepared: HashMap::new(),
            portals: HashMap::new(),
            mode: Mode::Direct,
            phase: Phase::Ready,
            transaction: Transaction::None,
            health: Health::Good,
            point: Point::Set,
            entry: Entry::Done,
            acks: VecDeque::new(),
            ends: VecDeque::new(),
        }
    }

    /// Takes over the shared session, which is left as `mode` says.
    pub(crate) fn enter(&mut self, mode: Mode, out: &mut BytesMut) -> io::Result<()> {
        self.mode = mode;
        self.phase = Phase::Ready;
        self.transaction = Transaction::None;
        self.health = Health::Good;
        self.point = Point::Set;
        let first = match mode {
            Mode::Direct => return Ok(()),
            Mode::Turn(Point::Released) => SET_POINT,
            Mode::Turn(Point::Set) => KEEP_AND_SET_POINT,
            Mode::Turn(Point::Failed) => UNDO,
        };
        self.entry = Entry::Awaited;
        query(first).write(out)
    }

    /// Whether to take the program's next message now.
    pub(crate) const fn listens(&self) -> bool {
        !matches!(self.phase, Phase::Waiting(_))
    }

    /// Whether another connection may use the shared session.
    pub(crate) fn is_done(&self) -> bool {
        self.phase == Phase::Ready
            && self.transaction == Transaction::None
            && self.entry == Entry::Done
    }

    /// How the savepoint was left.
    pub(crate) const fn point(&self) -> Point {
        self.point
    }

    /// Translates a message of the program.
    pub(crate) fn take_program(&mut self, frame: &Frame, out: &mut BytesMut) -> io::Result<()> {
        match frame.tag() {
            b'Q' => self.simple(frame, out),
            b'P' => self.parse(frame, out),
            b'B' => self.bind(frame, out),
            b'E' => self.execute(frame, out),
            b'D' | b'C' => self.describe_or_close(frame, out),
            b'S' => {
                self.phase = Phase::Waiting(Protocol::Extended);
                frame.write(out)
            }
            b'F' => {
                self.phase = Phase::Waiting(Protocol::Simple);
                frame.write(out)
            }
            b'c' | b'f' if self.phase == Phase::Copying => {
                self.phase = Phase::Waiting(Protocol::Simple);
                frame.write(out)
            }
            // Data of a COPY that failed already; the server would ignore it too.
            b'd' | b'c' | b'f' if self.phase == Phase::Ready => Ok(()),
            b'd' | b'c' | b'f' | b'H' => {
                if self.phase == Phase::Ready {
                    self.phase = Phase::Talking;
                }
                frame.write(out)
            }
            _ => Err(malformed("unknown message from the program")),
        }
    }

    /// Translates a message of the server; `None` keeps it from the program.
    pub(crate) fn take_server(&mut self, frame: Frame) -> io::Result<Option<Frame>> {
        if self.entry == Entry::Awaited {
            return self.enter_answer(&frame);
        }
        match frame.tag() {
            b'1' | b'3' => Ok((self.acks.pop_front() != Some(Ack::Hidden)).then_some(frame)),
            b'C' | b'I' | b's' => {
                let end = self.ends.pop_front().unwrap_or(End::Asked);
                Ok(self.finish(end, frame))
            }
            b'E' => {
                // The server skips everything up to the end of the query or the `Sync`.
                self.acks.clear();
                self.ends.clear();
                Ok(Some(frame))
            }
            b'G' => {
                self.phase = match self.phase {
                    Phase::Waiting(Protocol::Simple) => Phase::Copying,
                    // The server ignores a `Sync` sent before the data.
                    Phase::Waiting(Protocol::Extended)
                    | Phase::Ready
                    | Phase::Talking
                    | Phase::Copying => Phase::Talking,
                };
                Ok(Some(frame))
            }
            b'Z' => self.ready(&frame).map(Some),
            _ => Ok(Some(frame)),
        }
    }

    /// Ends what the program left unfinished; called again whenever [`Translator::listens`].
    pub(crate) fn abandon(&mut self, out: &mut BytesMut) -> io::Result<()> {
        match (self.phase, self.mode) {
            (Phase::Talking, _) => {
                Frame::of_texts(b'f', &[b"the program closed the connection"]).write(out)?;
                self.take_program(&Frame::new(b'S', Bytes::new()), out)
            }
            (Phase::Copying, _) => self.take_program(
                &Frame::of_texts(b'f', &[b"the program closed the connection"]),
                out,
            ),
            (Phase::Ready, Mode::Turn(_)) => {
                if self.transaction == Transaction::Open {
                    self.point = Point::Failed;
                }
                self.transaction = Transaction::None;
                Ok(())
            }
            (Phase::Ready, Mode::Direct) if self.transaction == Transaction::Open => {
                self.take_program(&query("ROLLBACK"), out)
            }
            (Phase::Ready | Phase::Waiting(_), _) => Ok(()),
        }
    }

    /// Whether the shared session keeps prepared statements for this connection.
    pub(crate) fn has_prepared(&self) -> bool {
        !self.prepared.is_empty()
    }

    /// Forgets the prepared statements, once the program has closed the connection.
    pub(crate) fn close_all(&mut self, out: &mut BytesMut) -> io::Result<()> {
        let prepared = mem::take(&mut self.prepared);
        for statement in prepared.values() {
            self.close(b'S', &statement.name, out)?;
        }
        self.take_program(&Frame::new(b'S', Bytes::new()), out)
    }

    fn enter_answer(&mut self, frame: &Frame) -> io::Result<Option<Frame>> {
        match frame.tag() {
            b'E' => Err(crate::dial::refused(frame)),
            b'Z' => {
                self.entry = Entry::Done;
                Ok(None)
            }
            _ => Ok(None),
        }
    }

    fn simple(&mut self, frame: &Frame, out: &mut BytesMut) -> io::Result<()> {
        self.phase = Phase::Waiting(Protocol::Simple);
        let (text, _) = frame.first_text()?;
        // A text in another encoding than UTF-8 can hold no statement that matters here
        // and still be split wrongly, so only ASCII is read from it.
        let readable = String::from_utf8_lossy(&text);
        let found = statements(&readable);
        if found
            .iter()
            .all(|statement| self.is_plain(statement.kind()))
        {
            let ends = found.len().max(1);
            self.ends.extend((0..ends).map(|_| End::Asked));
            return frame.write(out);
        }
        if str::from_utf8(&text).is_err() {
            return Err(malformed(
                "transaction statements in a text that is not UTF-8",
            ));
        }
        let mut translated = String::new();
        let mut left = found.len();
        for statement in found {
            left = left.saturating_sub(1);
            let (instead, end) = if self.is_plain(statement.kind()) {
                (statement.text(), End::Asked)
            } else {
                self.instead(statement.kind())
            };
            translated.push_str(instead);
            // On a line of its own, because the statement can end in a comment.
            translated.push_str("\n;");
            self.owe(end);
            if end == End::Committed && left > 0 {
                translated.push_str(SET_POINT);
                translated.push(';');
                self.ends.push_back(End::Hidden);
            }
        }
        query(&translated).write(out)
    }

    fn parse(&mut self, frame: &Frame, out: &mut BytesMut) -> io::Result<()> {
        self.phase = Phase::Talking;
        let (name, rest) = frame.first_text()?;
        let (text, types) = split_text(&rest)?;
        let kind = statements(&String::from_utf8_lossy(&text))
            .first()
            .map_or(Kind::Plain, |statement| statement.kind());
        let known = self.prepared.get(&name).map(|known| known.name.clone());
        let own = match known {
            Some(own) => {
                self.close(b'S', &own, out)?;
                own
            }
            None => self.new_name(),
        };
        let mut body = BytesMut::new();
        put_text(&mut body, own.as_bytes());
        if self.is_plain(kind) {
            put_text(&mut body, &text);
            body.put_slice(&types);
        } else {
            put_text(&mut body, self.instead(kind).0.as_bytes());
            body.put_u16(0);
        }
        self.acks.push_back(Ack::Asked);
        let _replaced = self.prepared.insert(name, Prepared { name: own, kind });
        Frame::new(b'P', body.freeze()).write(out)
    }

    fn bind(&mut self, frame: &Frame, out: &mut BytesMut) -> io::Result<()> {
        self.phase = Phase::Talking;
        let (portal, rest) = frame.first_text()?;
        let (name, values) = split_text(&rest)?;
        // An unknown name reaches the server, whose error the program expects.
        let statement = self
            .prepared
            .get(&name)
            .cloned()
            .unwrap_or_else(|| Prepared {
                name: "unknown".to_owned(),
                kind: Kind::Plain,
            });
        if statement.kind != Kind::Plain {
            // What stands for it depends on the moment, and it was parsed at another one.
            self.close(b'S', &statement.name, out)?;
            let text = match (self.is_plain(statement.kind), statement.kind) {
                (true, Kind::Begin) => "BEGIN",
                (true, Kind::Commit) => "COMMIT",
                (true, Kind::Rollback) => "ROLLBACK",
                (_, kind) => self.instead(kind).0,
            };
            let mut body = BytesMut::new();
            put_text(&mut body, statement.name.as_bytes());
            put_text(&mut body, text.as_bytes());
            body.put_u16(0);
            self.acks.push_back(Ack::Hidden);
            Frame::new(b'P', body.freeze()).write(out)?;
        }
        let own = if portal.is_empty() {
            String::new()
        } else {
            let known = self.portals.get(&portal).map(|known| known.name.clone());
            // A portal ends with its transaction, but the server's goes on.
            match known {
                Some(own) => {
                    self.close(b'P', &own, out)?;
                    own
                }
                None => self.new_name(),
            }
        };
        let mut body = BytesMut::new();
        put_text(&mut body, own.as_bytes());
        put_text(&mut body, statement.name.as_bytes());
        body.put_slice(&values);
        let bound = Prepared {
            name: own,
            kind: statement.kind,
        };
        let _replaced = self.portals.insert(portal, bound);
        Frame::new(b'B', body.freeze()).write(out)
    }

    fn execute(&mut self, frame: &Frame, out: &mut BytesMut) -> io::Result<()> {
        self.phase = Phase::Talking;
        let (portal, limit) = frame.first_text()?;
        let (own, kind) = self.portals.get(&portal).map_or_else(
            || ("unknown".to_owned(), Kind::Plain),
            |bound| (bound.name.clone(), bound.kind),
        );
        let end = if self.is_plain(kind) {
            End::Asked
        } else {
            self.instead(kind).1
        };
        self.owe(end);
        let mut body = BytesMut::new();
        put_text(&mut body, own.as_bytes());
        body.put_slice(&limit);
        Frame::new(b'E', body.freeze()).write(out)
    }

    fn describe_or_close(&mut self, frame: &Frame, out: &mut BytesMut) -> io::Result<()> {
        self.phase = Phase::Talking;
        let mut name = frame.body().clone();
        if name.is_empty() {
            return Err(malformed("message without a kind"));
        }
        let what = name.split_to(1);
        let (name, _) = split_text(&name)?;
        let names = match what.as_ref() {
            b"S" => &mut self.prepared,
            _ => &mut self.portals,
        };
        let known = if frame.tag() == b'C' {
            self.acks.push_back(Ack::Asked);
            names.remove(&name)
        } else {
            names.get(&name).cloned()
        };
        let own = known.map_or_else(|| "unknown".to_owned(), |known| known.name);
        let mut body = BytesMut::from(what.as_ref());
        put_text(&mut body, own.as_bytes());
        Frame::new(frame.tag(), body.freeze()).write(out)
    }

    /// Closes a statement (`S`) or portal (`P`) without the program noticing.
    fn close(&mut self, what: u8, name: &str, out: &mut BytesMut) -> io::Result<()> {
        self.acks.push_back(Ack::Hidden);
        let mut body = BytesMut::new();
        body.put_u8(what);
        put_text(&mut body, name.as_bytes());
        Frame::new(b'C', body.freeze()).write(out)
    }

    fn new_name(&mut self) -> String {
        self.names = self.names.wrapping_add(1);
        format!("{}{}", self.prefix, self.names)
    }

    /// Whether a statement of `kind` runs as it is.
    fn is_plain(&self, kind: Kind) -> bool {
        match kind {
            Kind::Plain => true,
            Kind::Begin | Kind::Commit | Kind::Rollback => self.mode == Mode::Direct,
            Kind::Forget | Kind::Unlisten | Kind::Refused => false,
        }
    }

    /// What runs instead of a statement that is not plain, and how its end is reported.
    const fn instead(&self, kind: Kind) -> (&'static str, End) {
        match (kind, self.health) {
            (Kind::Begin, _) => (NOTHING, End::Begun),
            (Kind::Commit, Health::Good) => (KEEP, End::Committed),
            // As the server does: a COMMIT ends a failed transaction by a rollback.
            (Kind::Commit, Health::Failed) | (Kind::Rollback, _) => (UNDO, End::RolledBack),
            (Kind::Forget, _) => (NOTHING, End::Named("DISCARD ALL")),
            (Kind::Unlisten, _) => (NOTHING, End::Named("UNLISTEN")),
            (Kind::Refused | Kind::Plain, _) => (REFUSAL, End::Asked),
        }
    }

    /// Expects `end`. The next statement finds a sound transaction if this one ended a failed one.
    fn owe(&mut self, end: End) {
        self.ends.push_back(end);
        if matches!(end, End::Committed | End::RolledBack) {
            self.health = Health::Good;
        }
    }

    fn finish(&mut self, end: End, frame: Frame) -> Option<Frame> {
        let name = match end {
            End::Asked => return Some(frame),
            End::Hidden => {
                self.point = Point::Set;
                return None;
            }
            End::Named(name) => name,
            End::Begun => {
                self.transaction = Transaction::Open;
                "BEGIN"
            }
            End::Committed => {
                self.transaction = Transaction::None;
                self.point = Point::Released;
                "COMMIT"
            }
            End::RolledBack => {
                self.transaction = Transaction::None;
                self.point = Point::Set;
                "ROLLBACK"
            }
        };
        Some(Frame::of_texts(b'C', &[name.as_bytes()]))
    }

    fn ready(&mut self, frame: &Frame) -> io::Result<Frame> {
        self.acks.clear();
        self.ends.clear();
        self.phase = Phase::Ready;
        let status = frame.body().first().copied();
        self.health = if status == Some(b'E') {
            Health::Failed
        } else {
            Health::Good
        };
        let shown = match self.mode {
            Mode::Direct => {
                self.transaction = if status == Some(b'I') {
                    Transaction::None
                } else {
                    Transaction::Open
                };
                return Ok(frame.clone());
            }
            Mode::Turn(_) if status == Some(b'I') => {
                return Err(malformed("the program ended the transaction of the turn"));
            }
            Mode::Turn(_) => self.shown_status()?,
        };
        Ok(Frame::new(b'Z', Bytes::from_static(shown)))
    }

    fn shown_status(&mut self) -> io::Result<&'static [u8]> {
        match (self.transaction, self.health) {
            (Transaction::Open, Health::Good) => Ok(b"T"),
            (Transaction::Open, Health::Failed) => Ok(b"E"),
            (Transaction::None, Health::Good) => Ok(b"I"),
            (Transaction::None, Health::Failed) if self.point == Point::Released => {
                Err(malformed("a statement failed right after a COMMIT"))
            }
            (Transaction::None, Health::Failed) => {
                self.point = Point::Failed;
                Ok(b"I")
            }
        }
    }
}

pub(crate) fn query(text: &str) -> Frame {
    Frame::of_texts(b'Q', &[text.as_bytes()])
}

fn put_text(body: &mut BytesMut, text: &[u8]) {
    body.put_slice(text);
    body.put_u8(0);
}

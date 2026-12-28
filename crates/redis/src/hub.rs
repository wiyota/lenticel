//! What all connections of the program share.

use std::collections::HashMap;
use std::io;
use std::sync::{Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use jiff::Timestamp;
use lenticel_core::{Generation, TurnId, TurnTrigger, without_now};
use sha1::Sha1;
use sha2::{Digest as _, Sha256};
use tokio::io::AsyncWriteExt as _;

use crate::dial::{Connection, Server};
use crate::script::{FENCED, Fence, Place, Shape, Step, Work, call};
use crate::wire::malformed;

type Digest = [u8; 32];

/// The turn that is open.
#[derive(Debug)]
struct Turn {
    number: u64,
    trigger: String,
    /// How often each command was sent in this turn.
    sent: HashMap<Digest, u32>,
}

/// The Redis port of one generation.
#[derive(Debug)]
pub(crate) struct Hub {
    server: Server,
    fence: Fence,
    turn: Mutex<Option<Turn>>,
    /// Scripts of the program by the digest that `EVALSHA` names.
    scripts: Mutex<HashMap<String, Bytes>>,
}

impl Hub {
    pub(crate) fn new(server: Server, name: &str, generation: Generation) -> Self {
        Self {
            server,
            fence: Fence::new(name, generation.get()),
            turn: Mutex::new(None),
            scripts: Mutex::new(HashMap::new()),
        }
    }

    /// Commands that arrive from now on belong to `turn`.
    pub(crate) fn open_turn(&self, turn: TurnId, trigger: &TurnTrigger) {
        *lock(&self.turn) = Some(Turn {
            number: turn.get(),
            trigger: hex(&identity(trigger)),
            sent: HashMap::new(),
        });
    }

    pub(crate) fn close_turn(&self) {
        *lock(&self.turn) = None;
    }

    pub(crate) async fn dial(&self) -> io::Result<Connection> {
        self.server.dial().await
    }

    /// Database that a connection starts with.
    pub(crate) const fn database(&self) -> &Bytes {
        self.server.database()
    }

    /// Makes the server refuse the commands of every earlier generation.
    pub(crate) async fn fence(&self) -> io::Result<()> {
        let (mut values, mut to) = self.dial().await?;
        let mut request = Vec::new();
        let nothing = Work::new(b"0", Shape::All, &[]);
        call(&mut request, &self.fence, &Place::nowhere(), nothing);
        to.write_all(&request).await?;
        let reply = values.expect().await?;
        if reply.starts_with(FENCED) {
            return Err(io::Error::other("another generation owns the Plot"));
        }
        if reply.starts_with(b"-") {
            return Err(malformed(&String::from_utf8_lossy(&reply)));
        }
        Ok(())
    }

    /// Appends the request for `work`, in the open turn if there is one.
    pub(crate) fn request(&self, out: &mut Vec<u8>, work: Work<'_>) {
        let place = self.place(work.database(), work.steps());
        call(out, &self.fence, &place, work);
    }

    fn place(&self, database: &[u8], steps: &[Step]) -> Place {
        let mut open = lock(&self.turn);
        let Some(turn) = open.as_mut() else {
            return Place::nowhere();
        };
        let digest = digest(database, steps);
        let sent = turn.sent.entry(digest).or_default();
        *sent = sent.saturating_add(1);
        let field = format!("{}:{sent}", hex(&digest));
        let place = Place::new(turn.number, &turn.trigger, field);
        drop(open);
        place
    }

    /// Remembers a script of the program.
    pub(crate) fn learn(&self, source: &Bytes) {
        let digest = hex(&Sha1::digest(source));
        let _known = lock(&self.scripts).insert(digest, source.clone());
    }

    /// The script with this digest, if the program has sent it before.
    pub(crate) fn script(&self, digest: &[u8]) -> Option<Bytes> {
        let digest = String::from_utf8_lossy(digest).to_ascii_lowercase();
        lock(&self.scripts).get(&digest).cloned()
    }
}

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// What makes two requests the same: everything but the current time.
fn digest(database: &[u8], steps: &[Step]) -> Digest {
    let now = Timestamp::now();
    let mut hash = Sha256::new();
    add(&mut hash, database);
    for step in steps {
        let count = step.words().count();
        add(&mut hash, count.to_string().as_bytes());
        for word in step.words() {
            add(&mut hash, &without_now(word, now));
        }
    }
    hash.finalize().into()
}

/// Names the event of a turn.
fn identity(trigger: &TurnTrigger) -> Digest {
    let mut hash = Sha256::new();
    match trigger {
        TurnTrigger::Upstream(cursor) => {
            add(&mut hash, b"upstream");
            add(&mut hash, cursor.session_epoch().to_string().as_bytes());
            add(&mut hash, cursor.cursor());
        }
        TurnTrigger::Internal(id) => {
            add(&mut hash, b"internal");
            add(&mut hash, id);
        }
        TurnTrigger::Job(id) => {
            add(&mut hash, b"job");
            add(&mut hash, id.as_bytes());
        }
        other => add(&mut hash, format!("{other:?}").as_bytes()),
    }
    hash.finalize().into()
}

/// Adds `bytes` with their length, so that no other sequence reads the same.
fn add(hash: &mut Sha256, bytes: &[u8]) {
    hash.update(bytes.len().to_string());
    hash.update(b":");
    hash.update(bytes);
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut text, byte| {
        // Writing to a string cannot fail.
        let _written: std::fmt::Result = write!(text, "{byte:02x}");
        text
    })
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::{digest, hex};
    use crate::command::Form;
    use crate::script::Step;

    fn command(words: &[&str]) -> Step {
        let words = words.iter();
        Step::Command(
            words
                .map(|word| Bytes::copy_from_slice(word.as_bytes()))
                .collect(),
            Form::Plain,
        )
    }

    #[test]
    fn commands_differ_by_words_and_database() {
        let one = digest(b"0", &[command(&["GET", "ab"])]);
        assert_eq!(one, digest(b"0", &[command(&["GET", "ab"])]));
        assert_ne!(one, digest(b"1", &[command(&["GET", "ab"])]));
        assert_ne!(one, digest(b"0", &[command(&["GETa", "b"])]));
        assert_ne!(
            digest(b"0", &[command(&["A", "B"]), command(&["C"])]),
            digest(b"0", &[command(&["A"]), command(&["B", "C"])])
        );
    }

    #[test]
    fn digests_are_written_in_lower_case() {
        assert_eq!(hex(&[0, 171, 255]), "00abff");
    }
}

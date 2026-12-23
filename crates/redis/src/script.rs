//! The script that carries commands out on the server.
//!
//! One script does everything, because only a script is atomic and can also keep a reply.

use std::borrow::Cow;

use bytes::Bytes;

use crate::command::Form;
use crate::wire::write;

const SCRIPT: &str = include_str!("script.lua");

/// What a runner that lost the Plot gets instead of a reply. Matches the script.
pub(crate) const FENCED: &[u8] = b"-LENTICELFENCED";

/// How many replies the program expects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Shape {
    One,
    /// An array, as for a transaction.
    All,
}

/// Which owner of the Plot sends commands, and where the server keeps what it knows of it.
#[derive(Debug, Clone)]
pub(crate) struct Fence {
    /// Key of the newest generation.
    owner: String,
    /// Key of the replies of the open turn.
    journal: String,
    generation: String,
}

impl Fence {
    pub(crate) fn new(name: &str, generation: u64) -> Self {
        Self {
            owner: format!("lenticel:{name}:generation"),
            journal: format!("lenticel:{name}:turn"),
            generation: generation.to_string(),
        }
    }
}

/// Where the reply of a command is kept.
#[derive(Debug, Clone)]
pub(crate) struct Place {
    turn: String,
    trigger: String,
    field: String,
}

impl Place {
    pub(crate) fn new(turn: u64, trigger: &str, field: String) -> Self {
        Self {
            turn: turn.to_string(),
            trigger: trigger.to_owned(),
            field,
        }
    }

    /// For commands that belong to no turn.
    pub(crate) fn nowhere() -> Self {
        Self::new(0, "", String::new())
    }
}

/// A command that a script can carry out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Step {
    /// The words of a command, and how to read its reply.
    Command(Vec<Bytes>, Form),
    /// A script of the program, with its keys and arguments and how many are keys.
    Script { source: Bytes, words: Vec<Bytes> },
}

impl Step {
    /// What makes it the same command as another.
    pub(crate) fn words(&self) -> impl Iterator<Item = &Bytes> {
        let (source, words) = match self {
            Self::Command(words, _) => (None, words),
            Self::Script { source, words } => (Some(source), words),
        };
        source.into_iter().chain(words)
    }
}

/// What the server is to do in one go.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Work<'a> {
    database: &'a [u8],
    shape: Shape,
    steps: &'a [Step],
}

impl<'a> Work<'a> {
    /// Carries out `steps` in `database`.
    pub(crate) const fn new(database: &'a [u8], shape: Shape, steps: &'a [Step]) -> Self {
        Self {
            database,
            shape,
            steps,
        }
    }

    pub(crate) const fn database(self) -> &'a [u8] {
        self.database
    }

    pub(crate) const fn steps(self) -> &'a [Step] {
        self.steps
    }
}

/// Appends the call that does `work` to `out`.
pub(crate) fn call(out: &mut Vec<u8>, fence: &Fence, place: &Place, work: Work<'_>) {
    let shape: &[u8] = match work.shape {
        Shape::One => b"one",
        Shape::All => b"all",
    };
    let mut theirs = Vec::new();
    let mut arguments: Vec<Cow<'_, [u8]>> = [
        fence.owner.as_bytes(),
        fence.generation.as_bytes(),
        fence.journal.as_bytes(),
        place.turn.as_bytes(),
        place.trigger.as_bytes(),
        place.field.as_bytes(),
        shape,
        work.database,
    ]
    .map(Cow::Borrowed)
    .into();
    for step in work.steps {
        let (how, given) = match step {
            Step::Command(command, Form::Plain) => ("plain".to_owned(), command),
            Step::Command(command, Form::Typed) => ("typed".to_owned(), command),
            Step::Command(command, Form::Numbers) => ("numbers".to_owned(), command),
            Step::Script { source, words } => (number(&mut theirs, source).to_string(), words),
        };
        arguments.push(Cow::Owned(how.into_bytes()));
        arguments.push(Cow::Owned(given.len().to_string().into_bytes()));
        arguments.extend(given.iter().map(|word| Cow::Borrowed(&**word)));
    }
    let source = with_scripts(&theirs);
    let head = [&b"EVAL"[..], &source, b"0"];
    let call: Vec<_> = head
        .into_iter()
        .chain(arguments.iter().map(|word| &**word))
        .collect();
    write(out, call);
}

/// Number of `source` among `scripts`, counted from 1.
fn number<'a>(scripts: &mut Vec<&'a [u8]>, source: &'a [u8]) -> usize {
    let known = scripts.iter().position(|script| *script == source);
    let index = known.unwrap_or_else(|| {
        scripts.push(source);
        scripts.len().saturating_sub(1)
    });
    index.saturating_add(1)
}

/// The script, with those of the program as functions. Their names for what they are
/// given are global variables, which a parameter of the same name hides.
fn with_scripts(theirs: &[&[u8]]) -> Vec<u8> {
    let mut source = b"local theirs = {".to_vec();
    for script in theirs {
        source.extend_from_slice(b"function(KEYS, ARGV) ");
        source.extend_from_slice(body(script));
        source.extend_from_slice(b"\nend,");
    }
    source.extend_from_slice(b"}\n");
    source.extend_from_slice(SCRIPT.as_bytes());
    source
}

/// A script without the first line that names its engine.
fn body(script: &[u8]) -> &[u8] {
    if script.starts_with(b"#!") {
        let line = script.iter().position(|byte| *byte == b'\n');
        return line.and_then(|end| script.get(end..)).unwrap_or_default();
    }
    script
}

#[cfg(test)]
mod tests {
    use super::{body, number};

    #[test]
    fn each_script_is_sent_once() {
        let mut scripts = Vec::new();
        let numbers = [b"a", b"b", b"a"].map(|source| number(&mut scripts, source));
        assert_eq!(numbers, [1, 2, 1]);
        assert_eq!(scripts, [b"a", b"b"]);
    }

    #[test]
    fn the_line_that_names_the_engine_is_left_out() {
        assert_eq!(body(b"#!lua flags=no-writes\nreturn 1"), b"\nreturn 1");
        assert_eq!(body(b"return '#!'"), b"return '#!'");
        assert_eq!(body(b"#!lua"), b"");
    }
}

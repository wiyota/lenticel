//! Finds the statements in a query text that a turn must not let through as they are.

/// What a statement does to the transaction or the session it runs in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Begin,
    Commit,
    Rollback,
    /// `DISCARD ALL` or `DEALLOCATE ALL`: drops prepared statements, also those of other connections.
    Forget,
    /// `UNLISTEN`: there is nothing to end, because `LISTEN` is refused.
    Unlisten,
    /// Cannot work through the shared session.
    Refused,
    /// Runs as it is.
    Plain,
}

/// One statement of a query text, without the semicolon that ends it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Statement<'a> {
    text: &'a str,
    kind: Kind,
}

impl<'a> Statement<'a> {
    pub(crate) const fn text(self) -> &'a str {
        self.text
    }

    pub(crate) const fn kind(self) -> Kind {
        self.kind
    }
}

/// Splits `sql` where the server does. Pieces without a word are left out.
pub(crate) fn statements(sql: &str) -> Vec<Statement<'_>> {
    let mut found = Vec::new();
    let mut rest = sql;
    while !rest.is_empty() {
        let (text, words, after) = first_statement(rest);
        if !words.is_empty() {
            let kind = classify(&words);
            found.push(Statement { text, kind });
        }
        rest = after;
    }
    found
}

/// Words kept of a statement: enough for every form [`classify`] tells apart.
const WORDS: usize = 5;

fn classify(words: &[String]) -> Kind {
    let words: Vec<&str> = words.iter().map(String::as_str).collect();
    match *words.as_slice() {
        ["begin", ..] | ["start", "transaction", ..] => Kind::Begin,
        ["commit" | "rollback", "prepared", ..]
        | ["prepare", "transaction", ..]
        | ["listen", ..] => Kind::Refused,
        ["commit" | "end" | "rollback" | "abort", ref options @ ..] => {
            let options = match *options {
                ["work" | "transaction", ref after @ ..] => after,
                _ => options,
            };
            match (words.first(), options) {
                (_, ["and", "chain", ..]) => Kind::Refused,
                (Some(&"commit" | &"end"), _) => Kind::Commit,
                // Goes to a savepoint of the program's own.
                (_, ["to", ..]) => Kind::Plain,
                _ => Kind::Rollback,
            }
        }
        ["discard" | "deallocate", "all"] | ["deallocate", "prepare", "all"] => Kind::Forget,
        ["unlisten", ..] => Kind::Unlisten,
        _ => Kind::Plain,
    }
}

/// The text up to the first semicolon, its first [`WORDS`] words, and the text after.
fn first_statement(sql: &str) -> (&str, Vec<String>, &str) {
    let mut words: Vec<String> = Vec::new();
    let mut previous = String::new();
    let mut rest = sql;
    while let Some(next) = rest.chars().next() {
        if next == ';' {
            let text = sql.strip_suffix(rest).unwrap_or(sql);
            return (text, words, rest.strip_prefix(';').unwrap_or_default());
        }
        let (token, after) = token(rest, next);
        if next.is_alphabetic() || next == '_' {
            let word = token.to_lowercase();
            // The body of an SQL function holds semicolons, and its `END` ends no transaction.
            if word == "atomic" && previous == "begin" {
                return (sql, words, "");
            }
            if words.len() < WORDS {
                words.push(word.clone());
            }
            previous = word;
        } else if !next.is_whitespace() && !is_comment(token) {
            previous.clear();
            // Punctuation takes a place too, so that `end = 1` is not an `END`.
            if words.len() < WORDS {
                words.push(next.to_string());
            }
        }
        rest = after;
    }
    (sql, words, "")
}

fn is_comment(token: &str) -> bool {
    token.starts_with("--") || token.starts_with("/*")
}

/// Splits `rest`, which starts with `next`, after its first token.
fn token(rest: &str, next: char) -> (&str, &str) {
    let length = match next {
        '\'' => quoted(rest, '\'', Escapes::None),
        '"' => quoted(rest, '"', Escapes::None),
        'e' | 'E' if rest.get(1..2) == Some("'") => rest
            .get(1..)
            .map_or(rest.len(), |text| quoted(text, '\'', Escapes::Backslash))
            .saturating_add(1),
        '$' => dollar_quoted(rest).unwrap_or(1),
        '-' if rest.starts_with("--") => rest.find('\n').unwrap_or(rest.len()),
        '/' if rest.starts_with("/*") => comment(rest),
        _ if is_word(next) => rest.find(|c| !is_word(c)).unwrap_or(rest.len()),
        _ => next.len_utf8(),
    };
    rest.split_at_checked(length).unwrap_or((rest, ""))
}

fn is_word(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '$'
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Escapes {
    None,
    Backslash,
}

/// Length of the quoted text at the start; a doubled quote reads as two adjoining texts.
fn quoted(text: &str, quote: char, escapes: Escapes) -> usize {
    let mut chars = text.char_indices().skip(1);
    while let Some((at, c)) = chars.next() {
        if c == quote {
            return at.saturating_add(1);
        }
        if c == '\\' && escapes == Escapes::Backslash {
            let _escaped = chars.next();
        }
    }
    text.len()
}

/// Length of a `$tag$ … $tag$` text, or `None` if `$` starts something else, such as `$1`.
fn dollar_quoted(text: &str) -> Option<usize> {
    let inner = text.strip_prefix('$')?;
    let (tag, _) = inner.split_once('$')?;
    if tag.starts_with(|c: char| c.is_ascii_digit()) || !tag.chars().all(is_word) {
        return None;
    }
    let opening = tag.len().checked_add(2)?;
    let (delimiter, body) = text.split_at_checked(opening)?;
    let end = body.find(delimiter).map_or(text.len(), |at| {
        opening.saturating_add(at).saturating_add(opening)
    });
    Some(end)
}

/// Length of a comment, in which comments can nest.
fn comment(text: &str) -> usize {
    let mut depth = 0_usize;
    let mut at = 0_usize;
    while let Some(rest) = text.get(at..).filter(|rest| !rest.is_empty()) {
        let step = if rest.starts_with("/*") {
            depth = depth.saturating_add(1);
            2
        } else if rest.starts_with("*/") {
            depth = depth.saturating_sub(1);
            2
        } else {
            rest.chars().next().map_or(1, char::len_utf8)
        };
        at = at.saturating_add(step);
        if depth == 0 {
            return at;
        }
    }
    text.len()
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn kinds(sql: &str) -> Vec<Kind> {
        statements(sql).iter().map(|found| found.kind).collect()
    }

    #[test]
    fn transaction_statements_are_told_apart() {
        for (sql, kind) in [
            ("BEGIN;", Kind::Begin),
            (
                "begin isolation level repeatable read read only",
                Kind::Begin,
            ),
            ("START TRANSACTION", Kind::Begin),
            ("/* a; b */ COMMIT -- done;", Kind::Commit),
            ("END", Kind::Commit),
            ("commit work and no chain", Kind::Commit),
            ("COMMIT AND CHAIN", Kind::Refused),
            ("rollback transaction and chain", Kind::Refused),
            ("ROLLBACK", Kind::Rollback),
            ("ABORT", Kind::Rollback),
            ("ROLLBACK TO SAVEPOINT s1", Kind::Plain),
            ("ROLLBACK WORK TO s1", Kind::Plain),
            ("COMMIT PREPARED 'x'", Kind::Refused),
            ("PREPARE TRANSACTION 'x'", Kind::Refused),
            ("PREPARE p AS SELECT 1", Kind::Plain),
            ("LISTEN jobs", Kind::Refused),
            ("UNLISTEN *", Kind::Unlisten),
            ("DISCARD ALL", Kind::Forget),
            ("DISCARD TEMP", Kind::Plain),
            ("DEALLOCATE PREPARE ALL", Kind::Forget),
            ("DEALLOCATE x", Kind::Plain),
        ] {
            assert_eq!(kinds(sql), [kind], "{sql}");
        }
    }

    #[test]
    fn semicolons_inside_a_token_split_nothing() {
        for sql in [
            "SELECT 'a;COMMIT', \"b;COMMIT\"",
            "SELECT E'it\\'s;COMMIT', 'it''s;COMMIT'",
            "DO $$ BEGIN; COMMIT; END $$",
            "DO $a$ $$;COMMIT;$$ $b$; $a$",
            "SELECT $1; -- COMMIT;",
            "SELECT 1 /* ; /* ; */ COMMIT; */",
            "CREATE FUNCTION f() RETURNS int BEGIN ATOMIC SELECT 1; END; COMMIT",
            "SELECT 'open;COMMIT",
        ] {
            assert_eq!(kinds(sql), [Kind::Plain], "{sql}");
        }
    }

    #[test]
    fn texts_come_back_as_they_were() {
        let found = statements(" begin ; ; insert into t values (';') ;end;");
        let texts: Vec<_> = found.iter().map(|one| one.text).collect();
        assert_eq!(
            texts,
            [" begin ", " insert into t values (';') ", "end"],
            "three statements"
        );
    }

    proptest! {
        #[test]
        fn any_text_is_split_without_loss(sql in "[ a;'\"$\\\\*/eE\\-\n1あ]{0,40}") {
            let mut rest = sql.as_str();
            for statement in statements(&sql) {
                let at = rest.find(statement.text);
                prop_assert!(at.is_some(), "in order");
                rest = rest.get(at.unwrap_or(0)..).and_then(|r| r.strip_prefix(statement.text)).unwrap_or("");
            }
            prop_assert!(!rest.contains('あ') || rest.contains(['\'', '"', '$', '*', '-']), "a word was dropped");
        }
    }
}

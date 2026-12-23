//! What a command means for the proxy.

use bytes::Bytes;

/// How a command is carried out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// With a record of its reply.
    Data,
    /// `EVAL`: with a record, by its source.
    Script,
    /// `EVALSHA`: the same, by the digest of the source.
    ScriptByDigest,
    /// Sent as it is, because it is about the connection or the server, or waits.
    Connection,
    /// `SCRIPT`, one of which tells the source of a script.
    Scripts,
    /// `SELECT` of another database.
    Select,
    /// The proxy itself logs in.
    LogIn,
    /// `HELLO`, which can also log in.
    Hello,
    /// Starts or ends messages, which are its only replies.
    Listen,
    /// The server sends what it wants from now on.
    Monitor,
    Watch,
    Unwatch,
    Multi,
    Exec,
    Discard,
    /// Would undo what the proxy did to the connection.
    Refused,
}

impl Kind {
    /// Reads the name of the command, and what else decides.
    pub(crate) fn of(command: &[Bytes]) -> Self {
        let name = command.first().map(|name| name.to_ascii_uppercase());
        match name.as_deref().unwrap_or_default() {
            b"EVAL" | b"EVAL_RO" => Self::Script,
            b"EVALSHA" | b"EVALSHA_RO" => Self::ScriptByDigest,
            b"SCRIPT" => Self::Scripts,
            b"SELECT" => Self::Select,
            b"AUTH" => Self::LogIn,
            b"HELLO" => Self::Hello,
            b"MONITOR" => Self::Monitor,
            b"SUBSCRIBE" | b"PSUBSCRIBE" | b"SSUBSCRIBE" | b"UNSUBSCRIBE" | b"PUNSUBSCRIBE"
            | b"SUNSUBSCRIBE" => Self::Listen,
            b"WATCH" => Self::Watch,
            b"UNWATCH" => Self::Unwatch,
            b"MULTI" => Self::Multi,
            b"EXEC" => Self::Exec,
            b"DISCARD" => Self::Discard,
            b"RESET" | b"SYNC" | b"PSYNC" => Self::Refused,
            b"XREAD" | b"XREADGROUP" if waits(command) => Self::Connection,
            b"ACL" | b"ASKING" | b"BGREWRITEAOF" | b"BGSAVE" | b"BLMOVE" | b"BLMPOP" | b"BLPOP"
            | b"BRPOP" | b"BRPOPLPUSH" | b"BZMPOP" | b"BZPOPMAX" | b"BZPOPMIN" | b"CLIENT"
            | b"CLUSTER" | b"COMMAND" | b"CONFIG" | b"DEBUG" | b"ECHO" | b"FAILOVER" | b"FCALL"
            | b"FCALL_RO" | b"FUNCTION" | b"INFO" | b"LATENCY" | b"MEMORY" | b"MODULE"
            | b"PING" | b"QUIT" | b"READONLY" | b"READWRITE" | b"REPLICAOF" | b"ROLE" | b"SAVE"
            | b"SHUTDOWN" | b"SLAVEOF" | b"SLOWLOG" | b"WAIT" | b"WAITAOF" => Self::Connection,
            _ => Self::Data,
        }
    }

    /// Whether a transaction can contain it.
    pub(crate) const fn fits_transaction(self) -> bool {
        matches!(self, Self::Data | Self::Script | Self::ScriptByDigest)
    }
}

/// Version of the protocol that a connection speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Version {
    Two,
    Three,
}

/// How a reply has to be read so that the program gets the types it expects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Form {
    /// It has the same types in both versions.
    Plain,
    /// It contains maps, sets or numbers with a fraction, and always has all elements.
    Typed,
    /// All of its strings are numbers with a fraction, and elements can be missing.
    Numbers,
}

impl Form {
    pub(crate) fn of(command: &[Bytes], version: Version) -> Self {
        if version == Version::Two {
            return Self::Plain;
        }
        let name = command.first().map(|name| name.to_ascii_uppercase());
        match name.as_deref().unwrap_or_default() {
            b"GEOPOS" | b"ZMSCORE" => Self::Numbers,
            b"GEORADIUS"
            | b"GEORADIUSBYMEMBER"
            | b"GEORADIUSBYMEMBER_RO"
            | b"GEORADIUS_RO"
            | b"GEOSEARCH"
            | b"HGETALL"
            | b"HRANDFIELD"
            | b"LCS"
            | b"SDIFF"
            | b"SINTER"
            | b"SMEMBERS"
            | b"SPOP"
            | b"SUNION"
            | b"XINFO"
            | b"XREAD"
            | b"XREADGROUP"
            | b"ZADD"
            | b"ZDIFF"
            | b"ZINCRBY"
            | b"ZINTER"
            | b"ZMPOP"
            | b"ZPOPMAX"
            | b"ZPOPMIN"
            | b"ZRANDFIELD"
            | b"ZRANGE"
            | b"ZRANGEBYSCORE"
            | b"ZRANK"
            | b"ZREVRANGE"
            | b"ZREVRANGEBYSCORE"
            | b"ZREVRANK"
            | b"ZSCORE"
            | b"ZUNION" => Self::Typed,
            _ => Self::Plain,
        }
    }
}

/// Whether a command to read a stream waits for entries. `STREAMS` ends the options.
fn waits(command: &[Bytes]) -> bool {
    command
        .iter()
        .take_while(|word| !word.eq_ignore_ascii_case(b"STREAMS"))
        .any(|word| word.eq_ignore_ascii_case(b"BLOCK"))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::Kind;

    fn kind(command: &str) -> Kind {
        let words: Vec<_> = command
            .split(' ')
            .map(|word| Bytes::copy_from_slice(word.as_bytes()))
            .collect();
        Kind::of(&words)
    }

    #[test]
    fn names_are_read_in_any_case() {
        assert_eq!(kind("get a"), Kind::Data);
        assert_eq!(kind("evalSha a 0"), Kind::ScriptByDigest);
        assert_eq!(kind("Ping"), Kind::Connection);
        assert_eq!(kind("a.new.command x"), Kind::Data);
        assert_eq!(Kind::of(&[]), Kind::Data);
    }

    #[test]
    fn only_waiting_reads_of_a_stream_are_not_recorded() {
        assert_eq!(kind("XREAD COUNT 2 STREAMS block 0"), Kind::Data);
        assert_eq!(kind("XREAD block 0 STREAMS a 0"), Kind::Connection);
    }
}

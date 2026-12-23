//! The runner's end of the control protocol in `hooks/node/README.md`.

use std::fmt::Write as _;
use std::net::SocketAddr;
use std::{fmt, io};

use lenticel_core::TurnId;
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader, Lines};
use tokio::net::TcpListener;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

/// What the program reports about its turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Report {
    /// The program's hook is there.
    Connected,
    /// Events that arrive from now on belong to this turn.
    Begun(u64),
    /// Everything the turn started is over.
    Idle(u64),
}

impl Report {
    fn read(line: &str) -> Option<Self> {
        let (verb, turn) = line.split_once(' ')?;
        let turn = turn.parse().ok()?;
        match verb {
            "begun" => Some(Self::Begun(turn)),
            "idle" => Some(Self::Idle(turn)),
            _ => None,
        }
    }
}

/// What the random values of a turn are drawn from.
///
/// It is the same each time an event is delivered, so that the program asks for
/// the same things again. Programs also draw secrets, so it is one itself.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Seed([u8; 32]);

impl Seed {
    /// The seed for `event` of the bot with `token`.
    pub(crate) fn of(token: &str, event: &[u8]) -> Self {
        let digest = Sha256::new()
            .chain_update("lenticel seed")
            .chain_update(Sha256::digest(token))
            .chain_update(event)
            .finalize();
        Self(digest.into())
    }

    fn hex(self) -> String {
        self.0.iter().fold(String::new(), |mut hex, byte| {
            let _infallible = write!(hex, "{byte:02x}");
            hex
        })
    }
}

impl fmt::Debug for Seed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Seed(..)")
    }
}

/// The control connection of one program, before and after it connected.
#[derive(Debug)]
pub(crate) struct Control {
    listener: TcpListener,
    address: SocketAddr,
    connection: Option<(Lines<BufReader<OwnedReadHalf>>, OwnedWriteHalf)>,
}

impl Control {
    pub(crate) async fn listen() -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        Ok(Self {
            address: listener.local_addr()?,
            listener,
            connection: None,
        })
    }

    pub(crate) const fn address(&self) -> SocketAddr {
        self.address
    }

    pub(crate) const fn is_connected(&self) -> bool {
        self.connection.is_some()
    }

    /// Waits for the program to connect, then for its next report. Can be cancelled.
    pub(crate) async fn next(&mut self) -> io::Result<Report> {
        loop {
            let Some((lines, _)) = &mut self.connection else {
                let (stream, _address) = self.listener.accept().await?;
                stream.set_nodelay(true)?;
                let (reader, writer) = stream.into_split();
                self.connection = Some((BufReader::new(reader).lines(), writer));
                return Ok(Report::Connected);
            };
            let line = lines
                .next_line()
                .await?
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            if let Some(report) = Report::read(&line) {
                return Ok(report);
            }
            tracing::warn!(line, "unknown report from the program");
        }
    }

    pub(crate) async fn begin(&mut self, turn: TurnId, seed: Seed) -> io::Result<()> {
        self.say(&format!("begin {} {}", turn.get(), seed.hex()))
            .await
    }

    pub(crate) async fn wait(&mut self, turn: u64) -> io::Result<()> {
        self.say(&format!("wait {turn}")).await
    }

    async fn say(&mut self, line: &str) -> io::Result<()> {
        let (_, writer) = self
            .connection
            .as_mut()
            .ok_or(io::ErrorKind::NotConnected)?;
        writer.write_all(format!("{line}\n").as_bytes()).await
    }
}

#[cfg(test)]
mod tests {
    use super::Seed;

    #[test]
    fn a_seed_belongs_to_one_event_of_one_bot() {
        let seed = Seed::of("token", b"event");
        assert_eq!(seed, Seed::of("token", b"event"));
        assert_ne!(seed, Seed::of("token", b"another"));
        assert_ne!(seed, Seed::of("another", b"event"));
        assert_eq!(seed.hex().len(), 64);
        assert_eq!(format!("{seed:?}"), "Seed(..)");
    }
}

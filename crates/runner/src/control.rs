//! The runner's end of the control protocol in `hooks/node/README.md`.

use std::io;
use std::net::SocketAddr;

use lenticel_core::TurnId;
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

    pub(crate) async fn begin(&mut self, turn: TurnId) -> io::Result<()> {
        self.say("begin", turn.get()).await
    }

    pub(crate) async fn wait(&mut self, turn: u64) -> io::Result<()> {
        self.say("wait", turn).await
    }

    async fn say(&mut self, verb: &str, turn: u64) -> io::Result<()> {
        let (_, writer) = self
            .connection
            .as_mut()
            .ok_or(io::ErrorKind::NotConnected)?;
        writer
            .write_all(format!("{verb} {turn}\n").as_bytes())
            .await
    }
}

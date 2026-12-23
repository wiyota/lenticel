//! One connection of the program.

use std::io;

use bytes::Bytes;
use tokio::io::{AsyncWrite, AsyncWriteExt as _, BufWriter, ReadHalf, WriteHalf, copy, split};
use tokio::net::TcpStream;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

use crate::command::{Form, Kind, Version};
use crate::dial::{AnyStream, Replies};
use crate::hub::Hub;
use crate::script::{FENCED, Shape, Step, Work};
use crate::wire::{Values, malformed, words, write};

const OK: &[u8] = b"+OK\r\n";
const QUEUED: &[u8] = b"+QUEUED\r\n";
/// Start of the reply of a transaction with one command.
const ONE: &[u8] = b"*1\r\n";
/// Start of what the server sends unasked in version 3 of the protocol.
const MESSAGE: &[u8] = b">";

/// Where the next reply to the program comes from.
#[derive(Debug, PartialEq, Eq)]
enum Reply {
    /// The proxy.
    Own(Bytes),
    /// The server.
    Server,
    /// Nowhere: the server answers a command that is not the program's.
    Skipped,
    /// The server, as the only reply inside of a transaction.
    Wrapped,
    /// The server, which from then on sends what it wants.
    Everything,
}

/// Whether the program collects the commands of a transaction.
#[derive(Debug, PartialEq, Eq)]
enum Transaction {
    None,
    Collecting(Vec<Step>),
    /// It contains a command that cannot be part of one.
    Broken,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Watching {
    No,
    Yes,
}

/// Reads the commands of the program, and sends them on.
struct Requests<'hub> {
    hub: &'hub Hub,
    replies: UnboundedSender<Reply>,
    version: Version,
    database: Bytes,
    transaction: Transaction,
    watching: Watching,
    /// What is still to be sent to the server.
    out: Vec<u8>,
}

/// Serves a connection of the program until either side closes it.
pub(crate) async fn serve(hub: &Hub, stream: TcpStream) {
    if let Err(error) = connect(hub, stream).await {
        tracing::warn!(%error, "a connection to Redis ended");
    }
}

async fn connect(hub: &Hub, stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let (server, to_server) = hub.dial().await?;
    let (from, to) = split(stream);
    let (replies, queue) = unbounded_channel();
    let requests = Requests {
        hub,
        replies,
        version: Version::Two,
        database: hub.database().clone(),
        transaction: Transaction::None,
        watching: Watching::No,
        out: Vec::new(),
    };
    tokio::select! {
        ended = requests.forward(from, to_server) => ended,
        ended = answer(queue, server, to) => ended,
    }
}

impl Requests<'_> {
    async fn forward(
        mut self,
        from: ReadHalf<TcpStream>,
        mut server: WriteHalf<AnyStream>,
    ) -> io::Result<()> {
        let mut commands = Values::new(from);
        while let Some(command) = commands.next().await? {
            let listens = self.take(&command)?;
            server.write_all(&self.out).await?;
            server.flush().await?;
            self.out.clear();
            if listens == Listens::Yes {
                let (read, rest) = commands.split();
                server.write_all(read).await?;
                server.flush().await?;
                let _bytes = copy(rest, &mut server).await?;
                return Ok(());
            }
        }
        Ok(())
    }

    /// Decides about one command, and says whether the server speaks unasked from now on.
    fn take(&mut self, sent: &Bytes) -> io::Result<Listens> {
        let command = words(sent.clone())?;
        let kind = Kind::of(&command);
        if self.transaction != Transaction::None
            && !matches!(kind, Kind::Exec | Kind::Discard | Kind::Multi)
        {
            self.collect(kind, command)?;
            return Ok(Listens::No);
        }
        match kind {
            Kind::Data | Kind::Script | Kind::ScriptByDigest => {
                if let Some(step) = self.step(kind, command)? {
                    self.run(Shape::One, &[step])?;
                }
            }
            Kind::Connection => self.pass(sent, Reply::Server)?,
            Kind::Scripts => {
                if let [_, load, source] = &*command
                    && load.eq_ignore_ascii_case(b"LOAD")
                {
                    self.hub.learn(source);
                }
                self.pass(sent, Reply::Server)?;
            }
            Kind::Select => {
                if let [_, database] = &*command
                    && database.iter().all(u8::is_ascii_digit)
                {
                    self.database = database.clone();
                }
                self.pass(sent, Reply::Server)?;
            }
            Kind::LogIn => self.reply(OK)?,
            Kind::Hello => self.hello(&command)?,
            // In version 3, messages and replies can be told apart.
            Kind::Listen if self.version == Version::Three => self.out.extend_from_slice(sent),
            Kind::Listen | Kind::Monitor => {
                self.pass(sent, Reply::Everything)?;
                return Ok(Listens::Yes);
            }
            Kind::Watch => {
                self.watching = Watching::Yes;
                self.pass(sent, Reply::Server)?;
            }
            Kind::Unwatch => {
                self.watching = Watching::No;
                self.pass(sent, Reply::Server)?;
            }
            Kind::Multi | Kind::Exec | Kind::Discard => self.transaction(kind)?,
            Kind::Refused => self.reply(b"-ERR Lenticel does not pass this command on\r\n")?,
        }
        Ok(Listens::No)
    }

    /// Starts or ends a transaction.
    fn transaction(&mut self, kind: Kind) -> io::Result<()> {
        if kind == Kind::Multi {
            if self.transaction != Transaction::None {
                return self.reply(b"-ERR MULTI calls can not be nested\r\n");
            }
            self.transaction = Transaction::Collecting(Vec::new());
            return self.reply(OK);
        }
        let ended = std::mem::replace(&mut self.transaction, Transaction::None);
        match (kind, ended) {
            (Kind::Exec, Transaction::Collecting(steps)) => self.run(Shape::All, &steps),
            (Kind::Exec, Transaction::None) => self.reply(b"-ERR EXEC without MULTI\r\n"),
            (_, Transaction::None) => self.reply(b"-ERR DISCARD without MULTI\r\n"),
            (Kind::Exec, Transaction::Broken) => {
                self.stop_watching(Reply::Own(Bytes::from_static(
                    b"-EXECABORT Transaction discarded because of previous errors.\r\n",
                )))
            }
            (_, Transaction::Broken | Transaction::Collecting(_)) => {
                self.stop_watching(Reply::Own(Bytes::from_static(OK)))
            }
        }
    }

    /// Ends a transaction that is not carried out.
    fn stop_watching(&mut self, reply: Reply) -> io::Result<()> {
        if self.watching == Watching::Yes {
            write(&mut self.out, [&b"UNWATCH"[..]]);
            self.watching = Watching::No;
            self.expect(Reply::Skipped)?;
        }
        self.expect(reply)
    }

    fn collect(&mut self, kind: Kind, command: Vec<Bytes>) -> io::Result<()> {
        if !kind.fits_transaction() {
            self.transaction = Transaction::Broken;
            return self.reply(b"-ERR Lenticel does not take this command in a transaction\r\n");
        }
        let Some(step) = self.step(kind, command)? else {
            self.transaction = Transaction::Broken;
            return Ok(());
        };
        if let Transaction::Collecting(steps) = &mut self.transaction {
            steps.push(step);
        }
        self.reply(QUEUED)
    }

    /// What a script has to do for `command`; `None` if the program got an error instead.
    fn step(&self, kind: Kind, mut command: Vec<Bytes>) -> io::Result<Option<Step>> {
        if !matches!(kind, Kind::Script | Kind::ScriptByDigest) {
            let form = Form::of(&command, self.version);
            return Ok(Some(Step::Command(command, form)));
        }
        if command.len() < 3 {
            self.reply(b"-ERR wrong number of arguments for a script\r\n")?;
            return Ok(None);
        }
        let words = command.split_off(2);
        let named = command.pop().unwrap_or_default();
        let source = if kind == Kind::Script {
            self.hub.learn(&named);
            Some(named)
        } else {
            self.hub.script(&named)
        };
        if source.is_none() {
            // Clients then send the source.
            self.reply(b"-NOSCRIPT No matching script. Please use EVAL.\r\n")?;
        }
        Ok(source.map(|source| Step::Script { source, words }))
    }

    /// Has the server carry out `steps`.
    fn run(&mut self, shape: Shape, steps: &[Step]) -> io::Result<()> {
        let work = Work::new(&self.database, shape, steps);
        if shape == Shape::All && self.watching == Watching::Yes {
            // Only the server knows whether a watched key has changed.
            self.watching = Watching::No;
            write(&mut self.out, [&b"MULTI"[..]]);
            self.hub.request(&mut self.out, work);
            write(&mut self.out, [&b"EXEC"[..]]);
            return self.expect(Reply::Wrapped);
        }
        self.hub.request(&mut self.out, work);
        self.expect(Reply::Server)
    }

    /// Greets without the program's password.
    fn hello(&mut self, command: &[Bytes]) -> io::Result<()> {
        let (asked, mut options) = match command {
            [_, asked, options @ ..] => (Some(asked), options),
            _ => (None, &[][..]),
        };
        match asked.map(|version| &**version) {
            Some(b"2") => self.version = Version::Two,
            Some(b"3") => self.version = Version::Three,
            Some(_) => return self.reply(b"-NOPROTO unsupported protocol version\r\n"),
            None => {}
        }
        let mut greeting = vec![&b"HELLO"[..]];
        greeting.extend(asked.map(|version| &**version));
        while let [option, rest @ ..] = options {
            options = if option.eq_ignore_ascii_case(b"AUTH") {
                rest.get(2..).unwrap_or_default()
            } else {
                greeting.push(option);
                rest
            };
        }
        write(&mut self.out, greeting);
        self.expect(Reply::Server)
    }

    fn pass(&mut self, sent: &[u8], reply: Reply) -> io::Result<()> {
        self.out.extend_from_slice(sent);
        self.expect(reply)
    }

    fn reply(&self, text: &'static [u8]) -> io::Result<()> {
        self.expect(Reply::Own(Bytes::from_static(text)))
    }

    fn expect(&self, reply: Reply) -> io::Result<()> {
        self.replies
            .send(reply)
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))
    }
}

/// Whether the server sends messages that no command asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Listens {
    No,
    Yes,
}

/// Gives the program its replies in the order of its commands, and messages as they come.
async fn answer(
    mut queue: UnboundedReceiver<Reply>,
    mut server: Replies,
    to: WriteHalf<TcpStream>,
) -> io::Result<()> {
    let mut to = BufWriter::new(to);
    loop {
        let reply = tokio::select! {
            biased;
            reply = queue.recv() => reply,
            message = server.expect() => {
                to.write_all(&message?).await?;
                to.flush().await?;
                continue;
            }
        };
        match reply {
            None => return Ok(()),
            Some(Reply::Own(own)) => to.write_all(&own).await?,
            Some(Reply::Server) => {
                let theirs = own(next(&mut server, &mut to).await?)?;
                to.write_all(&theirs).await?;
            }
            Some(Reply::Skipped) => drop(next(&mut server, &mut to).await?),
            Some(Reply::Wrapped) => {
                let inside = unwrap(&mut server, &mut to).await?;
                to.write_all(&inside).await?;
            }
            Some(Reply::Everything) => {
                to.flush().await?;
                return listen(server, to).await;
            }
        }
        if queue.is_empty() {
            to.flush().await?;
        }
    }
}

/// The next reply. Messages before it go to the program.
async fn next(server: &mut Replies, to: &mut (impl AsyncWrite + Unpin)) -> io::Result<Bytes> {
    loop {
        let value = server.expect().await?;
        if !value.starts_with(MESSAGE) {
            return Ok(value);
        }
        to.write_all(&value).await?;
    }
}

/// The reply, unless it tells that another runner has taken over.
fn own(reply: Bytes) -> io::Result<Bytes> {
    if reply.starts_with(FENCED) {
        return Err(io::Error::other("another generation owns the Plot"));
    }
    Ok(reply)
}

/// The reply inside of a transaction, or what the server says instead of it.
async fn unwrap(server: &mut Replies, to: &mut (impl AsyncWrite + Unpin)) -> io::Result<Bytes> {
    for step in [OK, QUEUED] {
        if next(server, to).await? != step {
            tracing::debug!("the server refused a step of a transaction");
        }
    }
    let ended = next(server, to).await?;
    match ended.strip_prefix(ONE) {
        Some(inside) => own(ended.slice_ref(inside)),
        None => Ok(ended),
    }
}

async fn listen(mut server: Replies, mut to: impl AsyncWrite + Unpin) -> io::Result<()> {
    let (read, rest) = server.split();
    to.write_all(read).await?;
    to.flush().await?;
    let _bytes = copy(rest, &mut to).await?;
    Err(malformed("the server closed a connection that listens"))
}

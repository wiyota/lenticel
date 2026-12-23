//! Serves one connection of the program.

use std::io;

use bytes::{BufMut as _, Bytes, BytesMut};
use tokio::io::AsyncWriteExt as _;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::dial::{Key, cancel_key};
use crate::frame::{Frame, Frames, malformed, split_text};
use crate::hub::{Hub, Use};
use crate::translate::Translator;

const CANCEL_REQUEST: u32 = 80_877_102;
const TLS_REQUEST: u32 = 80_877_103;
const GSS_REQUEST: u32 = 80_877_104;
/// Protocol 3.0; the lower half is the minor version.
const PROTOCOL: u32 = 3 << 16;

/// Rows collected before they are sent on.
const BATCH: usize = 1 << 16;

/// The program's announcement that it closes the connection.
const GOODBYE: u8 = b'X';

struct Program {
    frames: Frames<OwnedReadHalf>,
    writer: OwnedWriteHalf,
    translator: Translator,
    key: Key,
    /// Parameters it asked for at its start.
    asked: Vec<(String, String)>,
    /// Key of the shared session that knows its prepared statements.
    session: Option<Key>,
}

/// What ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ended {
    /// Only what the program was sending.
    Unit,
    /// The program's connection.
    Connection,
}

/// Serves the connection `number` until either side ends it.
pub(crate) async fn serve(hub: &Hub, stream: TcpStream, number: i32) {
    if let Err(error) = converse(hub, stream, number).await {
        tracing::debug!(%error, "a database connection of the program ended");
    }
}

async fn converse(hub: &Hub, stream: TcpStream, number: i32) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let (reader, mut writer) = stream.into_split();
    let mut frames = Frames::new(reader);
    let Some(asked) = greet(hub, &mut frames, &mut writer).await? else {
        return Ok(());
    };
    let mut program = Program {
        frames,
        writer,
        translator: Translator::new(number),
        key: Key::new(number, fastrand::i32(..)),
        asked,
        session: None,
    };
    let ended = match program.welcome(hub).await {
        Ok(()) => program.run(hub).await,
        Err(error) => Err(error),
    };
    if let Err(error) = &ended {
        // The program may be gone, or may want to know.
        let mut out = BytesMut::new();
        fatal(&error.to_string()).write(&mut out)?;
        program.writer.write_all(&out).await?;
    }
    ended
}

/// Reads up to the startup message; `None` if the connection was only for a cancel request.
async fn greet(
    hub: &Hub,
    frames: &mut Frames<OwnedReadHalf>,
    writer: &mut OwnedWriteHalf,
) -> io::Result<Option<Vec<(String, String)>>> {
    loop {
        let mut body = frames.untagged().await?;
        let code = body
            .split_first_chunk::<4>()
            .map(|(code, _)| u32::from_be_bytes(*code))
            .ok_or_else(|| malformed("startup message"))?;
        let rest = body.split_off(4);
        match code {
            TLS_REQUEST | GSS_REQUEST => writer.write_all(b"N").await?,
            CANCEL_REQUEST => {
                hub.cancel(cancel_key(&rest)?).await?;
                return Ok(None);
            }
            _ if code >> 16 == PROTOCOL >> 16 => {
                if code != PROTOCOL {
                    let mut out = BytesMut::new();
                    let mut newest = BytesMut::new();
                    newest.put_u32(PROTOCOL);
                    newest.put_u32(0);
                    Frame::new(b'v', newest.freeze()).write(&mut out)?;
                    writer.write_all(&out).await?;
                }
                return asked_parameters(rest).map(Some);
            }
            _ => return Err(malformed("unknown protocol version")),
        }
    }
}

/// Parameters of a startup message, without who logs in where: that is the shared session's.
fn asked_parameters(mut rest: Bytes) -> io::Result<Vec<(String, String)>> {
    let mut asked = Vec::new();
    loop {
        let (name, after_name) = split_text(&rest)?;
        if name.is_empty() {
            return Ok(asked);
        }
        let (value, after_value) = split_text(&after_name)?;
        rest = after_value;
        let name = String::from_utf8_lossy(&name).into_owned();
        match name.as_str() {
            "user" | "database" => {}
            "replication" => return Err(malformed("no replication through the Data port")),
            _ => asked.push((name, String::from_utf8_lossy(&value).into_owned())),
        }
    }
}

impl Program {
    /// Answers the startup message. Any password is accepted: only the program can connect.
    async fn welcome(&mut self, hub: &Hub) -> io::Result<()> {
        let mut parameters = hub.parameters();
        if parameters.is_empty() {
            let used = hub.enter(self.key, &self.asked).await?;
            parameters = hub.parameters();
            used.leave_unused();
        }
        let mut out = BytesMut::new();
        Frame::new(b'R', Bytes::from_static(&[0; 4])).write(&mut out)?;
        for parameter in parameters {
            parameter.write(&mut out)?;
        }
        Frame::new(b'K', self.key.body()).write(&mut out)?;
        Frame::new(b'Z', Bytes::from_static(b"I")).write(&mut out)?;
        self.writer.write_all(&out).await
    }

    #[expect(
        clippy::significant_drop_tightening,
        reason = "`Use::end` takes the guard, and it must live until then"
    )]
    async fn run(&mut self, hub: &Hub) -> io::Result<()> {
        loop {
            let first = match self.frames.next().await {
                Ok(Some(frame)) if frame.tag() != GOODBYE => frame,
                Ok(_) | Err(_) => return self.forget(hub).await,
            };
            let mut used = self.enter(hub).await?;
            let mut out = BytesMut::new();
            self.translator.enter(used.mode(), &mut out)?;
            self.translator.take_program(&first, &mut out)?;
            let ended = self.unit(hub, &mut used, out).await?;
            used.end(self.translator.point());
            if ended == Ended::Connection {
                return self.forget(hub).await;
            }
        }
    }

    async fn enter<'hub>(&mut self, hub: &'hub Hub) -> io::Result<Use<'hub>> {
        let mut used = hub.enter(self.key, &self.asked).await?;
        let session = used.backend().key();
        if self.session.is_some_and(|known| known != session) {
            used.leave_unused();
            return Err(io::Error::other("the session with the server was lost"));
        }
        self.session = Some(session);
        Ok(used)
    }

    /// Passes messages both ways until the program holds nothing in the session any more.
    async fn unit(
        &mut self,
        hub: &Hub,
        used: &mut Use<'_>,
        mut to_server: BytesMut,
    ) -> io::Result<Ended> {
        let backend = used.backend();
        let mut to_program = BytesMut::new();
        loop {
            if self.take_buffered(&mut to_server)? == Ended::Connection {
                return self.settle(used, to_server).await;
            }
            backend.send(&mut to_server).await?;
            while to_program.len() < BATCH
                && let Some(frame) = backend.buffered()?
            {
                self.pass_on(hub, frame, &mut to_program)?;
            }
            if self.writer.write_all(&to_program).await.is_err() {
                return self.settle(used, to_server).await;
            }
            to_program.clear();
            if self.translator.is_done() {
                return Ok(Ended::Unit);
            }
            tokio::select! {
                frame = self.frames.next(), if self.translator.listens() => match frame {
                    Ok(Some(frame)) if frame.tag() != GOODBYE => {
                        self.translator.take_program(&frame, &mut to_server)?;
                    }
                    Ok(_) | Err(_) => return self.settle(used, to_server).await,
                },
                frame = backend.next() => self.pass_on(hub, frame?, &mut to_program)?,
            }
        }
    }

    /// Translates what has arrived, as far as the program may speak.
    fn take_buffered(&mut self, to_server: &mut BytesMut) -> io::Result<Ended> {
        while self.translator.listens() && !self.translator.is_done() {
            match self.frames.buffered() {
                Ok(Some(frame)) if frame.tag() != GOODBYE => {
                    self.translator.take_program(&frame, to_server)?;
                }
                Ok(None) => break,
                Ok(Some(_)) | Err(_) => return Ok(Ended::Connection),
            }
        }
        Ok(Ended::Unit)
    }

    fn pass_on(&mut self, hub: &Hub, frame: Frame, out: &mut BytesMut) -> io::Result<()> {
        if frame.tag() == b'S' {
            hub.learn(&frame)?;
        }
        self.translator
            .take_server(frame)?
            .map_or(Ok(()), |shown| shown.write(out))
    }

    /// Leaves the session in order after the program closed the connection in the middle.
    async fn settle(&mut self, used: &mut Use<'_>, mut to_server: BytesMut) -> io::Result<Ended> {
        let backend = used.backend();
        loop {
            if self.translator.listens() {
                self.translator.abandon(&mut to_server)?;
            }
            backend.send(&mut to_server).await?;
            if self.translator.is_done() {
                return Ok(Ended::Connection);
            }
            let _hidden = self.translator.take_server(backend.next().await?)?;
        }
    }

    /// Closes the prepared statements of an ended connection.
    #[expect(
        clippy::significant_drop_tightening,
        reason = "`Use::end` takes the guard, and it must live until then"
    )]
    async fn forget(&mut self, hub: &Hub) -> io::Result<()> {
        if !self.translator.has_prepared() {
            return Ok(());
        }
        let mut used = self.enter(hub).await?;
        let mut out = BytesMut::new();
        self.translator.enter(used.mode(), &mut out)?;
        self.translator.close_all(&mut out)?;
        let _ended = self.settle(&mut used, out).await?;
        used.end(self.translator.point());
        Ok(())
    }
}

/// `ErrorResponse` after which the connection is closed.
fn fatal(reason: &str) -> Frame {
    let reason = format!("Lenticel: {reason}");
    let fields = [
        ("S", "FATAL"),
        ("V", "FATAL"),
        ("C", "57P01"),
        ("M", reason.as_str()),
    ];
    let mut body = BytesMut::new();
    for (name, value) in fields {
        body.put_slice(name.as_bytes());
        body.put_slice(value.as_bytes());
        body.put_u8(0);
    }
    body.put_u8(0);
    Frame::new(b'E', body.freeze())
}

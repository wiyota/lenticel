//! The connection to the server that carries the statements of the program.

use std::collections::VecDeque;
use std::io;

use bytes::BytesMut;
use tokio::io::{AsyncWriteExt as _, ReadHalf, WriteHalf, split};

use crate::dial::{AnyStream, Key};
use crate::frame::{Frame, Frames};
use crate::translate::query;

/// Message of a `LISTEN`, which no connection of the program has made.
const NOTIFICATION: u8 = b'A';

pub(crate) struct Backend {
    key: Key,
    frames: Frames<ReadHalf<AnyStream>>,
    writer: WriteHalf<AnyStream>,
    /// Read while there was still something to send.
    ahead: VecDeque<Frame>,
}

/// What statements of Lenticel's own came to.
#[derive(Debug, Default)]
pub(crate) struct Ran {
    tag: String,
    value: Option<String>,
}

impl Ran {
    /// Command tag of the last statement.
    pub(crate) fn tag(&self) -> &str {
        &self.tag
    }

    /// First column of the last row.
    pub(crate) fn into_value(self) -> Option<String> {
        self.value
    }
}

impl Backend {
    pub(crate) fn new(stream: AnyStream, key: Key) -> Self {
        let (reader, writer) = split(stream);
        Self {
            key,
            frames: Frames::new(reader),
            writer,
            ahead: VecDeque::new(),
        }
    }

    /// Names this session, also among the ones before and after it.
    pub(crate) const fn key(&self) -> Key {
        self.key
    }

    /// Sends `out`, and keeps reading, because the server may stop reading until it can write.
    pub(crate) async fn send(&mut self, out: &mut BytesMut) -> io::Result<()> {
        while !out.is_empty() {
            tokio::select! {
                sent = self.writer.write_buf(out) => {
                    if sent? == 0 {
                        return Err(io::ErrorKind::WriteZero.into());
                    }
                }
                frame = self.frames.next() => self.ahead.push_back(present(frame)?),
            }
        }
        loop {
            tokio::select! {
                flushed = self.writer.flush() => return flushed,
                frame = self.frames.next() => self.ahead.push_back(present(frame)?),
            }
        }
    }

    /// Next message of the server. Loses nothing when cancelled.
    pub(crate) async fn next(&mut self) -> io::Result<Frame> {
        loop {
            let frame = match self.ahead.pop_front() {
                Some(frame) => frame,
                None => present(self.frames.next().await)?,
            };
            if frame.tag() != NOTIFICATION {
                return Ok(frame);
            }
        }
    }

    /// Next message of the server if it has arrived already.
    pub(crate) fn buffered(&mut self) -> io::Result<Option<Frame>> {
        loop {
            let frame = match self.ahead.pop_front() {
                Some(frame) => Some(frame),
                None => self.frames.buffered()?,
            };
            if frame.as_ref().map(Frame::tag) != Some(NOTIFICATION) {
                return Ok(frame);
            }
        }
    }

    /// Runs statements of Lenticel's own, or returns the server's `ErrorResponse`.
    pub(crate) async fn run(&mut self, sql: &str) -> io::Result<Result<Ran, Frame>> {
        let mut out = BytesMut::new();
        query(sql).write(&mut out)?;
        self.send(&mut out).await?;
        let mut ran = Ran::default();
        let mut error = None;
        loop {
            let frame = self.next().await?;
            match frame.tag() {
                b'C' => {
                    let (tag, _) = frame.first_text()?;
                    ran.tag = String::from_utf8_lossy(&tag).into_owned();
                }
                b'D' => ran.value = first_column(&frame),
                b'E' => error = Some(frame),
                b'Z' => return Ok(error.map_or(Ok(ran), Err)),
                _ => {}
            }
        }
    }
}

/// First column of a row, unless it is null.
fn first_column(row: &Frame) -> Option<String> {
    let (length, rest) = row.body().get(2..)?.split_first_chunk::<4>()?;
    let length = usize::try_from(i32::from_be_bytes(*length)).ok()?;
    Some(String::from_utf8_lossy(rest.get(..length)?).into_owned())
}

fn present(frame: io::Result<Option<Frame>>) -> io::Result<Frame> {
    frame?.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "the server closed the connection",
        )
    })
}

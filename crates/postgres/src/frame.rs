//! Messages of the `PostgreSQL` protocol, kept as the bytes they arrived in.

use std::io;

use bytes::{BufMut as _, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt as _};

/// Longest message the server itself accepts, 1 GiB.
const LONGEST: usize = 1 << 30;

/// One message with its type byte.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Frame {
    tag: u8,
    body: Bytes,
}

impl Frame {
    pub(crate) const fn new(tag: u8, body: Bytes) -> Self {
        Self { tag, body }
    }

    /// Message whose body is `texts`, each ended by a zero byte.
    pub(crate) fn of_texts(tag: u8, texts: &[&[u8]]) -> Self {
        let mut body = BytesMut::new();
        for text in texts {
            body.put_slice(text);
            body.put_u8(0);
        }
        Self::new(tag, body.freeze())
    }

    pub(crate) const fn tag(&self) -> u8 {
        self.tag
    }

    pub(crate) const fn body(&self) -> &Bytes {
        &self.body
    }

    /// Splits the body after its first zero-ended text.
    pub(crate) fn first_text(&self) -> io::Result<(Bytes, Bytes)> {
        split_text(&self.body)
    }

    pub(crate) fn write(&self, out: &mut BytesMut) -> io::Result<()> {
        let length = self
            .body
            .len()
            .checked_add(4)
            .and_then(|length| u32::try_from(length).ok())
            .ok_or_else(|| malformed("message too long"))?;
        out.put_u8(self.tag);
        out.put_u32(length);
        out.put_slice(&self.body);
        Ok(())
    }
}

/// Splits `bytes` after its first zero-ended text.
pub(crate) fn split_text(bytes: &Bytes) -> io::Result<(Bytes, Bytes)> {
    let end = bytes
        .iter()
        .position(|byte| *byte == 0)
        .ok_or_else(|| malformed("text without an end"))?;
    let mut rest = bytes.clone();
    let mut text = rest.split_to(end.saturating_add(1));
    text.truncate(end);
    Ok((text, rest))
}

pub(crate) fn malformed(reason: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}

/// Cuts a byte stream into messages.
#[derive(Debug)]
pub(crate) struct Frames<R> {
    source: R,
    buffer: BytesMut,
}

impl<R: AsyncRead + Unpin> Frames<R> {
    pub(crate) fn new(source: R) -> Self {
        Self {
            source,
            buffer: BytesMut::new(),
        }
    }

    /// Next message, or `None` at the end of the stream. Loses nothing when cancelled.
    pub(crate) async fn next(&mut self) -> io::Result<Option<Frame>> {
        loop {
            if let Some(frame) = self.buffered()? {
                return Ok(Some(frame));
            }
            if self.source.read_buf(&mut self.buffer).await? == 0 {
                break;
            }
        }
        if self.buffer.is_empty() {
            Ok(None)
        } else {
            Err(io::ErrorKind::UnexpectedEof.into())
        }
    }

    /// Next message if it has arrived already.
    pub(crate) fn buffered(&mut self) -> io::Result<Option<Frame>> {
        let Some((header, _)) = self.buffer.split_first_chunk::<5>() else {
            return Ok(None);
        };
        let [tag, length @ ..] = *header;
        let length = body_length(length)?;
        let whole = length.saturating_add(5);
        if self.buffer.len() < whole {
            self.buffer.reserve(whole.saturating_sub(self.buffer.len()));
            return Ok(None);
        }
        let mut frame = self.buffer.split_to(whole).freeze();
        Ok(Some(Frame::new(tag, frame.split_off(5))))
    }

    /// Reads the body of a message without a type byte, as at the start of a connection.
    pub(crate) async fn untagged(&mut self) -> io::Result<Bytes> {
        let length = loop {
            if let Some((length, _)) = self.buffer.split_first_chunk::<4>() {
                break body_length(*length)?;
            }
            self.fill().await?;
        };
        let whole = length.saturating_add(4);
        while self.buffer.len() < whole {
            self.fill().await?;
        }
        Ok(self.buffer.split_to(whole).freeze().split_off(4))
    }

    /// Gives the stream back; everything read from it must have been taken.
    pub(crate) fn into_source(self) -> io::Result<R> {
        if self.buffer.is_empty() {
            Ok(self.source)
        } else {
            Err(malformed("unexpected message"))
        }
    }

    async fn fill(&mut self) -> io::Result<()> {
        if self.source.read_buf(&mut self.buffer).await? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(())
    }
}

/// The length on the wire counts its own four bytes.
fn body_length(length: [u8; 4]) -> io::Result<usize> {
    usize::try_from(u32::from_be_bytes(length))
        .ok()
        .and_then(|length| length.checked_sub(4))
        .filter(|length| *length <= LONGEST)
        .ok_or_else(|| malformed("message length"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn messages_come_out_whole_however_they_arrive() {
        let sent = [
            Frame::of_texts(b'Q', &[b"SELECT 1"]),
            Frame::new(b'S', Bytes::new()),
        ];
        let mut bytes = BytesMut::new();
        for frame in &sent {
            frame.write(&mut bytes).expect("short");
        }
        for cut in 0..bytes.len() {
            let (start, end) = bytes.split_at(cut);
            let mut frames = Frames::new(start.chain(end));
            let first = frames.next().await.expect("valid");
            let second = frames.next().await.expect("valid");
            assert_eq!([first, second], sent.clone().map(Some), "cut at {cut}");
            assert_eq!(frames.next().await.expect("valid"), None, "end");
        }
    }

    #[tokio::test]
    async fn a_length_below_its_own_size_is_refused() {
        let mut frames = Frames::new(&[b'Q', 0, 0, 0, 3][..]);
        assert!(frames.next().await.is_err(), "3 is too short");
    }
}

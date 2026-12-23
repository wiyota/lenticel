//! Versions 2 and 3 of the protocol of `Redis`, as far as a proxy has to read it.

use std::io;

use bytes::{Buf as _, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt as _};

/// Longest header line, and most bytes and elements that one may announce.
const LONGEST_LINE: usize = 64 * 1024;
const LARGEST: usize = 512 * 1024 * 1024;
const END: &[u8] = b"\r\n";
/// Bytes of a header line beside its text: the kind before, the end after.
const AROUND: usize = 3;

pub(crate) fn malformed(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.to_owned())
}

/// Finds the end of a value in bytes that arrive little by little.
#[derive(Debug)]
struct Scan {
    /// Everything before is read.
    at: usize,
    /// Values that are still to come, those inside of arrays included.
    left: usize,
}

impl Scan {
    const START: Self = Self { at: 0, left: 1 };

    /// Length of the value, once all of it is in `bytes`.
    fn length(&mut self, bytes: &[u8]) -> io::Result<Option<usize>> {
        while self.left > 0 {
            let rest = bytes.get(self.at..).unwrap_or_default();
            let Some((kind, header)) = line(rest)? else {
                return Ok(None);
            };
            let after = header.len().saturating_add(AROUND);
            let (size, inside) = match kind {
                b'+' | b'-' | b':' | b'_' | b'#' | b',' | b'(' => (after, 0),
                b'$' | b'!' | b'=' => (blob(after, count(header)?), 0),
                b'*' | b'~' | b'>' => (after, count(header)?.unwrap_or(0)),
                b'%' => (after, pairs(header)?),
                // Facts about the value that follows.
                b'|' => (after, pairs(header)?.saturating_add(1)),
                _ => return Err(malformed("a value of an unknown kind")),
            };
            if rest.len() < size {
                return Ok(None);
            }
            self.at = self.at.saturating_add(size);
            self.left = self.left.saturating_sub(1).saturating_add(inside);
        }
        Ok(Some(self.at))
    }
}

/// Kind and text of the line at the start of `bytes`, if it is complete.
fn line(bytes: &[u8]) -> io::Result<Option<(u8, &[u8])>> {
    let head = bytes.get(..LONGEST_LINE).unwrap_or(bytes);
    let Some(end) = head.windows(END.len()).position(|pair| pair == END) else {
        return if head.len() < LONGEST_LINE {
            Ok(None)
        } else {
            Err(malformed("a line without an end"))
        };
    };
    match head.get(..end) {
        Some([kind, text @ ..]) => Ok(Some((*kind, text))),
        Some([]) | None => Err(malformed("an empty line")),
    }
}

/// The number in a header; `None` if it says that there is no value.
fn count(header: &[u8]) -> io::Result<Option<usize>> {
    if header == b"-1" {
        return Ok(None);
    }
    std::str::from_utf8(header)
        .ok()
        .and_then(|text| text.parse().ok())
        .filter(|size| *size <= LARGEST)
        .map(Some)
        .ok_or_else(|| malformed("an unreadable length"))
}

/// How many values the pairs that a header announces have.
fn pairs(header: &[u8]) -> io::Result<usize> {
    Ok(count(header)?.unwrap_or(0).saturating_mul(2))
}

/// Length of a string with a header of `after` bytes.
const fn blob(after: usize, length: Option<usize>) -> usize {
    match length {
        Some(length) => after.saturating_add(length).saturating_add(END.len()),
        None => after,
    }
}

/// Values that arrive on a connection.
#[derive(Debug)]
pub(crate) struct Values<R> {
    from: R,
    buffer: BytesMut,
    scan: Scan,
}

impl<R: AsyncRead + Unpin> Values<R> {
    pub(crate) fn new(from: R) -> Self {
        Self {
            from,
            buffer: BytesMut::new(),
            scan: Scan::START,
        }
    }

    /// The next value as it was sent, or `None` at the end of the connection.
    ///
    /// Can be dropped while it waits without losing anything.
    pub(crate) async fn next(&mut self) -> io::Result<Option<Bytes>> {
        loop {
            if let Some(length) = self.scan.length(&self.buffer)? {
                self.scan = Scan::START;
                return Ok(Some(self.buffer.split_to(length).freeze()));
            }
            if self.from.read_buf(&mut self.buffer).await? == 0 {
                return Ok(None);
            }
        }
    }

    /// The next value; the connection may not end before it.
    pub(crate) async fn expect(&mut self) -> io::Result<Bytes> {
        self.next()
            .await?
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))
    }

    /// What was read but not returned, and the rest of the connection.
    pub(crate) const fn split(&mut self) -> (&mut BytesMut, &mut R) {
        (&mut self.buffer, &mut self.from)
    }
}

/// The words of a command, which is an array of strings.
pub(crate) fn words(mut command: Bytes) -> io::Result<Vec<Bytes>> {
    let mut words = Vec::new();
    let count = header(&mut command, b'*')?;
    for _ in 0..count {
        let length = header(&mut command, b'$')?;
        if command.len() < length.saturating_add(END.len()) {
            return Err(malformed("a string that is too short"));
        }
        words.push(command.split_to(length));
        command.advance(END.len());
    }
    Ok(words)
}

/// Takes a header line of `kind` off the start of `bytes`, and returns its number.
fn header(bytes: &mut Bytes, kind: u8) -> io::Result<usize> {
    let (length, size) = match line(bytes)? {
        Some((found, text)) if found == kind => (count(text)?, text.len()),
        Some(_) | None => return Err(malformed("a command is an array of strings")),
    };
    bytes.advance(size.saturating_add(AROUND));
    length.ok_or_else(|| malformed("a command has no empty values"))
}

/// Adds a command to `out`.
pub(crate) fn write<'a, I>(out: &mut Vec<u8>, words: I)
where
    I: IntoIterator<Item = &'a [u8], IntoIter: ExactSizeIterator>,
{
    let words = words.into_iter();
    out.extend_from_slice(format!("*{}\r\n", words.len()).as_bytes());
    for word in words {
        out.extend_from_slice(format!("${}\r\n", word.len()).as_bytes());
        out.extend_from_slice(word);
        out.extend_from_slice(END);
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use proptest::prelude::{Just, ProptestConfig, Strategy, any, prop_oneof, proptest};
    use tokio::io::AsyncWriteExt as _;
    use tokio::runtime::Builder;

    use super::{Scan, Values, words, write};

    /// Values with others inside, as they are sent.
    fn value() -> impl Strategy<Value = Vec<u8>> {
        let leaf = prop_oneof![
            Just(b"$-1\r\n".to_vec()),
            Just(b"*-1\r\n".to_vec()),
            Just(b"_\r\n".to_vec()),
            Just(b"|1\r\n+a\r\n%1\r\n+b\r\n,1.5\r\n#t\r\n".to_vec()),
            any::<i64>().prop_map(|number| format!(":{number}\r\n").into_bytes()),
            "[ -~]{0,9}".prop_map(|text| format!("+{text}\r\n").into_bytes()),
            any::<Vec<u8>>().prop_map(|bytes| {
                let mut sent = format!("${}\r\n", bytes.len()).into_bytes();
                sent.extend(bytes);
                sent.extend(b"\r\n");
                sent
            }),
        ];
        leaf.prop_recursive(3, 20, 5, |inside| {
            proptest::collection::vec(inside, 0..5).prop_map(|values| {
                let mut sent = format!("*{}\r\n", values.len()).into_bytes();
                sent.extend(values.concat());
                sent
            })
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::default() })]

        #[test]
        fn values_are_found_in_any_pieces(first in value(), second in value(), piece in 1_usize..9) {
            let sent = [first.clone(), second.clone()].concat();
            let runtime = Builder::new_current_thread().build().expect("runtime");
            runtime.block_on(async {
                let (mut from, to) = tokio::io::duplex(piece);
                let mut values = Values::new(to);
                let sending = async move { from.write_all(&sent).await.expect("send") };
                let reading = async {
                    assert_eq!(values.next().await.expect("read").as_deref(), Some(&*first));
                    assert_eq!(values.next().await.expect("read").as_deref(), Some(&*second));
                    assert_eq!(values.next().await.expect("read"), None);
                };
                tokio::join!(sending, reading);
            });
        }

        #[test]
        fn commands_come_back(command in proptest::collection::vec(any::<Vec<u8>>(), 1..5)) {
            let mut sent = Vec::new();
            write(&mut sent, command.iter().map(Vec::as_slice));
            assert_eq!(words(sent.into()).expect("words"), command);
        }

        #[test]
        fn any_bytes_can_be_read(bytes in any::<Vec<u8>>()) {
            let mut scan = Scan::START;
            let _length = scan.length(&bytes);
            let _words = words(Bytes::from(bytes));
        }
    }
}

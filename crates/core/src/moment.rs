//! Times in a body that say "now".
//!
//! Programs put the time into what they send, such as the footer of a message.
//! An attempt after a crash is made later, so the same request says another time.

use std::borrow::Cow;

use jiff::civil::DateTime;
use jiff::tz::Offset;
use jiff::{SignedDuration, Timestamp};

/// How far a time may be from now to be read as "now". A slow program may send
/// the time at which it started its work.
const NEAR: SignedDuration = SignedDuration::from_mins(5);
/// Stands for every such time.
const NOW: &[u8] = b"<now>";
/// Length of `2026-12-23T07:09:39`.
const DATE_AND_TIME: usize = 19;

/// `text` without the times near `now`, so that it reads the same later.
///
/// Knows ISO 8601 dates with a time, in UTC unless they say otherwise, and
/// seconds and milliseconds since 1970.
#[must_use]
pub fn without_now(text: &[u8], now: Timestamp) -> Cow<'_, [u8]> {
    let mut kept = Vec::new();
    let mut copied = 0;
    let mut at = 0;
    while let Some(rest) = text.get(at..).filter(|rest| !rest.is_empty()) {
        let digits = count(rest, u8::is_ascii_digit);
        if digits == 0 {
            at = at.saturating_add(count(rest, |byte| !byte.is_ascii_digit()));
            continue;
        }
        let Some(length) = near(rest, digits, now) else {
            at = at.saturating_add(digits);
            continue;
        };
        kept.extend_from_slice(text.get(copied..at).unwrap_or_default());
        kept.extend_from_slice(NOW);
        at = at.saturating_add(length);
        copied = at;
    }
    if copied == 0 {
        return Cow::Borrowed(text);
    }
    kept.extend_from_slice(text.get(copied..).unwrap_or_default());
    Cow::Owned(kept)
}

/// Length of the time at the start of `text`, which has `digits` digits there, if it is near `now`.
fn near(text: &[u8], digits: usize, now: Timestamp) -> Option<usize> {
    let (moment, length) = match digits {
        4 => date(text)?,
        10 => {
            let seconds = Timestamp::from_second(number(text, digits)?).ok()?;
            (seconds, digits.saturating_add(fraction(text, digits)))
        }
        13 => (
            Timestamp::from_millisecond(number(text, digits)?).ok()?,
            digits,
        ),
        _ => return None,
    };
    (moment.duration_since(now).abs() <= NEAR).then_some(length)
}

/// The date at the start of `text`, and its length.
fn date(text: &[u8]) -> Option<(Timestamp, usize)> {
    let local: DateTime = parse(text, DATE_AND_TIME)?;
    let end = DATE_AND_TIME.saturating_add(fraction(text, DATE_AND_TIME));
    let offset = match text.get(end) {
        Some(b'Z') => 1,
        Some(b'+' | b'-') => "+00:00".len(),
        _ => 0,
    };
    let with_offset = end.saturating_add(offset);
    if offset > 0
        && let Some(moment) = parse(text, with_offset)
    {
        return Some((moment, with_offset));
    }
    Some((Offset::UTC.to_timestamp(local).ok()?, end))
}

/// Length of the fraction of a second that starts at `from`, with its point.
fn fraction(text: &[u8], from: usize) -> usize {
    match text.get(from..) {
        Some([b'.', digits @ ..]) => match count(digits, u8::is_ascii_digit) {
            0 => 0,
            length => length.saturating_add(1),
        },
        _ => 0,
    }
}

fn number(text: &[u8], length: usize) -> Option<i64> {
    parse(text, length)
}

fn parse<T: std::str::FromStr>(text: &[u8], length: usize) -> Option<T> {
    std::str::from_utf8(text.get(..length)?).ok()?.parse().ok()
}

/// How many bytes at the start of `text` are `wanted`.
fn count(text: &[u8], wanted: impl Fn(&u8) -> bool) -> usize {
    text.iter().take_while(|byte| wanted(byte)).count()
}

#[cfg(test)]
mod tests {
    use jiff::Timestamp;
    use proptest::prelude::{ProptestConfig, any, proptest};

    use super::without_now;

    /// 2026-12-23T07:09:39Z.
    const NOW: i64 = 1_798_009_779;

    fn kept(text: &str) -> String {
        let now = Timestamp::from_second(NOW).unwrap_or_default();
        String::from_utf8_lossy(&without_now(text.as_bytes(), now)).into_owned()
    }

    #[test]
    fn the_current_time_does_not_count() {
        for time in [
            "2026-12-23T07:09:39Z",
            "2026-12-23T07:09:38.123Z",
            "2026-12-23 07:06:01",
            "2026-12-23T07:09:38.123456+00:00",
            "2026-12-23T16:09:40+09:00",
            "1798009779",
            "1798009700.25",
            "1798009779123",
        ] {
            assert_eq!(kept(&format!("a {time}, b")), "a <now>, b", "{time}");
            assert_eq!(kept(time), "<now>", "{time}");
        }
        assert_eq!(kept("<t:1798009779:R> 1798009779."), "<t:<now>:R> <now>.");
    }

    #[test]
    fn everything_else_counts() {
        for text in [
            "",
            "text",
            "2026-12-23T08:09:39Z",
            "2026-12-23T07:09:39+09:00",
            "2026-12-23",
            "2026-13-23T07:09:39Z",
            "1798019779",
            "1585192431454781441",
            "17980097791",
        ] {
            assert_eq!(kept(text), text);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::default() })]

        #[test]
        fn text_without_digits_stays(text in "\\D*", second in any::<i32>()) {
            let now = Timestamp::from_second(second.into()).unwrap_or_default();
            assert_eq!(&*without_now(text.as_bytes(), now), text.as_bytes());
        }

        #[test]
        fn any_bytes_can_be_read(text in any::<Vec<u8>>()) {
            let _read = without_now(&text, Timestamp::UNIX_EPOCH);
        }
    }
}

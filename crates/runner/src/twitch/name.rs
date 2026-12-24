//! Names by which every runner recognizes an event of Twitch.

use std::collections::HashMap;
use std::fmt::Write as _;

use jiff::Timestamp;
use lenticel_core::Identity;
use lenticel_ws::twitch::{Heard, Subscription};
use sha2::{Digest as _, Sha256};

/// How long an event with a name of its own is recognized. Libraries ignore older ones.
const NAMED_MS: u64 = 10 * 60 * 1000;
/// How long one is recognized by what it says, though someone may do exactly the same again.
const SAID_MS: u64 = 60 * 1000;

/// Milliseconds since 1970.
pub(super) fn now_ms() -> u64 {
    u64::try_from(Timestamp::now().as_millisecond()).unwrap_or_default()
}

/// The id that the program knows `subscription` by. It is the same for every runner and session.
pub(super) fn id_of(subscription: &Subscription) -> String {
    let digest = Sha256::digest(format!("{subscription:?}"));
    let hex = digest.iter().fold(String::new(), |mut hex, byte| {
        let _written = write!(hex, "{byte:02x}");
        hex
    });
    let part = |from: usize, to: usize| hex.get(from..to).unwrap_or_default();
    [(0, 8), (8, 12), (12, 16), (16, 20), (20, 32)]
        .map(|(from, to)| part(from, to))
        .join("-")
}

/// Whether nobody may keep the event of `identity` any more.
///
/// That is a while before the Plot forgets it, because clocks differ.
pub(super) const fn is_too_old(identity: Identity, now_ms: u64) -> bool {
    let until = identity.known().until_ms();
    let life = until.saturating_sub(identity.arrived_ms());
    let margin = life.saturating_div(6);
    now_ms >= until.saturating_sub(margin)
}

/// How often the same was said.
#[derive(Debug, Clone, Copy)]
struct Said {
    times: u64,
    last_ms: u64,
}

/// Names the events of one runner.
///
/// A chat message has an id of its own. For anything else its content is the name, and if exactly
/// the same comes again within a minute, also how often it came. Every runner counts the same,
/// unless one began to listen in between.
#[derive(Debug, Default)]
pub(super) struct Names {
    said: HashMap<[u8; 32], Said>,
}

impl Names {
    pub(super) fn name(&mut self, heard: &Heard) -> Identity {
        let sent = heard.sent_at().parse::<Timestamp>().ok();
        let sent = sent.and_then(|sent| u64::try_from(sent.as_millisecond()).ok());
        // Twitch's clock is the same for every runner, also for one that was frozen.
        let at_ms = sent.unwrap_or_else(now_ms);
        let subscription = heard.subscription();
        let known = heard.message().map(|message| {
            let digest = digest("message", subscription, message);
            Identity::new(digest, at_ms, at_ms.saturating_add(NAMED_MS))
        });
        known.unwrap_or_else(|| {
            let content = digest("content", subscription, &heard.event().to_string());
            let mut hash = Sha256::new_with_prefix(content);
            hash.update(self.count(content, at_ms).to_be_bytes());
            Identity::new(hash.finalize().into(), at_ms, at_ms.saturating_add(SAID_MS))
        })
    }

    fn count(&mut self, content: [u8; 32], at_ms: u64) -> u64 {
        self.said
            .retain(|_, said| said.last_ms.saturating_add(SAID_MS) > at_ms);
        let said = self.said.entry(content).or_insert(Said {
            times: 0,
            last_ms: at_ms,
        });
        said.times = said.times.saturating_add(1);
        said.last_ms = said.last_ms.max(at_ms);
        said.times
    }
}

fn digest(kind: &str, subscription: &Subscription, text: &str) -> [u8; 32] {
    Sha256::digest(format!("{kind}\0{subscription:?}\0{text}")).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_is_too_old_before_it_is_forgotten() {
        let identity = Identity::new([0; 32], 1000, 1000 + 60_000);
        assert!(!is_too_old(identity, 0));
        assert!(!is_too_old(identity, 50_999));
        assert!(is_too_old(identity, 51_000));
    }

    #[test]
    fn what_is_said_again_soon_has_another_name() {
        let mut names = Names::default();
        let mut other = Names::default();
        let of = [7; 32];
        for (at, times) in [(0, 1), (50_000, 2), (100_000, 3), (160_000, 1)] {
            assert_eq!(names.count(of, at), times, "at {at}");
            assert_eq!(other.count(of, at.saturating_add(20)), times);
        }
    }

    #[test]
    fn an_id_looks_like_one_of_twitch() {
        let of = |kind| Subscription::new(kind, "1", "{}").expect("JSON");
        let id = id_of(&of("a"));
        assert_eq!(id.len(), 36);
        assert_eq!(id, id_of(&of("a")));
        assert_ne!(id, id_of(&of("b")));
    }
}

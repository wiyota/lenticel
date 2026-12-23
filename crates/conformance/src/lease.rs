//! What every [`Lease`] does.

use std::thread::sleep;
use std::time::{Duration, Instant};

use lenticel_core::{Held, Holder, Lease};

const LONG: Duration = Duration::from_secs(60);
const SHORT: Duration = Duration::from_millis(500);

/// Checks that `lease`, which nobody holds, has one holder at a time.
///
/// ```
/// lenticel_conformance::keeps_a_lease(&mut lenticel_core::MemoryLease::new());
/// ```
///
/// # Panics
///
/// If the lease does something else.
pub fn keeps_a_lease(lease: &mut impl Lease) {
    let (one, other) = (Holder::random(), Holder::random());
    let mut hold = |holder, term| lease.hold(holder, term).expect("an answer");
    assert_eq!(hold(one, LONG), Held::ByCaller, "it was free");
    assert_eq!(hold(other, LONG), Held::ByAnother, "one has it");
    let renewed = Instant::now();
    assert_eq!(hold(one, SHORT), Held::ByCaller, "a new term");
    while hold(other, LONG) == Held::ByAnother {
        sleep(Duration::from_millis(20));
    }
    let waited = renewed.elapsed();
    assert!(waited >= SHORT, "it ended early, after {waited:?}");
    assert!(waited < LONG, "the new term counts, not the first");
    assert_eq!(hold(one, LONG), Held::ByAnother, "the other has it now");

    lease.release(one).expect("an answer");
    let still = lease.hold(one, LONG).expect("an answer");
    assert_eq!(still, Held::ByAnother, "only its holder frees it");
    lease.release(other).expect("an answer");
    let freed = lease.hold(one, LONG).expect("an answer");
    assert_eq!(freed, Held::ByCaller, "it was freed");
    lease.release(one).expect("an answer");
}

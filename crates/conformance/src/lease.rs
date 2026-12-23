//! What every [`Lease`] does.

use std::time::Duration;

use lenticel_core::{Held, Holder, Lease};

const LONG: Duration = Duration::from_secs(60);
const SHORT: Duration = Duration::from_secs(1);
const HALF: Duration = Duration::from_millis(500);

/// Checks that `lease`, which nobody holds, has one holder at a time.
///
/// `pass` lets time pass for the store of the lease, by sleeping or by moving its clock.
///
/// ```
/// use lenticel_conformance::keeps_a_lease;
/// use lenticel_core::MemoryLease;
///
/// keeps_a_lease(&mut MemoryLease::new(), std::thread::sleep);
/// ```
///
/// # Panics
///
/// If the lease does something else.
pub fn keeps_a_lease(lease: &mut impl Lease, mut pass: impl FnMut(Duration)) {
    let (one, other) = (Holder::random(), Holder::random());
    let mut hold = |holder, term| lease.hold(holder, term).expect("an answer");
    assert_eq!(hold(one, LONG), Held::ByCaller, "it was free");
    assert_eq!(hold(other, LONG), Held::ByAnother, "one has it");
    assert_eq!(hold(one, SHORT), Held::ByCaller, "a new term");
    pass(HALF);
    assert_eq!(hold(other, LONG), Held::ByAnother, "it is not over");
    pass(SHORT);
    assert_eq!(
        hold(other, LONG),
        Held::ByCaller,
        "only the new term counts"
    );
    assert_eq!(hold(one, LONG), Held::ByAnother, "the other has it now");

    lease.release(one).expect("an answer");
    let still = lease.hold(one, LONG).expect("an answer");
    assert_eq!(still, Held::ByAnother, "only its holder frees it");
    lease.release(other).expect("an answer");
    let freed = lease.hold(one, LONG).expect("an answer");
    assert_eq!(freed, Held::ByCaller, "it was freed");
    lease.release(one).expect("an answer");
}

//! What every [`Board`] does.

use std::collections::BTreeSet;

use lenticel_core::{
    Arrival, Board, Identity, MOST_OFFERS, Offer, PlotStore, ReceivedEvent, UpstreamCursor,
};

/// Checks that `board`, that of a Plot that was never claimed, passes events from any runner to the
/// owner.
///
/// `keep` has to claim the Plot and receive an event there, for example with [`claim_and_keep`].
///
/// ```
/// use lenticel_conformance::{claim_and_keep, passes_on_offers};
/// use lenticel_core::MemoryPlot;
///
/// passes_on_offers(&mut MemoryPlot::new(), claim_and_keep);
/// ```
///
/// # Panics
///
/// If the board does something else.
pub fn passes_on_offers<B: Board>(store: &mut B, keep: impl FnOnce(&mut B, &Arrival)) {
    assert_eq!(store.notice(), Ok(None), "nobody posted one");
    store.post(b"first").expect("an answer");
    store.post(b"second").expect("an answer");
    assert_eq!(store.notice(), Ok(Some(b"second".to_vec())), "the last one");

    let digest = |name: u8| [name; 32];
    let offer = |name, at| Offer::new(Identity::new(digest(name), at, 1_000), vec![name]);
    let late = offer(1, 20);
    let early = offer(2, 10);
    store.leave(&late).expect("an answer");
    store.leave(&early).expect("an answer");
    store.leave(&offer(1, 30)).expect("an answer");
    let both = vec![early.clone(), late];
    assert_eq!(store.offers(), Ok(both), "as heard, each once");

    let names = [digest(1), digest(2)];
    assert_eq!(store.known(&names), Ok(BTreeSet::new()), "only offered");
    let cursor = UpstreamCursor::new(1, vec![1]);
    let event = ReceivedEvent::new(cursor, early.payload().to_vec());
    let arrival = Arrival::Named(event, early.identity());
    keep(store, &arrival);
    let waiting = store.offers().expect("an answer").len();
    assert_eq!(waiting, 2, "the owner removes them itself");
    let known = BTreeSet::from([digest(2)]);
    assert_eq!(store.known(&names), Ok(known), "the Plot has it");

    store.remove(&digest(1)).expect("an answer");
    store.remove(&digest(2)).expect("an answer");
    store.remove(&digest(2)).expect("a second time too");
    assert_eq!(store.offers(), Ok(Vec::new()), "all removed");

    for number in 0..=MOST_OFFERS {
        store.leave(&numbered(number)).expect("an answer");
    }
    let most = store.offers().expect("an answer").len();
    assert_eq!(most, MOST_OFFERS, "no more than that");
}

/// Claims `plot` and has it keep the event `arrival`.
///
/// # Panics
///
/// If it does not.
pub fn claim_and_keep(plot: &mut impl PlotStore, arrival: &Arrival) {
    let generation = plot.claim().expect("claimed").generation();
    let _new = plot.receive(generation, arrival).expect("kept");
}

fn numbered(number: usize) -> Offer {
    let mut digest = [0; 32];
    for (to, from) in digest.iter_mut().zip(number.to_be_bytes()) {
        *to = from;
    }
    Offer::new(Identity::new(digest, 1, 1_000), Vec::new())
}

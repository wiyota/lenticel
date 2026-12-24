//! What every [`Board`] does.

use std::collections::BTreeSet;

use lenticel_core::{
    Arrival, Board, Identity, MOST_OFFERS, Offer, PlotStore, ReceivedEvent, UpstreamCursor,
};

/// Checks that `store`, a Plot that was never claimed and its board, passes events from any runner
/// to the owner.
///
/// ```
/// use lenticel_conformance::passes_on_offers;
/// use lenticel_core::MemoryPlot;
///
/// passes_on_offers(&mut MemoryPlot::new());
/// ```
///
/// # Panics
///
/// If the board does something else.
pub fn passes_on_offers(store: &mut (impl PlotStore + Board)) {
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
    let generation = store.claim().expect("claimed").generation();
    let waiting = store.offers().expect("an answer").len();
    assert_eq!(waiting, 2, "a claim takes no offers away");
    let cursor = UpstreamCursor::new(1, vec![1]);
    let event = ReceivedEvent::new(cursor, early.payload().to_vec());
    let arrival = Arrival::Named(event, early.identity());
    let _new = store.receive(generation, &arrival).expect("kept");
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

fn numbered(number: usize) -> Offer {
    let mut digest = [0; 32];
    for (to, from) in digest.iter_mut().zip(number.to_be_bytes()) {
        *to = from;
    }
    Offer::new(Identity::new(digest, 1, 1_000), Vec::new())
}

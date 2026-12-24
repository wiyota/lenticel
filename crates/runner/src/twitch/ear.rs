//! What one runner hears of Twitch, whether it owns the Plot or not.

use std::collections::{BTreeSet, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use lenticel_core::{Board, BoardError, Identity, Offer};
use lenticel_ws::twitch::{Heard, Login, Outcomes, Stopped as Ended, Subscription, Upstream};
use tokio::sync::{Notify, mpsc, watch};
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::{Instant, sleep};

use super::name::{Names, id_of, is_too_old, now_ms};
use crate::worker::Stopped;

/// Events on their way from the connection.
const WAITING: usize = 256;
/// The most events that are held. The oldest go first.
const MOST_HELD: usize = 4096;
/// How often the runners look at what the others left.
const LOOK: Duration = Duration::from_secs(1);
/// How long an event may take to get into the Plot before another runner offers it.
const PATIENCE: Duration = Duration::from_secs(2);

pub(super) type SharedBoard = Arc<Mutex<dyn Board + Send>>;

/// What the runner does with what it hears.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// Another one owns the Plot, or nobody.
    Listening,
    Owning,
}

/// Where an event is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Copies {
    /// Only this runner is known to have it.
    Here,
    /// It is on the board too.
    OnBoard,
}

/// An event that the Plot may not have.
#[derive(Debug, Clone)]
struct Held {
    offer: Offer,
    since: Instant,
    copies: Copies,
}

impl Held {
    const fn identity(&self) -> Identity {
        self.offer.identity()
    }

    const fn digest(&self) -> [u8; 32] {
        *self.offer.identity().known().digest()
    }
}

#[derive(Debug)]
struct State {
    role: Role,
    held: VecDeque<Held>,
    /// On the board, but the Plot has them.
    settled: Vec<[u8; 32]>,
    /// What the others should listen to too.
    notice: Option<BTreeSet<Subscription>>,
    ended: Option<Stopped>,
}

impl State {
    fn add(&mut self, held: Held) {
        let digest = held.digest();
        if self.held.iter().any(|other| other.digest() == digest) {
            return;
        }
        if self.held.len() >= MOST_HELD {
            tracing::warn!("dropped an event: too many wait");
            let _oldest = self.held.pop_front();
        }
        self.held.push_back(held);
    }

    /// What the Plot should have had by now.
    fn waiting(&self) -> Vec<Held> {
        let waiting = self.held.iter();
        let waiting = waiting.filter(|held| held.since.elapsed() >= PATIENCE);
        waiting.cloned().collect()
    }

    /// Drops what nobody may keep any more.
    fn age(&mut self) {
        let now = now_ms();
        let (settled, role) = (&mut self.settled, self.role);
        self.held.retain(|held| {
            let is_kept = !is_too_old(held.identity(), now);
            if !is_kept && role == Role::Owning {
                tracing::warn!("an event came too late");
                settled.push(held.digest());
            }
            is_kept
        });
    }
}

/// Listens to Twitch until it is dropped.
#[derive(Debug)]
pub(super) struct Ear {
    login: Arc<Login>,
    shared: Arc<Shared>,
    outcomes: watch::Receiver<Outcomes>,
    /// They end with this.
    _tasks: JoinSet<()>,
}

#[derive(Debug)]
struct Shared {
    state: Mutex<State>,
    wanted: watch::Sender<BTreeSet<Subscription>>,
    /// There may be something to take.
    changed: Notify,
}

impl Shared {
    fn new() -> Self {
        Self {
            state: Mutex::new(State {
                role: Role::Listening,
                held: VecDeque::new(),
                settled: Vec::new(),
                notice: None,
                ended: None,
            }),
            wanted: watch::Sender::new(BTreeSet::new()),
            changed: Notify::new(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Hears until there is no point in listening any more.
    async fn hear(self: Arc<Self>, mut heard: mpsc::Receiver<Heard>) {
        let mut names = Names::default();
        while let Some(event) = heard.recv().await {
            let identity = names.name(&event);
            // It may be one that is no longer wanted.
            if !self.wanted.borrow().contains(event.subscription()) {
                continue;
            }
            let frame = event.frame_for(&id_of(event.subscription()));
            self.state().add(Held {
                offer: Offer::new(identity, frame.to_string().into_bytes()),
                since: Instant::now(),
                copies: Copies::Here,
            });
            self.changed.notify_one();
        }
    }

    /// Looks at the board again and again.
    async fn look(self: Arc<Self>, board: SharedBoard) {
        loop {
            let (shared, looked_at) = (Arc::clone(&self), Arc::clone(&board));
            let looking = spawn_blocking(move || {
                let mut guard = looked_at.lock().unwrap_or_else(PoisonError::into_inner);
                shared.look_once(&mut *guard)
            });
            match looking.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(%error, "cannot look at the board"),
                Err(error) => tracing::error!(%error, "looking at the board failed"),
            }
            self.changed.notify_one();
            sleep(LOOK).await;
        }
    }

    fn look_once(&self, board: &mut dyn Board) -> Result<(), BoardError> {
        let role = self.state().role;
        match role {
            Role::Owning => self.look_as_owner(board),
            Role::Listening => self.look_as_listener(board),
        }
    }

    fn look_as_owner(&self, board: &mut dyn Board) -> Result<(), BoardError> {
        let notice = self.state().notice.take();
        if let Some(notice) = notice {
            let text = serde_json::to_vec(&notice).unwrap_or_default();
            if let Err(error) = board.post(&text) {
                let _newer = self.state().notice.get_or_insert(notice);
                return Err(error);
            }
        }
        let settled = std::mem::take(&mut self.state().settled);
        for digest in settled {
            board.remove(&digest)?;
        }
        for offer in board.offers()? {
            tracing::info!("another runner heard an event that this one did not keep");
            self.state().add(Held {
                offer,
                since: Instant::now(),
                copies: Copies::OnBoard,
            });
        }
        Ok(())
    }

    fn look_as_listener(&self, board: &mut dyn Board) -> Result<(), BoardError> {
        if let Some(notice) = board.notice()? {
            match serde_json::from_slice::<BTreeSet<Subscription>>(&notice) {
                Ok(notice) => self.follow(notice),
                Err(error) => tracing::warn!(%error, "a notice that cannot be read"),
            }
        }
        self.state().age();
        let waiting = self.state().waiting();
        if waiting.is_empty() {
            return Ok(());
        }
        let digests: Vec<_> = waiting.iter().map(Held::digest).collect();
        let known = board.known(&digests)?;
        self.state().held.retain(|h| !known.contains(&h.digest()));
        for held in waiting {
            // It stays here until the Plot knows it: the board may be full.
            if !known.contains(&held.digest()) && held.copies == Copies::Here {
                board.leave(&held.offer)?;
                self.left(&held.digest());
            }
        }
        Ok(())
    }

    /// Listens to what the owner listens to.
    fn follow(&self, notice: BTreeSet<Subscription>) {
        let _changed = self.wanted.send_if_modified(|wanted| {
            let is_new = *wanted != notice;
            *wanted = notice;
            is_new
        });
    }

    fn left(&self, digest: &[u8; 32]) {
        let mut state = self.state();
        if let Some(held) = state.held.iter_mut().find(|held| held.digest() == *digest) {
            held.copies = Copies::OnBoard;
        }
    }
}

impl Ear {
    /// Listens over `upstream`, and shares it over `board` with other runners, if there are any.
    pub(super) fn open(login: Arc<Login>, upstream: Upstream, board: Option<SharedBoard>) -> Self {
        let shared = Arc::new(Shared::new());
        let (told, outcomes) = watch::channel(Outcomes::new());
        let (sender, heard) = mpsc::channel(WAITING);
        let mut tasks = JoinSet::new();
        let _hearing = tasks.spawn(Arc::clone(&shared).hear(heard));
        if let Some(board) = board {
            let _looking = tasks.spawn(Arc::clone(&shared).look(board));
        }
        let running = Arc::clone(&shared);
        let _listening = tasks.spawn(async move {
            let wanted = running.wanted.subscribe();
            let ended = match upstream.run(wanted, told, sender).await {
                Ended::Refused(why) => Stopped::Refused(format!("Twitch says {why}")),
                Ended::ConsumerGone | _ => {
                    Stopped::Unusable("the connection to Twitch ended".to_owned())
                }
            };
            running.state().ended = Some(ended);
            running.changed.notify_one();
        });
        Self {
            login,
            shared,
            outcomes,
            _tasks: tasks,
        }
    }

    pub(super) const fn login(&self) -> &Arc<Login> {
        &self.login
    }

    /// What Twitch says to the subscriptions, as it changes.
    pub(super) fn outcomes(&self) -> watch::Receiver<Outcomes> {
        self.outcomes.clone()
    }

    /// This runner owns the Plot until the result is dropped.
    pub(super) fn own(self: Arc<Self>) -> Owner {
        self.shared.state().role = Role::Owning;
        Owner(self)
    }
}

/// The right to take events for the Plot.
#[derive(Debug)]
pub(super) struct Owner(Arc<Ear>);

impl Owner {
    pub(super) fn login(&self) -> &Login {
        self.0.login()
    }

    pub(super) fn outcomes(&self) -> watch::Receiver<Outcomes> {
        self.0.outcomes()
    }

    /// What is listened to.
    pub(super) fn wanted(&self) -> BTreeSet<Subscription> {
        self.0.shared.wanted.borrow().clone()
    }

    /// Listens to `subscription` too.
    pub(super) fn want(&self, subscription: &Subscription) {
        let _changed = self.0.shared.wanted.send_if_modified(|wanted| {
            let is_new = !wanted.contains(subscription);
            if is_new {
                let _inserted = wanted.insert(subscription.clone());
            }
            is_new
        });
    }

    /// Listens to nothing but `subscriptions`, and has the other runners do so.
    pub(super) fn settle_for(&self, subscriptions: &BTreeSet<Subscription>) {
        let _former = self.0.shared.wanted.send_replace(subscriptions.clone());
        self.0.shared.state().notice = Some(subscriptions.clone());
    }

    /// Waits for the next event for the Plot. Can be cancelled.
    ///
    /// The same one comes again until it is [settled](Self::settled).
    pub(super) async fn next(&self) -> Result<Offer, Stopped> {
        loop {
            let next = {
                let mut state = self.0.shared.state();
                state.age();
                (
                    state.held.front().map(|h| h.offer.clone()),
                    state.ended.clone(),
                )
            };
            match next {
                (Some(offer), _) => return Ok(offer),
                (None, Some(ended)) => return Err(ended),
                (None, None) => self.0.shared.changed.notified().await,
            }
        }
    }

    /// The Plot has `offer`.
    pub(super) fn settled(&self, offer: &Offer) {
        let digest = *offer.identity().known().digest();
        let mut state = self.0.shared.state();
        let of = state.held.iter().position(|held| held.digest() == digest);
        if let Some(held) = of.and_then(|at| state.held.remove(at))
            && held.copies == Copies::OnBoard
        {
            state.settled.push(digest);
        }
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.0.shared.state().role = Role::Listening;
    }
}

#[cfg(test)]
mod tests {
    use lenticel_core::{Arrival, MemoryPlot, PlotStore as _, ReceivedEvent, UpstreamCursor};

    use super::*;

    fn offer(name: u8, arrived_ms: u64) -> Offer {
        let until = arrived_ms.saturating_add(60_000);
        Offer::new(Identity::new([name; 32], arrived_ms, until), vec![name])
    }

    /// A runner that heard `offers` a while ago.
    fn runner(role: Role, offers: &[Offer]) -> Shared {
        let shared = Shared::new();
        let mut state = shared.state();
        state.role = role;
        for offer in offers {
            state.add(Held {
                offer: offer.clone(),
                since: Instant::now().checked_sub(PATIENCE).expect("a while"),
                copies: Copies::Here,
            });
        }
        drop(state);
        shared
    }

    fn holds(shared: &Shared) -> Vec<Offer> {
        shared
            .state()
            .held
            .iter()
            .map(|held| held.offer.clone())
            .collect()
    }

    #[test]
    fn a_listener_offers_only_what_the_plot_does_not_know() {
        let mut plot = MemoryPlot::new();
        let (known, missing) = (offer(1, now_ms()), offer(2, now_ms()));
        let generation = plot.claim().expect("claim").generation();
        let event = ReceivedEvent::new(UpstreamCursor::new(1, vec![1]), vec![1]);
        let arrival = Arrival::Named(event, known.identity());
        let _new = plot.receive(generation, &arrival).expect("receive");

        let listener = runner(Role::Listening, &[known, missing.clone()]);
        listener.look_once(&mut plot).expect("look");
        assert_eq!(
            plot.offers().expect("offers"),
            std::slice::from_ref(&missing)
        );
        assert_eq!(holds(&listener), [missing], "until the Plot knows it");
    }

    #[test]
    fn a_listener_waits_before_it_offers_and_forgets_what_is_too_old() {
        let mut plot = MemoryPlot::new();
        let listener = runner(Role::Listening, &[offer(1, 0)]);
        listener.state().add(Held {
            offer: offer(2, now_ms()),
            since: Instant::now(),
            copies: Copies::Here,
        });
        listener.look_once(&mut plot).expect("look");
        assert_eq!(plot.offers().expect("offers"), []);
        assert_eq!(holds(&listener).len(), 1, "the new one waits");
    }

    #[test]
    fn an_owner_takes_offers_and_clears_the_board() {
        let mut plot = MemoryPlot::new();
        let left = offer(1, now_ms());
        plot.leave(&left).expect("leave");
        let shared = Arc::new(runner(Role::Owning, &[]));
        shared.look_once(&mut plot).expect("look");
        assert_eq!(holds(&shared), [left]);

        let held = shared.state().held.pop_front().expect("held");
        shared.state().settled.push(held.digest());
        shared.look_once(&mut plot).expect("look");
        assert_eq!(plot.offers().expect("offers"), []);
        assert_eq!(holds(&shared), []);
    }

    #[test]
    fn listeners_hear_what_the_owner_wants() {
        let mut plot = MemoryPlot::new();
        let wanted = Subscription::new("a", "1", "{}").expect("JSON");
        let owner = runner(Role::Owning, &[]);
        owner.state().notice = Some(BTreeSet::from([wanted.clone()]));
        owner.look_once(&mut plot).expect("look");

        let listener = runner(Role::Listening, &[]);
        listener.look_once(&mut plot).expect("look");
        assert_eq!(*listener.wanted.borrow(), BTreeSet::from([wanted]));
    }
}

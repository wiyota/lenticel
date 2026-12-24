// -*- mode: Bluespec; -*-
/// An upstream that sends an event once and never again, such as Twitch's EventSub over WebSocket.
///
/// Every runner listens, also those that wait for the lease. What one of them hears it holds in
/// memory until the Plot has it:
///
/// - The owner keeps what it heard itself (`receive`), as `Arrival::Named`.
/// - Any other listener looks from time to time which of the events that it holds the Plot knows.
///   What is missing it leaves in the store next to the Plot (`offer`), and the owner keeps it from
///   there (`take`). So only the owner ever writes the Plot, under its generation.
/// - An event is too old some time after it arrived (`expire`). Nobody keeps it then, not even
///   from a listener that was frozen meanwhile, so the Plot may forget its name (`forget`).
///
/// Everything about turns is in `lenticel.qnt`; a turn is one step here. A new owner needs no
/// step of its own: whoever has the lease does what the owner does.
module listeners {
  val Events = 1.to(3)
  val Runners = 1.to(3)

  // The Plot, and what is left next to it.
  var inbox: List[int]
  var known: Set[int]
  var offered: Set[int]
  // The runners: which are alive, which one owns the Plot, and what each holds.
  var alive: Set[int]
  var owner: int
  var held: int -> Set[int]
  // Upstream: what has happened, and what is too old by now.
  var happened: Set[int]
  var tooOld: Set[int]
  // Ghosts.
  var heardBy: int -> Set[int]
  var kept: Set[int]
  var turns: List[int]

  action init = all {
    inbox' = List(),
    known' = Set(),
    offered' = Set(),
    alive' = Runners,
    owner' = 1,
    held' = Runners.mapBy(_ => Set()),
    happened' = Set(),
    tooOld' = Set(),
    heardBy' = Events.mapBy(_ => Set()),
    kept' = Set(),
    turns' = List(),
  }

  action plotUnchanged = all {
    inbox' = inbox,
    known' = known,
    kept' = kept,
    turns' = turns,
  }

  action runnersUnchanged = all {
    alive' = alive,
    owner' = owner,
  }

  action upstreamUnchanged = all {
    happened' = happened,
    tooOld' = tooOld,
    heardBy' = heardBy,
  }

  /// Upstream sends an event over every connection. Those that are broken miss it for good.
  action happen(e: int, by: Set[int]): bool = all {
    not(happened.contains(e)),
    happened' = happened.union(Set(e)),
    tooOld' = tooOld,
    heardBy' = heardBy.set(e, by),
    held' = Runners.mapBy(r => if (by.contains(r)) held.get(r).union(Set(e)) else held.get(r)),
    offered' = offered,
    plotUnchanged,
    runnersUnchanged,
  }

  /// `PlotStore::receive`: a known event changes nothing.
  action keep(e: int): bool = all {
    not(tooOld.contains(e)),
    if (known.contains(e)) plotUnchanged else all {
      inbox' = inbox.append(e),
      known' = known.union(Set(e)),
      kept' = kept.union(Set(e)),
      turns' = turns,
    },
    runnersUnchanged,
    upstreamUnchanged,
  }

  /// The owner keeps what it heard.
  action receive(e: int): bool = all {
    held.get(owner).contains(e),
    keep(e),
    held' = held.setBy(owner, h => h.exclude(Set(e))),
    offered' = offered,
  }

  /// The owner keeps what another one left for it.
  action take(e: int): bool = all {
    offered.contains(e),
    keep(e),
    offered' = offered.exclude(Set(e)),
    held' = held,
  }

  /// A listener finds that the Plot does not know an event.
  action offer(r: int, e: int): bool = all {
    alive.contains(r),
    r != owner,
    held.get(r).contains(e),
    not(known.contains(e)),
    offered' = offered.union(Set(e)),
    held' = held.setBy(r, h => h.exclude(Set(e))),
    plotUnchanged,
    runnersUnchanged,
    upstreamUnchanged,
  }

  /// A listener drops an event that the Plot knows, or that is too old.
  action drop(r: int, e: int): bool = all {
    held.get(r).contains(e),
    known.contains(e) or tooOld.contains(e),
    held' = held.setBy(r, h => h.exclude(Set(e))),
    offered' = offered,
    plotUnchanged,
    runnersUnchanged,
    upstreamUnchanged,
  }

  /// A runner dies, with all that it holds.
  action die(r: int): bool = all {
    alive.contains(r),
    alive.size() > 1,
    alive' = alive.exclude(Set(r)),
    held' = held.set(r, Set()),
    owner' = owner,
    offered' = offered,
    plotUnchanged,
    upstreamUnchanged,
  }

  /// Another one has the lease now. The former owner may be alive, and goes on listening.
  action takeOver(r: int): bool = all {
    alive.contains(r),
    r != owner,
    owner' = r,
    alive' = alive,
    held' = held,
    offered' = offered,
    plotUnchanged,
    upstreamUnchanged,
  }

  /// The turn of the oldest event commits.
  action commit: bool = all {
    alive.contains(owner),
    inbox.length() > 0,
    inbox' = inbox.tail(),
    turns' = turns.append(inbox.head()),
    known' = known,
    kept' = kept,
    held' = held,
    offered' = offered,
    runnersUnchanged,
    upstreamUnchanged,
  }

  /// Time passes. Listeners and offers may still have the event.
  action expire(e: int): bool = all {
    happened.contains(e),
    not(tooOld.contains(e)),
    tooOld' = tooOld.union(Set(e)),
    happened' = happened,
    heardBy' = heardBy,
    held' = held,
    offered' = offered,
    plotUnchanged,
    runnersUnchanged,
  }

  /// The Plot forgets the name of an event that is too old.
  action forget(e: int): bool = all {
    tooOld.contains(e),
    known' = known.exclude(Set(e)),
    offered' = offered.exclude(Set(e)),
    inbox' = inbox,
    kept' = kept,
    turns' = turns,
    held' = held,
    runnersUnchanged,
    upstreamUnchanged,
  }

  action step = {
    nondet e = Events.oneOf()
    nondet r = Runners.oneOf()
    nondet by = alive.powerset().oneOf()
    any {
      happen(e, by),
      all { alive.contains(owner), receive(e) },
      all { alive.contains(owner), take(e) },
      offer(r, e),
      drop(r, e),
      die(r),
      takeOver(r),
      commit,
      expire(e),
      forget(e),
    }
  }

  /// No event has two turns, or one while it waits, though several runners heard it.
  // @invariant
  val handledOnce: bool =
    Events.forall(e =>
      turns.select(t => t == e).length() + inbox.select(i => i == e).length() <= 1)

  /// An event is lost only if every runner that heard it died, or nobody owned the Plot until it
  /// was too old.
  // @invariant
  val oneListenerIsEnough: bool =
    Events.forall(e => or {
      heardBy.get(e).intersect(alive) == Set(),
      tooOld.contains(e),
      kept.contains(e),
      offered.contains(e),
      alive.exists(r => held.get(r).contains(e)),
    })

  /// Every kept event waits, or its turn ended.
  // @invariant
  val keptEventsAreHandled: bool =
    kept.forall(e =>
      turns.select(t => t == e).length() + inbox.select(i => i == e).length() == 1)

  // @invariant
  val safety: bool = and {
    handledOnce,
    oneListenerIsEnough,
    keptEventsAreHandled,
  }

  /// Not an invariant: shows that the runs get to where all events are handled and forgotten.
  val notDone: bool = not(turns.length() == 3 and known == Set())
}

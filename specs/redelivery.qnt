// -*- mode: Bluespec; -*-
/// An upstream that sends an event until it is told that the event arrived, such as Slack.
///
/// Models `Arrival::Named` in `crates/core/src/inbox.rs` and `PlotState::receive`:
///
/// - Upstream sends an event again while it has not heard of it, and also when what it was told
///   comes too late (`send` before `hear`).
/// - A runner keeps an event before it tells upstream. It may die in between, and what it says may
///   get lost.
/// - The Plot remembers the names of the events it kept, also after their turns, until upstream
///   no longer sends them (`giveUp`, `forget`).
///
/// Everything about turns is in `lenticel.qnt`; a turn is one step here.
module redelivery {
  type Copy = { event: int, of: int }

  val Events = 1.to(3)
  val Generations = 1.to(3)

  // The Plot.
  var generation: int
  var inbox: List[int]
  var known: Set[int]
  // The runner that owns it: what it kept or recognized, but did not tell upstream yet.
  var toTell: Set[int]
  // Upstream and the network. Copies of an event stay on their way until they arrive or are lost.
  var unheard: Set[int]
  var copies: Set[Copy]
  var told: Set[int]
  // Ghosts.
  var kept: Set[int]
  var turns: List[int]
  var sent: int

  action init = all {
    generation' = 1,
    inbox' = List(),
    known' = Set(),
    toTell' = Set(),
    unheard' = Events,
    copies' = Set(),
    told' = Set(),
    kept' = Set(),
    turns' = List(),
    sent' = 0,
  }

  action plotUnchanged = all {
    generation' = generation,
    inbox' = inbox,
    known' = known,
    kept' = kept,
    turns' = turns,
  }

  /// Upstream sends an event for the first time, or again.
  action send(e: int): bool = all {
    unheard.contains(e),
    sent < 8,
    copies' = copies.union(Set({ event: e, of: sent })),
    sent' = sent + 1,
    plotUnchanged,
    toTell' = toTell,
    unheard' = unheard,
    told' = told,
  }

  /// `PlotStore::receive` of a named event. A known one changes nothing, but upstream has to be
  /// told again.
  action receive(c: Copy): bool = all {
    copies.contains(c),
    copies' = copies.exclude(Set(c)),
    if (known.contains(c.event)) all {
      inbox' = inbox,
      known' = known,
      kept' = kept,
    } else all {
      inbox' = inbox.append(c.event),
      known' = known.union(Set(c.event)),
      kept' = kept.union(Set(c.event)),
    },
    toTell' = toTell.union(Set(c.event)),
    generation' = generation,
    turns' = turns,
    unheard' = unheard,
    told' = told,
    sent' = sent,
  }

  /// The runner tells upstream of an event that the Plot has.
  action tell(e: int): bool = all {
    toTell.contains(e),
    toTell' = toTell.exclude(Set(e)),
    told' = told.union(Set(e)),
    plotUnchanged,
    unheard' = unheard,
    copies' = copies,
    sent' = sent,
  }

  /// It arrives there.
  action hear(e: int): bool = all {
    told.contains(e),
    told' = told.exclude(Set(e)),
    unheard' = unheard.exclude(Set(e)),
    plotUnchanged,
    toTell' = toTell,
    copies' = copies,
    sent' = sent,
  }

  /// The connection breaks: whatever was on its way is lost.
  action disconnect: bool = all {
    copies' = Set(),
    told' = Set(),
    toTell' = Set(),
    plotUnchanged,
    unheard' = unheard,
    sent' = sent,
  }

  /// The runner dies, and another one claims the Plot. Upstream has not noticed yet.
  action takeOver: bool = all {
    generation < 3,
    generation' = generation + 1,
    toTell' = Set(),
    copies' = Set(),
    inbox' = inbox,
    known' = known,
    kept' = kept,
    turns' = turns,
    unheard' = unheard,
    told' = told,
    sent' = sent,
  }

  /// The turn of the oldest event commits.
  action commit: bool = all {
    inbox.length() > 0,
    inbox' = inbox.tail(),
    turns' = turns.append(inbox.head()),
    generation' = generation,
    known' = known,
    kept' = kept,
    toTell' = toTell,
    unheard' = unheard,
    copies' = copies,
    told' = told,
    sent' = sent,
  }

  /// The time after which upstream no longer sends the event is over (`until_ms`), so nothing
  /// of it is on its way either, and the Plot forgets its name.
  action forget(e: int): bool = all {
    not(unheard.contains(e)),
    copies.forall(c => c.event != e),
    known' = known.exclude(Set(e)),
    generation' = generation,
    inbox' = inbox,
    kept' = kept,
    turns' = turns,
    toTell' = toTell,
    unheard' = unheard,
    copies' = copies,
    told' = told,
    sent' = sent,
  }

  action step = {
    nondet e = Events.oneOf()
    any {
      send(e),
      all {
        copies != Set(),
        nondet c = copies.oneOf()
        receive(c),
      },
      tell(e),
      hear(e),
      disconnect,
      takeOver,
      commit,
      forget(e),
    }
  }

  /// No event has two turns, or one while it waits.
  // @invariant
  val handledOnce: bool =
    Events.forall(e =>
      turns.select(t => t == e).length() + inbox.select(i => i == e).length() <= 1)

  /// Upstream stops sending only what the Plot has, so nothing is lost.
  // @invariant
  val nothingIsLost: bool =
    Events.forall(e => unheard.contains(e) or kept.contains(e))

  /// Every kept event waits, or its turn ended.
  // @invariant
  val keptEventsAreHandled: bool =
    kept.forall(e =>
      turns.select(t => t == e).length() + inbox.select(i => i == e).length() == 1)

  // @invariant
  val safety: bool = and {
    handledOnce,
    nothingIsLost,
    keptEventsAreHandled,
  }

  /// Not an invariant: shows that the runs get to where all events are handled and forgotten.
  val notDone: bool = not(turns.length() == 3 and unheard == Set() and known == Set())
}

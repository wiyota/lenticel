// -*- mode: Bluespec; -*-

/// Formal protocol model of Lenticel's durable boundary (`crates/core`, v0.5):
///
/// - Two-step fence-first `claim()` (`beginClaim` then `finishClaim`), fresh
///   generation per container start/restart, and `IntentOutcome::RecordedNew`.
/// - Epoch-tagged session bootstrap & resume cursor (`openNewSession`,
///   `effectiveResumeCursor`): opening or resetting a session stores
///   `(sessionEpoch, sessionStartCursor)` atomically. Before any turn commits
///   in `sessionEpoch`, `effectiveResumeCursor` resolves to `sessionStartCursor`
///   (ignoring stale `upstreamCursorPos` from an older epoch); `commitTurn`
///   advances `(upstreamCursorEpoch, upstreamCursorPos)` without skipping
///   queued uncommitted events.
/// - Kept events (`plot.inbox`, `keepUpstreamEvent`): an upstream such as Discord forgets
///   what it was told arrived. Its events are durable before that, and outlive the runner
///   and the session.
/// - Turn identity (`plot.open`, `openTurn`): the effect journal and the attempt
///   count belong to one event, not to a position. Another event may take the
///   position only when the turn holding it is abandoned (`isAbandoned`): its
///   container is gone and nothing will deliver its event again.
/// - Jobs (`plot.jobs`, `leaveJob`, `withdrawJob`): another program leaves them with the Plot.
///   A turn ends its job in the write that ends the turn, so whoever left it learns of one end,
///   and a turn whose job was withdrawn never commits.
/// - Parallel partial-crash hold & release (`parkUnknownRequest` /
///   `releaseParkedIntent` / `timeoutParkedDiverged`).
module lenticel {
  // ------------------------------------------------------------------
  // Bounds
  // ------------------------------------------------------------------

  pure val MaxGen: int = 4
  pure val MaxTurn: int = 3
  pure val MaxAttempts: int = 2

  pure val Generations: Set[int] = 1.to(MaxGen)
  pure val Turns: Set[int] = 1.to(MaxTurn)
  pure val Fingerprints: Set[int] = Set(10, 20)
  pure val Occs: Set[int] = Set(0, 1)
  pure val Keys: Set[int] = Set(1, 2)
  pure val Outcomes: Set[int] = Set(200, 504)
  pure val SessionStarts: Set[int] = Set(100, 500)
  pure val Jobs: Set[int] = Set(1, 2)

  // ------------------------------------------------------------------
  // Types
  // ------------------------------------------------------------------

  type Slot = {
    turn: int,
    fp: int,
    occ: int,
  }

  /// One event that can open a turn. Upstream events have `epoch >= 1` and the
  /// upstream `cursor` they carry; internal triggers have `epoch == 0` and a
  /// `cursor` unique to that firing; jobs have `epoch == -1` and their id.
  type Event = {
    epoch: int,
    cursor: int,
  }

  /// Durable `OpenTurn`; `turn == 0` when no turn is open.
  type OpenTurn = {
    turn: int,
    event: Event,
    openedBy: int,
    attempts: int,
    since: int,
  }

  /// `TurnNumber`: an open turn as others outside the Plot know it.
  type TurnNumber = { turn: int, since: int }

  type JournalEntry =
    | EmptySlot
    | InFlight
    | Completed(int)

  type StagedValue =
    | Untouched
    | StagedPut(int)
    | StagedDelete

  type JobEnd =
    | NoEnd
    | Replied
    | GivenUp
    | Withdrawn

  type ActiveContext = {
    turn: int,
    event: Event,
    expectedPos: int,
    priorSlots: Set[Slot],
    consumed: Set[Slot],
    parked: Set[Slot],
  }

  type TransmittedContext = {
    active: ActiveContext,
    slot: Slot,
    outcome: int,
  }

  type IntentContext = {
    active: ActiveContext,
    slot: Slot,
  }

  type WorkerPhase =
    | Unstarted
    | Claiming
    | Ready
    | Quarantined(ActiveContext)
    | Active(ActiveContext)
    | IntentRecorded(IntentContext)
    | Transmitted(TransmittedContext)
    | Halted

  type WorkerState = {
    phase: WorkerPhase,
    draft: int -> StagedValue,
  }

  type PlotState = {
    generation: int,
    inputPos: int,
    open: OpenTurn,
    sessionEpoch: int,
    sessionStartCursor: int,
    upstreamCursorEpoch: int,
    upstreamCursorPos: int,
    // Events kept before their turns end, oldest first.
    inbox: List[Event],
    // Jobs that were left and have not ended, oldest first.
    jobs: List[int],
    ended: int -> JobEnd,
    data: int -> int,
    effects: Slot -> JournalEntry,
    // Ghost: the event that wrote each journal entry (not stored by the code).
    writtenFor: Slot -> Event,
  }

  /// One logical request: the same event asking for the same thing again.
  type Request = {
    event: Event,
    fp: int,
    occ: int,
  }

  type WorldSend = {
    gen: int,
    request: Request,
  }

  type CommitEvent = {
    gen: int,
    turn: int,
    event: Event,
  }

  type MutationAudit = {
    writerGen: int,
    plotGen: int,
  }

  // ------------------------------------------------------------------
  // Pure helpers
  // ------------------------------------------------------------------

  pure val AllSlots: Set[Slot] =
    Turns.fold(Set(), (acc, t) =>
      acc.union(
        Fingerprints.fold(Set(), (fAcc, fp) =>
          fAcc.union(Occs.map(occ => { turn: t, fp: fp, occ: occ }))
        )
      )
    )

  pure val EmptyDraft: int -> StagedValue =
    Keys.mapBy(_ => Untouched)

  /// Mirrors `PlotSnapshot::effective_resume_point`: uses `upstreamCursorPos`
  /// iff its epoch matches `sessionEpoch`, else `sessionStartCursor`.
  pure def effectiveResumeCursor(p: PlotState): int =
    if (p.upstreamCursorEpoch == p.sessionEpoch) {
      p.upstreamCursorPos
    } else {
      p.sessionStartCursor
    }

  pure val NoEvent: Event = { epoch: 0, cursor: 0 }

  pure val NoTurn: OpenTurn = { turn: 0, event: NoEvent, openedBy: 0, attempts: 0, since: 0 }

  pure def isUpstream(e: Event): bool = e.epoch > 0

  pure def requestOf(e: Event, s: Slot): Request =
    { event: e, fp: s.fp, occ: s.occ }

  pure def isKept(p: PlotState, e: Event): bool =
    p.inbox.select(kept => kept == e).length() > 0

  pure def jobEvent(job: int): Event = { epoch: -1, cursor: job }

  pure def isJob(e: Event): bool = e.epoch < 0

  pure def isWaiting(p: PlotState, job: int): bool =
    p.jobs.select(left => left == job).length() > 0

  /// Whether the event of `e`'s turn can still end: a withdrawn job cannot (`JobGone`).
  pure def canEnd(p: PlotState, e: Event): bool = isJob(e) implies isWaiting(p, e.cursor)

  /// The write that ends the turn of a job takes the job away and leaves its end.
  pure def finishJob(p: PlotState, e: Event, end: JobEnd): PlotState =
    if (isJob(e)) {
      ...p,
      jobs: p.jobs.select(left => left != e.cursor),
      ended: p.ended.put(e.cursor, end),
    } else p

  /// Mirrors `OpenTurn::is_abandoned`, and the inbox that `discard_abandoned` looks at first: the container that ran the turn is gone,
  /// and its event cannot be delivered again.
  pure def isAbandoned(p: PlotState, g: int): bool = and {
    p.open.openedBy < g,
    not(isKept(p, p.open.event)),
    // `next_job` drops the turn of a withdrawn job.
    isJob(p.open.event) implies not(isWaiting(p, p.open.event.cursor)),
    or {
      not(isUpstream(p.open.event)),
      p.open.event.epoch != p.sessionEpoch,
    },
  }

  /// The turn worker `g` itself opened is still the open one (`verify_opened`).
  pure def holdsTurn(p: PlotState, g: int, a: ActiveContext): bool = and {
    p.generation == g,
    p.inputPos == a.expectedPos,
    p.open.turn == a.turn,
    p.open.openedBy == g,
  }

  /// Mirrors `finish_event`: a kept event leaves the inbox; the cursor is past it already.
  /// The end of another upstream event moves the cursor; internal turns leave it alone.
  pure def advanceCursor(p: PlotState, e: Event): PlotState =
    if (isKept(p, e)) {
      { ...p, inbox: p.inbox.select(kept => kept != e) }
    } else if (isUpstream(e) and p.inbox.length() == 0) {
      { ...p, upstreamCursorEpoch: e.epoch, upstreamCursorPos: e.cursor }
    } else p

  pure def isEmptyEntry(entry: JournalEntry): bool =
    match entry {
      | EmptySlot => true
      | _ => false
    }

  pure def isInFlightEntry(entry: JournalEntry): bool =
    match entry {
      | InFlight => true
      | _ => false
    }

  pure def isCompletedEntry(entry: JournalEntry): bool =
    match entry {
      | Completed(_) => true
      | _ => false
    }

  pure def recordedSlotsForTurn(
    effects: Slot -> JournalEntry,
    turn: int
  ): Set[Slot] =
    AllSlots.filter(s => s.turn == turn and not(isEmptyEntry(effects.get(s))))

  pure def applyDraftKey(committed: int, staged: StagedValue): int =
    match staged {
      | Untouched => committed
      | StagedPut(v) => v
      | StagedDelete => 0
    }

  pure def applyDraft(data: int -> int, draft: int -> StagedValue): int -> int =
    Keys.mapBy(k => applyDraftKey(data.get(k), draft.get(k)))

  pure def pruneTurnEffects(
    effects: Slot -> JournalEntry,
    committedTurn: int
  ): Slot -> JournalEntry =
    AllSlots.mapBy(s => if (s.turn == committedTurn) EmptySlot else effects.get(s))

  pure def isClaimingPhase(phase: WorkerPhase): bool =
    match phase {
      | Claiming => true
      | _ => false
    }

  pure def isActivePhase(phase: WorkerPhase): bool =
    match phase {
      | Active(_) => true
      | _ => false
    }

  pure def activePayload(phase: WorkerPhase): ActiveContext =
    match phase {
      | Active(a) => a
      | _ => {
          turn: 0,
          event: NoEvent,
          expectedPos: 0,
          priorSlots: Set(),
          consumed: Set(),
          parked: Set(),
        }
    }

  pure def isReadyPhase(phase: WorkerPhase): bool =
    match phase {
      | Ready => true
      | _ => false
    }

  pure def isQuarantinedPhase(phase: WorkerPhase): bool =
    match phase {
      | Quarantined(_) => true
      | _ => false
    }

  pure def quarantinedPayload(phase: WorkerPhase): ActiveContext =
    match phase {
      | Quarantined(a) => a
      | _ => activePayload(phase)
    }

  pure def isIntentPhase(phase: WorkerPhase): bool =
    match phase {
      | IntentRecorded(_) => true
      | _ => false
    }

  pure def intentPayload(phase: WorkerPhase): IntentContext =
    match phase {
      | IntentRecorded(ic) => ic
      | _ => {
          active: {
            turn: 0,
            event: NoEvent,
            expectedPos: 0,
            priorSlots: Set(),
            consumed: Set(),
            parked: Set(),
          },
          slot: { turn: 0, fp: 0, occ: 0 },
        }
    }

  pure def isTransmittedPhase(phase: WorkerPhase): bool =
    match phase {
      | Transmitted(_) => true
      | _ => false
    }

  pure def transmittedPayload(phase: WorkerPhase): TransmittedContext =
    match phase {
      | Transmitted(tc) => tc
      | _ => {
          active: {
            turn: 0,
            event: NoEvent,
            expectedPos: 0,
            priorSlots: Set(),
            consumed: Set(),
            parked: Set(),
          },
          slot: { turn: 0, fp: 0, occ: 0 },
          outcome: 0,
        }
    }

  // ------------------------------------------------------------------
  // State
  // ------------------------------------------------------------------

  var plot: PlotState
  var workers: int -> WorkerState
  /// Number of upstream events received in the active `plot.sessionEpoch`
  /// (committed + queued in Connection-port memory).
  var epochEventsReceived: int
  /// Upstream sends nothing up to here again: it was acknowledged, or sent again once.
  var forgottenCursor: int
  /// Ghost: every event that was ever kept, in order.
  var keptLog: List[Event]
  var worldSends: List[WorldSend]
  var commitLog: List[CommitEvent]
  var mutationLog: List[MutationAudit]
  var explicitRetries: Set[Request]
  /// The numbers of the turns that opened for a new event, in order.
  var openings: List[TurnNumber]

  // ------------------------------------------------------------------
  // Initialization
  // ------------------------------------------------------------------

  action init: bool = all {
    plot' = {
      generation: 0,
      inputPos: 0,
      open: NoTurn,
      sessionEpoch: 0,
      sessionStartCursor: 0,
      upstreamCursorEpoch: 0,
      upstreamCursorPos: 0,
      inbox: List(),
      jobs: List(),
      ended: Jobs.mapBy(_ => NoEnd),
      data: Keys.mapBy(_ => 0),
      effects: AllSlots.mapBy(_ => EmptySlot),
      writtenFor: AllSlots.mapBy(_ => NoEvent),
    },
    workers' = Generations.mapBy(_ => {
      phase: Unstarted,
      draft: EmptyDraft,
    }),
    epochEventsReceived' = 0,
    forgottenCursor' = 0,
    keptLog' = List(),
    worldSends' = List(),
    commitLog' = List(),
    mutationLog' = List(),
    explicitRetries' = Set(),
    openings' = [],
  }

  // ------------------------------------------------------------------
  // Transitions
  // ------------------------------------------------------------------

  /// Upstream pushes a new event in the current `sessionEpoch` into Connection-port memory.
  action receiveUpstreamEvent: bool = all {
    plot.sessionEpoch > 0,
    epochEventsReceived < MaxTurn,
    epochEventsReceived' = epochEventsReceived + 1,
    forgottenCursor' = forgottenCursor,
    keptLog' = keptLog,
    plot' = plot,
    workers' = workers,
    worldSends' = worldSends,
    commitLog' = commitLog,
    mutationLog' = mutationLog,
    explicitRetries' = explicitRetries,
    openings' = openings,
  }

  /// `receive`: keeps the event after the resume cursor, before upstream hears of it, also
  /// while a turn is open. Only then may upstream forget it.
  action keepUpstreamEvent(g: int): bool = {
    val event = { epoch: plot.sessionEpoch, cursor: effectiveResumeCursor(plot) + 1 }
    all {
      plot.sessionEpoch > 0,
      plot.generation == g,
      event.cursor <= plot.sessionStartCursor + epochEventsReceived,
      plot' = {
        ...plot,
        inbox: plot.inbox.append(event),
        upstreamCursorEpoch: event.epoch,
        upstreamCursorPos: event.cursor,
      },
      workers' = workers,
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog.append(event),
      worldSends' = worldSends,
      commitLog' = commitLog,
      mutationLog' = mutationLog.append({ writerGen: g, plotGen: plot.generation }),
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// A heartbeat or a `Resume` names the resume cursor, and upstream forgets what is before.
  /// (That a `Resume` also makes it forget what it sends in answer is not modelled: a runner
  /// that dies before it keeps that loses the session, whatever the Plot does.)
  action acknowledgeUpstream: bool = all {
    plot.sessionEpoch > 0,
    forgottenCursor' = effectiveResumeCursor(plot),
    plot' = plot,
    workers' = workers,
    epochEventsReceived' = epochEventsReceived,
    keptLog' = keptLog,
    worldSends' = worldSends,
    commitLog' = commitLog,
    mutationLog' = mutationLog,
    explicitRetries' = explicitRetries,
    openings' = openings,
  }

  /// Step 1 of `claim()`: raise `plot.generation` FIRST.
  action beginClaim: bool = {
    val nextGen = plot.generation + 1
    all {
      Generations.contains(nextGen),
      workers.get(nextGen).phase == Unstarted,
      plot' = { ...plot, generation: nextGen },
      workers' = workers.put(nextGen, {
        phase: Claiming,
        draft: EmptyDraft,
      }),
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      mutationLog' = mutationLog.append({ writerGen: nextGen, plotGen: nextGen }),
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Step 2 of `claim()`: read snapshot and verify `plot.generation == g`.
  action finishClaim(g: int): bool = {
    val w = workers.get(g)
    all {
      isClaimingPhase(w.phase),
      plot' = plot,
      if (plot.generation == g) {
        workers' = workers.put(g, {
          phase: Ready,
          draft: EmptyDraft,
        })
      } else {
        workers' = workers.put(g, { phase: Halted, draft: EmptyDraft })
      },
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      mutationLog' = mutationLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Container or runner crash: volatile draft is lost.
  action crashWorker(g: int): bool = {
    val w = workers.get(g)
    all {
      w.phase != Unstarted,
      w.phase != Halted,
      plot' = plot,
      workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      mutationLog' = mutationLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// `save_session_bootstrap` for a newly established or reset upstream session:
  /// atomically records `(sessionEpoch + 1, startCursor)` without overwriting
  /// `upstreamCursorEpoch` / `upstreamCursorPos`. Refused (here: disabled) while
  /// this worker runs an upstream turn that is not kept, which could no longer commit.
  action openNewSession(g: int, startCursor: int): bool = {
    val w = workers.get(g)
    all {
      isReadyPhase(w.phase) or (isActivePhase(w.phase) and (not(isUpstream(activePayload(w.phase).event)) or isKept(plot, activePayload(w.phase).event))),
      plot.sessionEpoch < 2,
      if (plot.generation == g) all {
        plot' = {
          ...plot,
          sessionEpoch: plot.sessionEpoch + 1,
          sessionStartCursor: startCursor,
        },
        workers' = workers,
        epochEventsReceived' = 1,
        forgottenCursor' = startCursor,
        keptLog' = keptLog,
        mutationLog' = mutationLog.append({ writerGen: g, plotGen: plot.generation }),
      } else all {
        plot' = plot,
        workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
        epochEventsReceived' = epochEventsReceived,
        forgottenCursor' = forgottenCursor,
        keptLog' = keptLog,
        mutationLog' = mutationLog,
      },
      worldSends' = worldSends,
      commitLog' = commitLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// `open_turn`: durably binds the position after `inputPos` to `event` and
  /// counts the delivery, before the event reaches the container.
  /// - same event as the open turn: count up, hand over its journal;
  /// - open turn abandoned: drop its journal and count, start at 1;
  /// - otherwise `TurnStillOpen`: disabled, the caller holds the event.
  /// Past `MaxAttempts` the worker is quarantined instead of running the event.
  action openTurn(g: int, event: Event): bool = {
    val w = workers.get(g)
    val turn = plot.inputPos + 1
    val sameEvent = plot.open.turn == turn and plot.open.event == event
    val attempts = if (sameEvent) plot.open.attempts + 1 else 1
    // The generation that first delivered the event names the turn, with its position.
    val since = if (sameEvent) plot.open.since else g
    val effects = if (sameEvent) plot.effects else pruneTurnEffects(plot.effects, turn)
    val opened = {
      turn: turn,
      event: event,
      expectedPos: plot.inputPos,
      priorSlots: recordedSlotsForTurn(effects, turn),
      consumed: Set(),
      parked: Set(),
    }
    all {
      isReadyPhase(w.phase),
      turn <= MaxTurn,
      if (plot.generation == g) all {
        plot.open.turn == 0 or sameEvent or isAbandoned(plot, g),
        plot' = {
          ...plot,
          open: { turn: turn, event: event, openedBy: g, attempts: attempts, since: since },
          effects: effects,
        },
        workers' = workers.put(g, {
          phase: if (attempts > MaxAttempts) Quarantined(opened) else Active(opened),
          draft: EmptyDraft,
        }),
        mutationLog' = mutationLog.append({ writerGen: g, plotGen: plot.generation }),
        openings' = if (sameEvent) openings else openings.append({ turn: turn, since: since }),
      } else all {
        plot' = plot,
        workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
        mutationLog' = mutationLog,
        openings' = openings,
      },
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      explicitRetries' = explicitRetries,
    }
  }

  /// The oldest kept event, whatever became of its session.
  action openKeptTurn(g: int): bool = all {
    plot.inbox.length() > 0,
    openTurn(g, plot.inbox.head()),
  }

  /// The next event of an upstream that redelivers after a resume, straight to its turn.
  /// `NotNextEvent` (here: disabled) while kept events wait.
  action openUpstreamTurn(g: int): bool = all {
    plot.sessionEpoch > 0,
    plot.inbox.length() == 0,
    effectiveResumeCursor(plot) < plot.sessionStartCursor + epochEventsReceived,
    openTurn(g, { epoch: plot.sessionEpoch, cursor: effectiveResumeCursor(plot) + 1 }),
  }

  /// A timer fires or a webhook arrives; the id is unique to this firing.
  action openInternalTurn(g: int): bool =
    openTurn(g, { epoch: 0, cursor: g * 10 + plot.inputPos + 1 })

  /// Another program leaves a job, whoever owns the Plot, and may do so again if the answer got
  /// lost. One that is there or has ended is known.
  action leaveJob(job: int): bool = all {
    not(isWaiting(plot, job)),
    plot.ended.get(job) == NoEnd,
    changeJobs({ ...plot, jobs: plot.jobs.append(job) }),
  }

  /// Whoever left the job no longer waits for it, also while its turn runs.
  action withdrawJob(job: int): bool = all {
    isWaiting(plot, job),
    changeJobs({
      ...plot,
      jobs: plot.jobs.select(left => left != job),
      ended: plot.ended.put(job, Withdrawn),
    }),
  }

  /// Nothing about jobs is fenced, and nothing else changes.
  action changeJobs(changed: PlotState): bool = all {
    plot' = changed,
    workers' = workers,
    epochEventsReceived' = epochEventsReceived,
    forgottenCursor' = forgottenCursor,
    keptLog' = keptLog,
    worldSends' = worldSends,
    commitLog' = commitLog,
    mutationLog' = mutationLog,
    explicitRetries' = explicitRetries,
    openings' = openings,
  }

  /// `next_job`: the one whose turn is open, else the oldest. Which of a job and an event comes
  /// first is the runner's choice.
  action openJobTurn(g: int): bool = all {
    plot.jobs.length() > 0,
    openTurn(g, jobEvent(
      if (isJob(plot.open.event) and isWaiting(plot, plot.open.event.cursor)) plot.open.event.cursor
      else plot.jobs.head()
    )),
  }

  /// Operator skips a quarantined poison turn.
  action skipPoisonTurn(g: int): bool = {
    val w = workers.get(g)
    val a = quarantinedPayload(w.phase)
    val advanced = finishJob(advanceCursor(plot, a.event), a.event, GivenUp)
    all {
      isQuarantinedPhase(w.phase),
      if (holdsTurn(plot, g, a) and canEnd(plot, a.event)) all {
        plot' = {
          ...advanced,
          inputPos: a.turn,
          open: NoTurn,
          effects: pruneTurnEffects(plot.effects, a.turn),
        },
        workers' = workers.put(g, { phase: Ready, draft: EmptyDraft }),
        commitLog' = commitLog.append({ gen: g, turn: a.turn, event: a.event }),
        mutationLog' = mutationLog.append({ writerGen: g, plotGen: plot.generation }),
      } else all {
        plot' = plot,
        workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
        commitLog' = commitLog,
        mutationLog' = mutationLog,
      },
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Turn and open-turn background writes coalesce into the active `Draft`.
  action stageTurnOrBackgroundWrite(g: int, k: int, valToPut: int): bool = {
    val w = workers.get(g)
    all {
      isActivePhase(w.phase),
      plot' = plot,
      workers' = workers.put(g, {
        ...w,
        draft: w.draft.put(k, StagedPut(valToPut)),
      }),
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      mutationLog' = mutationLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Replay hit on `(turn, fp, occ)` in ANY arrival order.
  action replayCompletedEffect(g: int, fp: int, occ: int): bool = {
    val w = workers.get(g)
    val a = activePayload(w.phase)
    val slot = { turn: a.turn, fp: fp, occ: occ }
    all {
      isActivePhase(w.phase),
      a.priorSlots.contains(slot),
      not(a.consumed.contains(slot)),
      isCompletedEntry(plot.effects.get(slot)),
      plot' = plot,
      workers' = workers.put(g, {
        ...w,
        phase: Active({ ...a, consumed: a.consumed.union(Set(slot)) }),
      }),
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      mutationLog' = mutationLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Unknown request arrives while prior journaled effects remain unconsumed
  /// (`HoldUntilPriorConsumed`): park without halting or sending.
  action parkUnknownRequest(g: int, fp: int, occ: int): bool = {
    val w = workers.get(g)
    val a = activePayload(w.phase)
    val slot = { turn: a.turn, fp: fp, occ: occ }
    all {
      isActivePhase(w.phase),
      a.priorSlots.exclude(a.consumed).size() > 0,
      not(a.priorSlots.contains(slot)),
      not(a.parked.contains(slot)),
      plot' = plot,
      workers' = workers.put(g, {
        ...w,
        phase: Active({ ...a, parked: a.parked.union(Set(slot)) }),
      }),
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      mutationLog' = mutationLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Once all `priorSlots` are consumed, a parked request releases as `SendNew`.
  action releaseParkedIntent(g: int, fp: int, occ: int): bool = {
    val w = workers.get(g)
    val a = activePayload(w.phase)
    val slot = { turn: a.turn, fp: fp, occ: occ }
    val nextActive = { ...a, parked: a.parked.exclude(Set(slot)) }
    all {
      isActivePhase(w.phase),
      a.parked.contains(slot),
      a.priorSlots.exclude(a.consumed).size() == 0,
      if (holdsTurn(plot, g, a) and isEmptyEntry(plot.effects.get(slot))) all {
        plot' = {
          ...plot,
          effects: plot.effects.put(slot, InFlight),
          writtenFor: plot.writtenFor.put(slot, a.event),
        },
        workers' = workers.put(g, {
          ...w,
          phase: IntentRecorded({ active: nextActive, slot: slot }),
        }),
        mutationLog' = mutationLog.append({ writerGen: g, plotGen: plot.generation }),
      } else all {
        plot' = plot,
        workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
        mutationLog' = mutationLog,
      },
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Hold timer expires with unconsumed prior records still unused -> halt.
  action timeoutParkedDiverged(g: int): bool = {
    val w = workers.get(g)
    val a = activePayload(w.phase)
    all {
      isActivePhase(w.phase),
      a.parked.size() > 0,
      a.priorSlots.exclude(a.consumed).size() > 0,
      plot' = plot,
      workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      mutationLog' = mutationLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Fresh outbound request when all `priorSlots` are already consumed.
  action recordFreshIntent(g: int, fp: int, occ: int): bool = {
    val w = workers.get(g)
    val a = activePayload(w.phase)
    val slot = { turn: a.turn, fp: fp, occ: occ }
    all {
      isActivePhase(w.phase),
      a.priorSlots.exclude(a.consumed).size() == 0,
      not(a.consumed.contains(slot)),
      not(a.parked.contains(slot)),
      if (holdsTurn(plot, g, a) and isEmptyEntry(plot.effects.get(slot))) all {
        plot' = {
          ...plot,
          effects: plot.effects.put(slot, InFlight),
          writtenFor: plot.writtenFor.put(slot, a.event),
        },
        workers' = workers.put(g, {
          ...w,
          phase: IntentRecorded({ active: a, slot: slot }),
        }),
        mutationLog' = mutationLog.append({ writerGen: g, plotGen: plot.generation }),
      } else all {
        plot' = plot,
        workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
        mutationLog' = mutationLog,
      },
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Ambiguous `InFlight` slot under `AmbiguousPolicy::Halt`.
  action haltOnAmbiguous(g: int, fp: int, occ: int): bool = {
    val w = workers.get(g)
    val a = activePayload(w.phase)
    val slot = { turn: a.turn, fp: fp, occ: occ }
    all {
      isActivePhase(w.phase),
      a.priorSlots.contains(slot),
      isInFlightEntry(plot.effects.get(slot)),
      plot' = plot,
      workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      mutationLog' = mutationLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Explicit `AmbiguousPolicy::RetrySend` gated by `prepare_ambiguous_retry`.
  action retryAmbiguousEffect(g: int, fp: int, occ: int): bool = {
    val w = workers.get(g)
    val a = activePayload(w.phase)
    val slot = { turn: a.turn, fp: fp, occ: occ }
    all {
      isActivePhase(w.phase),
      a.priorSlots.contains(slot),
      not(a.consumed.contains(slot)),
      isInFlightEntry(plot.effects.get(slot)),
      if (plot.generation == g) all {
        plot' = plot,
        workers' = workers.put(g, {
          ...w,
          phase: IntentRecorded({ active: a, slot: slot }),
        }),
        mutationLog' = mutationLog.append({ writerGen: g, plotGen: plot.generation }),
        explicitRetries' = explicitRetries.union(Set(requestOf(a.event, slot))),
        openings' = openings,
      } else all {
        plot' = plot,
        workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
        mutationLog' = mutationLog,
        explicitRetries' = explicitRetries,
        openings' = openings,
      },
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
    }
  }

  /// Physical network transmission for a turned request.
  action transmitToOutside(g: int, outcome: int): bool = {
    val w = workers.get(g)
    val ic = intentPayload(w.phase)
    all {
      isIntentPhase(w.phase),
      plot' = plot,
      workers' = workers.put(g, {
        ...w,
        phase: Transmitted({
          active: ic.active,
          slot: ic.slot,
          outcome: outcome,
        }),
      }),
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends.append({ gen: g, request: requestOf(ic.active.event, ic.slot) }),
      commitLog' = commitLog,
      mutationLog' = mutationLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// Effect port records outcome (HTTP response `200` or handled failure `504`).
  action recordEffectOutcome(g: int): bool = {
    val w = workers.get(g)
    val tc = transmittedPayload(w.phase)
    all {
      isTransmittedPhase(w.phase),
      if (plot.generation == g) all {
        plot' = {
          ...plot,
          effects: plot.effects.put(tc.slot, Completed(tc.outcome)),
        },
        workers' = workers.put(g, {
          ...w,
          phase: Active({
            ...tc.active,
            consumed: tc.active.consumed.union(Set(tc.slot)),
          }),
        }),
        mutationLog' = mutationLog.append({ writerGen: g, plotGen: plot.generation }),
      } else all {
        plot' = plot,
        workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
        mutationLog' = mutationLog,
      },
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      commitLog' = commitLog,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  /// `commit_turn`: applies the draft, advances `inputPos`, moves the upstream
  /// cursor to the turn's own event (internal turns leave it), closes the open
  /// turn and prunes its journal.
  action commitTurn(g: int): bool = {
    val w = workers.get(g)
    val a = activePayload(w.phase)
    val advanced = finishJob(advanceCursor(plot, a.event), a.event, Replied)
    val unconsumedInPlot = recordedSlotsForTurn(plot.effects, a.turn).exclude(a.consumed)
    all {
      isActivePhase(w.phase),
      if (holdsTurn(plot, g, a) and canEnd(plot, a.event) and a.parked.size() == 0 and unconsumedInPlot.size() == 0) all {
        plot' = {
          ...advanced,
          inputPos: a.turn,
          open: NoTurn,
          data: applyDraft(plot.data, w.draft),
          effects: pruneTurnEffects(plot.effects, a.turn),
        },
        workers' = workers.put(g, { phase: Ready, draft: EmptyDraft }),
        commitLog' = commitLog.append({ gen: g, turn: a.turn, event: a.event }),
        mutationLog' = mutationLog.append({ writerGen: g, plotGen: plot.generation }),
      } else all {
        plot' = plot,
        workers' = workers.put(g, { phase: Halted, draft: EmptyDraft }),
        commitLog' = commitLog,
        mutationLog' = mutationLog,
      },
      epochEventsReceived' = epochEventsReceived,
      forgottenCursor' = forgottenCursor,
      keptLog' = keptLog,
      worldSends' = worldSends,
      explicitRetries' = explicitRetries,
      openings' = openings,
    }
  }

  action step: bool = {
    nondet anyone = Generations.oneOf()
    nondet dice = 1.to(5).oneOf()
    // Mostly the owner acts, or few traces would come as far as the end of a turn.
    val g = if (dice == 1 or plot.generation == 0) anyone else plot.generation
    nondet k = Keys.oneOf()
    nondet v = Set(100, 200).oneOf()
    nondet fp = Fingerprints.oneOf()
    nondet occ = Occs.oneOf()
    nondet outcome = Outcomes.oneOf()
    nondet startCur = SessionStarts.oneOf()
    nondet job = Jobs.oneOf()
    any {
      receiveUpstreamEvent,
      keepUpstreamEvent(g),
      acknowledgeUpstream,
      openKeptTurn(g),
      beginClaim,
      finishClaim(g),
      crashWorker(g),
      openNewSession(g, startCur),
      openUpstreamTurn(g),
      openInternalTurn(g),
      leaveJob(job),
      withdrawJob(job),
      openJobTurn(g),
      skipPoisonTurn(g),
      stageTurnOrBackgroundWrite(g, k, v),
      replayCompletedEffect(g, fp, occ),
      parkUnknownRequest(g, fp, occ),
      releaseParkedIntent(g, fp, occ),
      timeoutParkedDiverged(g),
      recordFreshIntent(g, fp, occ),
      haltOnAmbiguous(g, fp, occ),
      retryAmbiguousEffect(g, fp, occ),
      transmitToOutside(g, outcome),
      recordEffectOutcome(g),
      commitTurn(g),
    }
  }

  // ------------------------------------------------------------------
  // Safety invariants
  // ------------------------------------------------------------------

  /// Every accepted Plot mutation came from the active generation in
  /// monotonically non-decreasing generation order.
  // @invariant
  val oneAuthority: bool =
    0.to(mutationLog.length() - 1).forall(i => {
      val m = mutationLog.nth(i)
      and {
        m.writerGen == m.plotGen,
        m.writerGen >= 1,
        m.writerGen <= plot.generation,
        i == 0 or mutationLog.nth(i - 1).writerGen <= m.writerGen,
      }
    })

  /// Every turn commits (or is explicitly skipped) at most once, in exact
  /// contiguous order `1..plot.inputPos`.
  // @invariant
  val contiguousAtMostOnceTurns: bool = and {
    commitLog.length() == plot.inputPos,
    0.to(commitLog.length() - 1).forall(i => commitLog.nth(i).turn == i + 1),
  }

  /// Whenever a session is open, `effectiveResumeCursor(plot)` always lies in
  /// the active epoch's range `[sessionStartCursor, sessionStartCursor + epochEventsReceived]`
  /// — never missing before the first turn commits, never pointing to a stale
  /// prior epoch after a session reset, and never skipping queued events.
  // @invariant
  val validSessionResume: bool =
    (plot.sessionEpoch > 0) implies and {
      effectiveResumeCursor(plot) >= plot.sessionStartCursor,
      effectiveResumeCursor(plot) <= plot.sessionStartCursor + epochEventsReceived,
    }

  /// No request of one event `(event, fp, occ)` is transmitted more than once
  /// unless a takeover explicitly invoked `RetrySend` on an `InFlight` record.
  // @invariant
  val noSilentDuplicateEffects: bool =
    0.to(worldSends.length() - 1).forall(i => {
      val r = worldSends.nth(i).request
      explicitRetries.contains(r) or worldSends.select(w => w.request == r).length() <= 1
    })

  /// Every journal entry was written for the event that holds the open turn.
  // @invariant
  val journalBelongsToOpenEvent: bool =
    AllSlots.forall(s =>
      isEmptyEntry(plot.effects.get(s)) or and {
        s.turn == plot.open.turn,
        plot.writtenFor.get(s) == plot.open.event,
      }
    )

  /// Upstream events of one epoch commit (or are skipped) in order, without a gap.
  // @invariant
  val noSkippedUpstreamEvents: bool =
    0.to(commitLog.length() - 1).forall(i => {
      val e = commitLog.nth(i).event
      val before = commitLog.slice(0, i).select(c => c.event.epoch == e.epoch)
      or {
        not(isUpstream(e)),
        before.length() == 0,
        before.nth(before.length() - 1).event.cursor + 1 == e.cursor,
      }
    })

  /// Upstream is never asked for an event that it forgot, which would end the session.
  // @invariant
  val nothingForgottenIsNeeded: bool =
    (plot.sessionEpoch > 0) implies forgottenCursor <= effectiveResumeCursor(plot)

  /// Every kept event waits, or its turn ended, also after a crash or the end of its session.
  /// None does both, and those that wait are in the order of their arrival.
  // @invariant
  val keptEventsAreHandled: bool = and {
    0.to(keptLog.length() - 1).forall(i => {
      val e = keptLog.nth(i)
      val hasEnded = commitLog.select(c => c.event == e).length() == 1
      hasEnded != isKept(plot, e)
    }),
    keptLog.select(e => isKept(plot, e)) == plot.inbox,
  }

  /// A job waits or has one end, never both. One that was withdrawn was not committed, and
  /// any other end is that of one turn, whose number of attempts is over or whose reply it is.
  // @invariant
  val jobsEndOnce: bool = Jobs.forall(job => {
    val ends = commitLog.select(c => c.event == jobEvent(job)).length()
    match plot.ended.get(job) {
      | NoEnd => ends == 0
      | Withdrawn => ends == 0 and not(isWaiting(plot, job))
      | _ => ends == 1 and not(isWaiting(plot, job))
    }
  })

  /// Committed turns leave no residual entries in `plot.effects`.
  // @invariant
  val cleanJournalAfterCommit: bool =
    AllSlots.forall(s =>
      (s.turn <= plot.inputPos) implies isEmptyEntry(plot.effects.get(s))
    )

  /// Every turn has a greater number than all that were opened before it, also one that takes the
  /// position of an abandoned turn. A service that keeps the replies to a turn's requests can so
  /// tell whose they are, and which it may forget.
  // @invariant
  val laterTurnsHaveGreaterNumbers: bool = openings.indices().forall(i =>
    openings.indices().forall(j => i < j implies or {
      openings[i].turn < openings[j].turn,
      openings[i].turn == openings[j].turn and openings[i].since < openings[j].since,
    })
  )

  /// Conjunction of all safety invariants.
  // @invariant
  val safety: bool = and {
    oneAuthority,
    contiguousAtMostOnceTurns,
    validSessionResume,
    noSilentDuplicateEffects,
    journalBelongsToOpenEvent,
    noSkippedUpstreamEvents,
    nothingForgottenIsNeeded,
    keptEventsAreHandled,
    jobsEndOnce,
    cleanJournalAfterCommit,
    laterTurnsHaveGreaterNumbers,
  }
}

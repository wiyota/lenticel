// -*- mode: Bluespec; -*-

/// Deterministic scenario tests exercising Lenticel's recovery guarantees.
module lenticel_test {
  import lenticel.* from "./lenticel"

  /// Two-step claim race: Generation 2 executes `beginClaim` BEFORE
  /// `finishClaim(2)` reads the Plot; Generation 1's commit attempt in between
  /// is fenced out.
  run twoStepClaimFencesOldOwnerBeforeReadTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openUpstreamTurn(1))
      .then(stageTurnOrBackgroundWrite(1, 1, 100))
      .then(beginClaim)
      .then(commitTurn(1))
      .then(finishClaim(2))
      .then(openUpstreamTurn(2))
      .then(stageTurnOrBackgroundWrite(2, 1, 200))
      .then(commitTurn(2))
      .expect(and {
        safety,
        workers.get(1).phase == Halted,
        plot.inputPos == 1,
        plot.data.get(1) == 200,
        commitLog.length() == 1,
      })

  /// Partial parallel crash: `Promise.all([fp=10, fp=20])` crashes after
  /// `fp=10` completes; `fp=20` arrives first on rerun, is parked until `fp=10`
  /// replays, then releases and commits cleanly.
  run partialParallelCrashHoldAndReleaseTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openUpstreamTurn(1))
      .then(recordFreshIntent(1, 10, 0))
      .then(transmitToOutside(1, 200))
      .then(recordEffectOutcome(1))
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openUpstreamTurn(2))
      .then(parkUnknownRequest(2, 20, 0))
      .then(replayCompletedEffect(2, 10, 0))
      .then(releaseParkedIntent(2, 20, 0))
      .then(transmitToOutside(2, 200))
      .then(recordEffectOutcome(2))
      .then(commitTurn(2))
      .expect(and {
        safety,
        plot.inputPos == 1,
        worldSends.length() == 2,
        commitLog.length() == 1,
      })

  /// Session open & epoch-2 reset before first turn commits (v0.3 Review Item 1):
  /// Epoch 1 opens at 100 and commits Turn 1 (`upstreamCursorPos == 101`).
  /// Session then resets to Epoch 2 starting at 500, queues events, and crashes
  /// before Turn 2 commits. `effectiveResumeCursor` resolves to 500 (NOT stale
  /// Epoch 1's 101, and NOT skipping queued Epoch-2 events)!
  run sessionResetUsesNewEpochInitialCursorTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openUpstreamTurn(1))
      .then(commitTurn(1))
      .then(openNewSession(1, 500))
      .then(receiveUpstreamEvent)
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .expect(and {
        safety,
        plot.sessionEpoch == 2,
        plot.upstreamCursorEpoch == 1,
        plot.upstreamCursorPos == 101,
        effectiveResumeCursor(plot) == 500,
      })

  /// Durable poison-turn counter survives runner crashes and resets on operator skip.
  run durablePoisonTurnQuarantineAndSkipTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openUpstreamTurn(1))
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openUpstreamTurn(2))
      .then(crashWorker(2))
      .then(beginClaim)
      .then(finishClaim(3))
      .then(openUpstreamTurn(3))
      .then(skipPoisonTurn(3))
      .expect(and {
        safety,
        plot.inputPos == 1,
        plot.open == NoTurn,
        effectiveResumeCursor(plot) == 101,
      })

  /// Missing request on rerun blocks `commitTurn` and preserves the unused record.
  run unconsumedEffectBlocksCommitTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openUpstreamTurn(1))
      .then(recordFreshIntent(1, 10, 0))
      .then(transmitToOutside(1, 200))
      .then(recordEffectOutcome(1))
      .then(recordFreshIntent(1, 20, 0))
      .then(transmitToOutside(1, 504))
      .then(recordEffectOutcome(1))
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openUpstreamTurn(2))
      .then(replayCompletedEffect(2, 10, 0))
      .then(commitTurn(2))
      .expect(and {
        safety,
        workers.get(2).phase == Halted,
        plot.inputPos == 0,
        isCompletedEntry(plot.effects.get({ turn: 1, fp: 20, occ: 0 })),
      })

  /// Crash inside `[recordFreshIntent, recordEffectOutcome]` leaves `InFlight`.
  run inFlightCrashWindowDetectedTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openUpstreamTurn(1))
      .then(recordFreshIntent(1, 10, 0))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openUpstreamTurn(2))
      .then(transmitToOutside(1, 200))
      .then(haltOnAmbiguous(2, 10, 0))
      .expect(and {
        safety,
        workers.get(2).phase == Halted,
        worldSends.length() == 1,
        plot.inputPos == 0,
      })

  /// A timer's turn dies after one request and nothing redelivers it. The next
  /// upstream event takes the position with a clean journal and commits.
  run lostTimerTurnIsNotInheritedTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openInternalTurn(1))
      .then(recordFreshIntent(1, 10, 0))
      .then(transmitToOutside(1, 200))
      .then(recordEffectOutcome(1))
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openUpstreamTurn(2))
      .expect(and { safety, plot.open.attempts == 1, recordedSlotsForTurn(plot.effects, 1) == Set() })
      .then(commitTurn(2))
      .expect(and { safety, plot.inputPos == 1, effectiveResumeCursor(plot) == 101 })

  /// The session resets while an interrupted event is uncommitted. The first
  /// event of the new epoch starts clean and is not skipped.
  run resetSessionDoesNotInheritOldTurnTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openUpstreamTurn(1))
      .then(recordFreshIntent(1, 10, 0))
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openNewSession(2, 500))
      .then(openUpstreamTurn(2))
      .expect(and { safety, plot.open.attempts == 1, plot.open.event == { epoch: 2, cursor: 501 } })
      .expect(openings == [{ turn: 1, since: 1 }, { turn: 1, since: 2 }])
      .then(commitTurn(2))
      .expect(and { safety, plot.inputPos == 1, effectiveResumeCursor(plot) == 501 })

  /// A timer cannot take the position of an event that upstream will redeliver.
  run timerWaitsForRedeliveryTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openUpstreamTurn(1))
      .then(recordFreshIntent(1, 10, 0))
      .then(transmitToOutside(1, 200))
      .then(recordEffectOutcome(1))
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openInternalTurn(2))
      .fail()

  /// A new epoch waits for the running upstream turn.
  run resetWaitsForRunningTurnTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(openUpstreamTurn(1))
      .then(openNewSession(1, 500))
      .fail()

  /// Upstream forgets two kept events, the runner dies in the turn of the first, and the
  /// session ends. Both still get their turns, and the first one finds its journal.
  run keptEventsOutliveRunnerAndSessionTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(receiveUpstreamEvent)
      .then(keepUpstreamEvent(1))
      .then(openKeptTurn(1))
      .then(recordFreshIntent(1, 10, 0))
      .then(transmitToOutside(1, 200))
      .then(recordEffectOutcome(1))
      .then(keepUpstreamEvent(1))
      .then(acknowledgeUpstream)
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .expect(and { safety, forgottenCursor == 102, effectiveResumeCursor(plot) == 102 })
      .then(openNewSession(2, 500))
      .then(openKeptTurn(2))
      .expect(and { safety, plot.open.attempts == 2, openings == [{ turn: 1, since: 1 }] })
      .then(replayCompletedEffect(2, 10, 0))
      .then(commitTurn(2))
      .then(openKeptTurn(2))
      .then(commitTurn(2))
      .expect(and {
        safety,
        plot.inputPos == 2,
        plot.inbox == List(),
        worldSends.length() == 1,
        effectiveResumeCursor(plot) == 500,
      })

  /// A new session need not wait for the running turn of a kept event.
  run resetDuringKeptTurnTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openNewSession(1, 100))
      .then(keepUpstreamEvent(1))
      .then(openKeptTurn(1))
      .then(openNewSession(1, 500))
      .then(commitTurn(1))
      .expect(and { safety, plot.inputPos == 1, effectiveResumeCursor(plot) == 500 })

  /// The runner dies after a request of a job. The next one does the same job again before the
  /// one that came later, and before a timer: only then is the first request not sent twice.
  run jobSurvivesCrashTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(leaveJob(2))
      .then(leaveJob(1))
      .then(openJobTurn(1))
      .then(recordFreshIntent(1, 10, 0))
      .then(transmitToOutside(1, 200))
      .then(recordEffectOutcome(1))
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(all { openJobTurn(2), assert(not(isAbandoned(plot, 2))) })
      .then(replayCompletedEffect(2, 10, 0))
      .then(commitTurn(2))
      .expect(and {
        safety,
        plot.ended.get(2) == Replied,
        plot.jobs == List(1),
        worldSends.length() == 1,
      })

  /// A timer cannot take the place of a job that waits.
  run timerWaitsForJobTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(leaveJob(1))
      .then(openJobTurn(1))
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openInternalTurn(2))
      .fail()

  /// A job is withdrawn while its turn runs: the turn cannot commit, and the next runner goes on
  /// with another event.
  run withdrawnJobDoesNotCommitTest =
    init
      .then(beginClaim)
      .then(finishClaim(1))
      .then(leaveJob(1))
      .then(openJobTurn(1))
      .then(stageTurnOrBackgroundWrite(1, 1, 100))
      .then(withdrawJob(1))
      .then(commitTurn(1))
      .expect(and { safety, workers.get(1).phase == Halted, plot.data.get(1) == 0 })
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openInternalTurn(2))
      .then(commitTurn(2))
      .expect(and { safety, plot.inputPos == 1, plot.ended.get(1) == Withdrawn })

  /// A job that fails as often as it may is given up, and whoever left it is told.
  run failingJobIsGivenUpTest =
    init
      .then(leaveJob(1))
      .then(beginClaim)
      .then(finishClaim(1))
      .then(openJobTurn(1))
      .then(crashWorker(1))
      .then(beginClaim)
      .then(finishClaim(2))
      .then(openJobTurn(2))
      .then(crashWorker(2))
      .then(beginClaim)
      .then(finishClaim(3))
      .then(openJobTurn(3))
      .then(skipPoisonTurn(3))
      .expect(and { safety, plot.ended.get(1) == GivenUp, plot.jobs == List() })
}

# Lenticel: Architecture, Formal Foundations, and Implementer's Guide

**Status:** Foundational Design & Reference Specification (v0.5 — Milestone-1 baseline)  
**Target Audience:** Systems implementers and researchers working on Lenticel and Oleaph DB

---

## 1. Purpose and Core Thesis

Developers want to run existing long-lived, stateful-client programs—chat bots (`discord.js`, `discord.py`, Slack Bolt), stream consumers, and tool-calling AI agents—next to their data without rewriting them into deterministic WebAssembly handlers or step-function DSLs.

Existing systems force an expensive trade-off:

- **Whole-process deterministic replication and VM checkpointing** (CRANE, OneBarrier, Remus) preserve unmodified binaries, but pay continuous steady-state overhead (30–100%+), fight thread/timer/RNG non-determinism across the entire lifetime of a process, or require custom datacenter network ordering.
- **Durable execution frameworks** (DBOS, Restate, Temporal, Atomix) achieve low runtime overhead and clean side-effect replay, but require restructuring application logic into explicit deterministic workflows and steps.

**Lenticel targets the gap between them via *turn-scoped boundary determinism*.**

Instead of making a container durable or deterministic over its lifetime, Lenticel treats the container as a **disposable process whose heap is a volatile cache**, and makes only its **three boundary ports** durable:

1. **Connection port** (inbound events & persistent external sessions)
2. **Data port** (fenced database reads & per-turn buffered writes)
3. **Effect port** (journaled, secret-injecting outbound requests)

All durable state for one Worker—its data keys, its committed logical input cursor, its upstream connection session checkpoint, its uncommitted effect journal, and its monotonic owner generation—lives in one indivisible single-partition key group called a **Plot**.

### Architectural Separation from Oleaph DB

Lenticel lives in its own repository and **never depends on `oleaph-*` crates**. All storage operations cross the narrow [`lenticel_core::PlotStore`](crates/core/src/plot.rs) trait:

```text
                ┌──────────────────────────────────────────────┐
                │            Guest Container (Worker)          │
                │  Unmodified image + libraries (heap = cache) │
                └──────▲───────────────▲────────────────┬──────┘
         Local WS/HTTP │  RESP / HTTP  │     HTTP/HTTPS │ (no direct WAN)
         ┌─────────────▼───┐   ┌───────▼───────┐   ┌────▼──────────┐
         │ Connection Port │   │   Data Port   │   │  Effect Port  │
         │  (lenticel-ws)  │   │(resp / native)│   │(lenticel-http)│
         └───────▲─────────┘   └───────┬───────┘   └────┬─────┬────┘
     External WS │                     │                │     │ Injects secrets
     & sessions  │                     ▼                │     ▼
         ┌───────┴─────────┐   ┌────────────────────────▼┐  ┌──────────────────┐
         │ Outside Service │   │ lenticel_core::PlotStore│  │ Outside REST API │
         └─────────────────┘   └───────────▲─────────────┘  └──────────────────┘
                                           │
                     ┌─────────────────────┴─────────────────────┐
                     │                                           │
           ┌─────────┴──────────┐                     ┌──────────┴──────────┐
           │ MemoryPlot / Mock  │                     │  Oleaph DB Binding  │
           │ (Harness & Tests)  │                     │ (group::whole Plot  │
           └────────────────────┘                     │  + Guarded scripts) │
                                                      └─────────────────────┘
```

This direction of dependency yields three concrete benefits:

1. **Zero core-storage changes in Oleaph DB:** As detailed in §4, Oleaph DB's existing unsplittable `group::whole` key layouts and shard-evaluated integer bounds checks (`Bounds::new` inside `Guarded`) suffice to implement `PlotStore` today.
2. **Code reuse across Option B and Option C:** `oleaph-http` can embed `lenticel-ws` directly to feed external WebSocket sessions into deterministic WebAssembly Apps (Option B), sharing 100% of protocol session/resume adapters with container Workers (Option C).
3. **Standalone falsification and research evaluation:** All chaos tests, fault-injection harnesses, and protocol benchmarks run standalone against `MemoryPlot` or any `PlotStore` backend without coupling to Oleaph DB's consensus build or `.ael` locks.

---

## 2. Formal Protocol and Safety Guarantees

The core state machine is implemented in [`crates/core`](crates/core/src/lib.rs) and modeled in Quint in [`specs/lenticel.qnt`](specs/lenticel.qnt) (with deterministic scenario tests in [`specs/lenticel_test.qnt`](specs/lenticel_test.qnt)).

### 2.1 Plot State

A Plot holds eight logical components updated within a single unsplittable storage group:

- `generation: Option<Generation>` — monotonic `NonZeroU64` fencing token raised by 1 on **every** takeover and **every** container start (`PlotStore::claim`).
- `input_pos: InputPos` — monotonic `u64` logical cursor naming the last committed inbound event delivered by Lenticel.
- `open_turn: Option<OpenTurn>` — the event that holds position `input_pos + 1` until it commits, is skipped, or is abandoned: its `TurnId`, its `TurnTrigger` (`Upstream(event cursor)`, `Internal(unique firing id)` or `Job(job id)`), the generation that first delivered it, the one that last did, and the number of delivery attempts. Written by `PlotStore::open_turn` before delivery, so the count survives runner crashes. A `TurnId` is only a position; the trigger is what ties `effects` and the attempt count to one event. Outside the Plot, a turn is named by its `TurnNumber`: the `TurnId` and the generation that first delivered the event. It stays the same when the event is delivered again, and every later turn has a greater one, also when it takes the position of an abandoned turn.
- `session_bootstrap: Option<SessionBootstrap>` — durable upstream session identity, epoch-open starting cursor (`initial_cursor`), and bootstrap cache frames (`session_epoch`, `upstream_session_id`, `initial_cursor`, `bootstrap_frame_bundle` or `oleaph-objects` blob pointer). Written when a session opens or bootstrap metadata changes via `PlotStore::save_session_bootstrap`. Within the same `session_epoch`, `initial_cursor` is immutable (`SessionEpochViolation`), so `save_session_bootstrap` can never advance the resume point past queued uncommitted events, and per-turn commits never rewrite bootstrap frames through Raft.
- `upstream_cursor: Option<UpstreamCursor>` — upstream resume token/sequence (`session_epoch`, `cursor`) of the **last arrival** that `PlotStore::receive` kept. For an upstream whose events are not kept, that of the last committed turn (or the last delivered Level-0 checkpoint via `PlotStore::advance_level0_cursor`).
- `inbox: List<ReceivedEvent>` — events that arrived and whose turns have not ended, with their payloads, oldest first. `PlotStore::receive` appends one, and the end of its turn removes it.
- `effects: Map<EffectSlot, EffectRecord>` — journal of outbound requests of `open_turn` (empty when no turn is open), addressed by `EffectSlot = (TurnId, EffectKey, EffectOccurrence)` and holding either `InFlight` or `Completed { outcome: RecordedOutcome }`.
- `data: Map<Bytes, (Bytes, KeyExpiry)>` — committed application records (with `KeyExpiry`: `Persistent`, `PreserveExisting`, `AfterMs`, `AtUnixMs`) scoped to this Worker.

#### Resolving the Resume Cursor Across Fresh and Reset Sessions (`effective_resume_point`)

When a runner fails over—including before the first turn of a new or reset session has committed—`PlotSnapshot::effective_resume_point()` selects the resume cursor deterministically:

1. If `upstream_cursor` exists **and** `upstream_cursor.session_epoch == session_bootstrap.session_epoch`, resume from `upstream_cursor.cursor`.
2. Otherwise (`upstream_cursor` is absent, or still holds an older `session_epoch` after a session reset), resume from `session_bootstrap.initial_cursor` (the upstream position recorded when `session_epoch` opened).

If upstream accepts `RESUME`, it replays every event after that point (including events the dead runner had received but not kept) and Lenticel numbers them from `input_pos + 1`. If upstream rejects `RESUME` (e.g., Discord `Invalid Session` after a prolonged outage), Lenticel increments `session_epoch` with the new session's starting cursor, persists `SessionBootstrap`, emits an explicit `SessionGap { old_epoch, new_epoch, at_input_pos }` audit event/metric, warms the container, and continues numbering delivered turns from `input_pos + 1`.

#### Keeping Events Before Upstream Forgets Them (`receive`)

An upstream need not hold an event until its turn commits. Discord does not (measured on 2026-12-23 with [`trials/discord/resume.mjs`](trials/discord/resume.mjs)): it forgets every event up to the sequence number of a heartbeat, and it sends what was missed only **once**: after a `Resume` it forgets what it sent in answer. A `Resume` from before that ends the session, and with it all events that no runner has read yet. So:

- The runner calls `PlotStore::receive` for every numbered frame as it arrives, also while a turn is open. A frame that is no event for the container only moves the cursor (`Arrival::Passed`).
- Heartbeats name the last sequence number that is kept, and a broken connection is resumed only once everything received is kept.
- Upstream turns are opened from the inbox in the order of arrival (`NotNextEvent` otherwise). They no longer depend on the session: a new `session_epoch` may be saved while kept events of an older one wait or run.
- At most 256 events wait; beyond that the runner stops reading, and Discord keeps them.

One gap remains and cannot be closed from this side: a runner that dies between sending `Resume` and keeping what comes back loses the session. That takes one round trip, not the length of a turn.

An upstream may instead send an event until it is told that the event arrived, and wait for that only a few seconds, as Slack does. The runner then keeps the event before it answers, but the answer can get lost or come too late, and the same event comes again under another cursor, perhaps after its turn. Such an event arrives as `Arrival::Named`, with a digest of the name that upstream gave it and the time until which upstream may send it. The Plot remembers these names in the same write that keeps the event, reports `Reception::Known` for one it has, and forgets a name with the first event that arrives after its time. This is the deduplication window of message queues such as [Amazon SQS](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/using-messagededuplicationid-property.html), but in the store that also has the turns. [`specs/redelivery.qnt`](specs/redelivery.qnt) checks it.

For Slack, the name is the `event_id`, and the runner numbers the events itself, because Slack has no order of its own. A command or a form takes an answer for the user with the acknowledgement, which only the program knows: the runner keeps it like any event, then waits up to two seconds for the program's own acknowledgement and passes that on. For all other events Slack hears at once that they arrived, and what the program acknowledges goes nowhere.

#### Programs That Ask for Their Events

A bot on Telegram may have no connection that brings events. It asks for them again and again (`getUpdates`), and each question confirms what came before its `offset`. A program that dies while it handles an update has often confirmed it already. So the runner asks Telegram itself:

- It keeps each update in the Plot before it asks for later ones. Its cursor is the `update_id` and the time of arrival. A runner that was replaced can only confirm what the Plot has, and it checks its generation before every question. This upstream holds its events until they are confirmed, so there is nothing to recognize and no name to remember.
- Telegram keeps an update for a day, and numbers them anew at random after a week without any. If the last one arrived more than two days ago, the runner therefore asks without an `offset`: nothing that the Plot has can come again.
- The program's own questions reach the runner through the Effect port (`Destination::with_polls`), which hands them over as `Poll`s instead of recording them. The runner answers one with the event of a turn. It answers the next with nothing: that is the probe. With the one after that the program has given the event to its handlers, and the runner asks the preload when they are done. If the `offset` of a question shows that the event did not arrive, the program gets it again.
- What would take the updates away is answered without Telegram: `deleteWebhook`, `close` and `logOut` succeed, `setWebhook` fails, and a question with a negative `offset`, which skips what waits, gets nothing. Libraries call some of these at every start, and a program under Lenticel starts again after every crash.
- The token is part of the path in Telegram's API. The program has a placeholder there, and so has the journal.

The preload cannot find the work of such a turn as it does for a connection that brings events (Q2). A promise goes on in the context of the code that waits for it, and the loop that asks for events is older than every turn. So with `LENTICEL_POLLS` it follows what *settled* a promise or woke a task. [Loring et al.](https://www.microsoft.com/en-us/research/wp-content/uploads/2017/08/NodeAsyncContext.pdf) call this the causal context, as opposed to the linking one. Each answer with events has a number, and code belongs to the highest number that made it go on. What has only the number of the last, empty answer when the program asks again is the loop itself, and the turn does not wait for it.

**Results at a simulated Telegram (2026-12-24, [`trials/telegram`](trials/telegram)):** unmodified bots on grammY and python-telegram-bot lost none of 360 messages in 36 kills and freezes. Three were answered twice: Telegram has nothing by which to recognize a message that is sent again, so one that was on its way when the runner died may arrive twice under `RetrySend`.

#### Upstreams That Never Send an Event Again

Some upstreams send an event once, to whoever is connected. [Twitch](https://dev.twitch.tv/docs/eventsub/handling-websocket-events/) says of EventSub over WebSocket that "there is no replay of events that are lost". IRC and many streams of events are alike. The runner outlives the program, so a crash of the program costs nothing here either. But while no runner is connected, events are gone, and a takeover takes seconds.

So **every runner listens, also those that wait for the lease**:

1. The owner of the Plot keeps what it hears with `receive`, as `Arrival::Named`.
2. Any other listener holds what it hears in memory. After a short grace it reads which of these names the Plot knows. It drops those, and leaves what is missing in the store next to the Plot, as an *offer*. Only the owner writes the Plot, under its generation, so nothing about fencing changes.
3. The owner reads the offers when it starts and then about once a second, and keeps them like its own events. A new owner first keeps what it holds itself.
4. An event is too old some time after it *arrived at its listener*. Nobody keeps it then, and the Plot may forget its name. Without this rule a listener that was frozen for longer than the Plot remembers names would offer an event that was already handled.

An event is lost only if every runner that heard it dies before it is offered, or if none heard it. One rule covers a dead owner, a frozen one, and one whose connection alone broke. While all is well a listener costs one connection and a small read now and then, and no write. [`specs/listeners.qnt`](specs/listeners.qnt) checks this, and finds the duplicate if rule 4 is left out.

The parts are not new. Two copies of a stream that are merged by name are the *active standby* of stream processing ([survey](https://link.springer.com/article/10.1007/s00778-023-00819-8), section 5.4), here with one program instead of two. Holding an event in memory at several places until the one that orders them has made it durable is what the witnesses of [CURP](https://arxiv.org/pdf/1710.09921) do; there too, names filter what is replayed twice.

What each upstream has to give:

- **A name that is the same on every connection.** A chat message has one. For an event without, its content is the name, and if the same comes again within a minute, also how often it came. Listeners count alike unless one began in between; then one of two equal events may be lost or handled twice.
- **More than one connection at a time.** Twitch allows three per user. A bot on IRC would need a nickname for each, or a bouncer.
- **History, where there is one,** is one more listener: what it returns after a gap has the same names and takes the same way.

Order is that of keeping: an event that comes from an offer is handled after later ones that the owner heard itself.

Twitch also has [conduits](https://dev.twitch.tv/docs/eventsub/handling-conduit-events/), which send each event to one of several connections, and once more to another if that one is known to be gone. That needs no names, but loses what is sent to a dead runner until Twitch notices.

**Twitch** ([`lenticel_runner::Twitch`](crates/runner/src/twitch.rs)):

- The program has a connection of its own to the runner, or one for each user, and subscribes there. The runner subscribes at Twitch and answers with an id that stays the same over every session, so an event that waited for a new program still belongs to a subscription that the program knows. An event waits until the program has subscribed to it.
- The owner posts what the program is subscribed to next to the Plot, and the others listen to the same.
- A message is known for ten minutes by its id, anything else for one minute by its content. The time is Twitch's own (`message_timestamp`), which is the same for a listener that was frozen. The program sees the time of delivery there, because libraries drop events older than ten minutes.
- The runner has the refresh token and renews the access token. The program has a placeholder, and gets it again when it asks for another.
- Twitch drops a chat message that equals one of the last 30 seconds (`msg_duplicate`). When a message is sent again after a crash, that answer means that the first one arrived.
- One worker acts for one user. A program with the tokens of several is not supported yet.
- Not checked at the real Twitch yet: that all connections get the same content for an event without an id.

**Results at a simulated Twitch (2026-12-24, [`trials/twitch`](trials/twitch)):** with three runners, unmodified bots on Twurple and TwitchIO handled 360 of 360 events exactly once in 40 kills and freezes, while connections were cut or moved. With a single runner, five of 120 were lost while it was replaced.

An upstream that does hold its events until they are acknowledged can skip `receive` and go straight to `open_turn`. For its events, the rules about redelivery below apply.

For events that are not kept, a new epoch is saved **between** turns. While the current generation is running such a turn, `save_session_bootstrap` refuses a new `session_epoch` (`TurnStillOpen`), because that turn could no longer commit and its event would not return. The runner lets the turn finish first; if it cannot finish, the runner kills the container and claims again, and the interrupted turn is then abandoned with its epoch.

### 2.2 Turn Lifecycle

1. **Two-Step Fence-First Claim (`g -> g + 1`):** Every time a node claims a Worker—or respawns a crashed/failed container locally—it calls `PlotStore::claim()`:
   - **Step 1 (Fence):** Atomically increment `plot.generation` by 1 to obtain `g`. The moment this write applies, every older container `< g` is permanently fenced out.
   - **Step 2 (Quiescent Read):** Read `(stored_gen, input_pos, open_turn, session_bootstrap, upstream_cursor, inbox)` and verify `stored_gen == g` (failing with `StaleGeneration` if superseded).
2. **Turn Open, Turn Identity & Durable Poison-Turn Quarantine (One Turn at a Time in v1):** After warming the fresh container with `session_bootstrap`, and **before** delivering an event, the runner calls `PlotStore::open_turn(g, input_pos, trigger)`. What happens depends on the turn already stored at that position:
   - **None, or the same trigger:** the attempt count goes up by 1 (from 0 if none was stored), and `OpenedTurn::prior_effects()` returns the journal left by earlier attempts of that same event. This is the only source of `prior_effects`.
   - **A different trigger, and the stored turn is abandoned (`OpenTurn::is_abandoned`):** its container is gone (older generation) and nothing will deliver its event again, because it was an internal trigger, or is not in the inbox and belongs to an earlier `session_epoch`. Its journal and count are discarded in the same write, the new turn starts at attempt 1, and `OpenedTurn::abandoned()` names the lost turn so the runner emits a `TurnAbandoned` audit event.
   - **A different trigger, and the stored turn can still come back:** refused with `TurnStillOpen`. That event waits in the inbox, or upstream will redeliver it, and dropping its journal would send its requests twice. The runner holds the new trigger (typically a timer that fires during recovery) until the redelivered event has finished.

   If `OpenedTurn::attempts() > max_turn_attempts`, the event is **not** delivered: Lenticel gives the event up: `PlotStore::skip_poison_turn` closes the turn and prunes its journal, an error is logged, and the next event follows. With `FailedEvent::Stop` it quarantines the Worker instead, and an operator decides. The same operator action resolves a `TurnStillOpen` whose event upstream never redelivers. Otherwise the runner opens an empty `Draft` and sets `consumed = ∅`.

   A batch turn (Q1, escape hatch A) uses the cursor of its **first** event as the trigger, so a redelivered batch with a different length still meets its own journal instead of dropping it. Internal triggers are not redelivered after a crash: a timer or webhook that must run to completion has to be stored in the Plot first (escape hatch B).

   **Jobs** are such work, left by other programs with `Jobs::leave_job`, which nothing fences. `PlotStore::next_job(g)` offers one, and only an offered job can open a turn, with the trigger `TurnTrigger::Job(id)`. The write that ends the turn takes the job away and leaves its `JobEnd`, so a job ends once, however often it was tried. An unfinished job comes before all others. One that was withdrawn meanwhile (`forget_job`) fails that write with `JobGone`, and its turn makes room. The runner hands the job to the program as an HTTP request (`JobRequest`) to the program's own server, lets jobs and events take turns, and gives a job that fails too often up with `JobEnd::GivenUp`, whatever `FailedEvent` says, because whoever left it learns that.
3. **In-Turn and Background Data Operations:** While a turn is open, **both** turn-attributed Data-port writes and unturned background writes stage serialized mutations into the **same active `&mut Draft`**. `Draft::incr_by` on an untouched key emits `KeyExpiry::PreserveExisting` (mapping to `oleaph_storage::Lives::AsBefore`) so stored rate-limit counter TTLs survive turn commits alongside staged TTLs. Only when **no** turn is open do background Data-port writes execute directly via `PlotStore::execute_fenced`.
4. **Parallel-Safe Outbound Effect Matching (`decide_turn_replay`) and Best-Effort Background HTTP Check:**
   - **Unturned background HTTP (best-effort zombie suppression):** Outbound HTTP requests with no active `TurnId` carry no `EffectSlot`; calling `PlotStore::verify_generation(g)` before sending narrows the zombie send window and fail-stops stale containers, **but does not provide an at-most-once guarantee** (an owner could pass the check, pause across a takeover, and then transmit). The at-most-once send guarantee outside `[record_intent, record_outcome]` applies strictly to requests **inside a turn**.
   - **In-turn HTTP (`decide_turn_replay(&prior_effects, &consumed, &key, occ)`):**
     - **Matching `Completed { outcome }` in `prior_effects` (`ReplayDecision::Reuse`):** Matches in any arrival order, marks `(key, occ)` in `consumed`, and replays `outcome` (either the recorded HTTP response or the recorded `TransportFailure` such as timeout/connection refused so a guest `try/catch` takes the same recovery path without appearing ambiguous).
     - **Matching `InFlight` in `prior_effects` (`ReplayDecision::AmbiguousInFlight`):** Runner died inside `[record_intent, record_outcome]` (or mid-stream before response EOF). Under `AmbiguousPolicy::Halt`, fail-stop; under `RetrySend`, first call `PlotStore::prepare_ambiguous_retry(g, &slot)` to verify `generation == g` and `InFlight` status on the Plot before re-sending with deterministic `Idempotency-Key`.
     - **Absent from `prior_effects` while unconsumed entries remain (`ReplayDecision::HoldUntilPriorConsumed`):** In `Promise.all([A, B])` where Run 1 recorded `A` and crashed before recording `B`, `B` may arrive at the Effect port before `A` on Run 2. Rather than falsely declaring divergence, the Effect port **holds (parks) `B`** until `A` arrives and consumes its record, then re-evaluates and releases `B` as `SendNew`. `MismatchPolicy` (`Halt` or `Escalate`) fires **only** if the turn attempts to finish or the hold timer (`Worker::hold_timeout`, 30 s without another request) expires while prior records remain unconsumed.
     - **Absent from `prior_effects` and all `prior_effects` consumed (`ReplayDecision::SendNew`):** Call `PlotStore::record_intent(g, slot)` (refused with `TurnNotOpen` unless `g` opened the turn) and transmit **only** on `IntentOutcome::RecordedNew`. Once the full response (after stream EOF) or handled transport error is ready for the guest, persist it via `PlotStore::record_outcome(g, &slot, outcome)` and mark `(key, occ)` consumed.
5. **Exact-Position Atomic Turn Commit (`TurnCommit` with Mandatory `TurnOrigin`):**
   `TurnCommit::new` requires an explicit `TurnOrigin` (`TurnOrigin::Upstream(&cursor)` for session events, carrying the cursor of the last event in the turn, or `TurnOrigin::Internal` for local timers/webhooks) so callers cannot accidentally omit the upstream cursor and re-deliver a committed event on resume. `PlotStore::commit_turn(&commit)` atomically verifies `plot.generation == g`, `plot.input_pos == commit.expected_pos()`, that `g` itself opened `turn` for the same kind of trigger (`TurnNotOpen`), matching `session_epoch`, and full consumption of every recorded effect for `turn` (`PlotError::UnconsumedEffect`), then applies `draft` (resolving `KeyExpiry::PreserveExisting`), advances `input_pos` to `next_pos`, closes `open_turn`, removes the turn's event from the inbox (or updates `upstream_cursor` if it was not kept), and prunes `turn`'s effect records in **one** Plot write.

### 2.3 Key Safety Argument and Checked Invariants

Because `claim()` fences *before* reading, every container start claims a new `Generation`, `record_intent` gates transmission on `IntentOutcome::RecordedNew`, `prepare_ambiguous_retry` fences retries, and `SessionBootstrap::initial_cursor` + `TurnOrigin::Upstream` govern upstream resume positions, [`specs/lenticel.qnt`](specs/lenticel.qnt) checks nine invariants across deterministic scenarios ([`specs/lenticel_test.qnt`](specs/lenticel_test.qnt)) and randomized simulation (`quint run --invariant safety`, 2,000+ traces per gate run):

1. **`oneAuthority`:** Every accepted Plot mutation (`claim`, `data`, `open_turn`, `session_bootstrap`, `upstream_cursor`, `effects`, `commit_turn`, `skip_poison_turn`) comes from the active `plot.generation` in monotonically non-decreasing generation order.
2. **`contiguousAtMostOnceTurns`:** Turns commit at most once in contiguous order `1..input_pos` with no duplicates or gaps.
3. **`validSessionResume`:** Whenever a session is open, `effectiveResumeCursor` always resolves inside the active epoch's `[sessionStartCursor, sessionStartCursor + epochEventsReceived]`—never missing before the first turn commits, never pointing to a stale prior epoch after a session reset, and never skipping queued uncommitted events.
4. **`noSilentDuplicateEffects`:** Every **in-turn** request `(event, fp, occ)`, named by the event rather than its position, is transmitted to the outside world **at most once** across all crash, partial-`Promise.all`, local-restart, and split-brain schedules unless `AmbiguousPolicy::RetrySend` explicitly fires on a fenced `InFlight` record.
5. **`cleanJournalAfterCommit`:** Committed turns leave zero residual entries in `effects`, and no turn with unconsumed recorded effects can commit.
6. **`journalBelongsToOpenEvent`:** Every entry in `effects` was written for the event that holds `open_turn`; no event ever sees another one's journal.
7. **`noSkippedUpstreamEvents`:** Upstream events of one `session_epoch` commit or are skipped in order, with no gap.
8. **`nothingForgottenIsNeeded`:** No runner has to ask upstream for an event that upstream was told it may forget.
9. **`keptEventsAreHandled`:** Every event that `receive` kept either waits in the inbox or has ended its turn exactly once, whatever happened to its runner and its session.
10. **`laterTurnsHaveGreaterNumbers`:** Every turn has a greater `TurnNumber` than all that were opened before it, also one that takes the position of an abandoned turn.

---

## 3. Design Rulings on the Eight Open Questions

### Q1. Is a turn the right unit of recovery?

**Ruling: Yes for event-driven handlers, paired with two explicit escape hatches.**

- **Standard event handler (1 event → 1 turn):** The primary target for chat bot commands, queue consumers, and webhook/agent triggers. (Experiment 2 will measure the exact empirical share of single-turn vs. batching/background handlers across target codebases.)
- **Escape hatch A — Batching / coalescing consumers:** A consumer that buffers $N$ events before flushing opens a *batch turn* advancing `expected_pos -> expected_pos + N` in one `TurnCommit`. If the process crashes mid-batch, all $N$ events replay into the new generation.
- **Escape hatch B — Long-deferred replies ("answer 10 minutes later"):** A turn MUST NOT stay open across multi-minute sleeps, because holding a draft open stalls subsequent turns and enlarges replay blast radius. Instead, the initial turn writes a job record into its Plot (or schedules an Oleaph timer) and commits immediately; the timer firing later opens its own turn.
- **Unturned background work:** Periodic health pings or background timers without an inbound event execute Data writes via `PlotStore::execute_fenced` when idle and coalesce into the active `Draft` while a turn is open; unturned outbound HTTP calls perform a best-effort `PlotStore::verify_generation` check before sending.

### Q2. What should concurrent turns see?

**Ruling: Process strictly one active turn at a time per Worker in v1; defer bounded epochs.**

Allowing overlapping concurrent turns inside one shared-memory process creates two hazards:

1. Isolating Data-port drafts between Turn A and Turn B while both mutate the same JavaScript/Python heap breaks single-process consistency assumptions.
2. Merging overlapping turns into an unbounded "Causal Epoch" that commits only when all active turns drain risks **epoch starvation**: on a busy bot where at least one event is always in flight, the epoch never closes, nothing commits, and a crash replays unbounded history. Per-key serial dispatch has the same cursor-blocking flaw whenever different keys share one monotonic `InputPos`.

Therefore:

- **v1 rule (One Turn at a Time per Worker):** The Connection port queues inbound frames while a turn is open and dispatches event $k+1$ only after turn $k$ commits (or the container fail-stops). Because a single turn's multiple Redis writes collapse into **one** 1-RTT Plot commit at turn end, serial turn execution stays fast for typical bot/agent message rates. Throughput scales horizontally by sharding accounts/guilds across multiple Workers.
- **Future extension (Bounded Epochs):** Only if benchmarks demand intra-Worker concurrency later, add epochs gated by a hard `max_epoch_turns` admission barrier (new events wait once $K$ turns enter the epoch, guaranteeing the epoch drains and commits in bounded time) and extend `PlotStore` to clear all turns in the epoch atomically.

### Q3. How should a turn's end be found without code changes?

**Ruling: Never guess turn completion from network silence alone. Use a three-tier attribution and completion contract.**

Silence (e.g., "no Redis command for 50 ms") is unsound: a slow LLM call looks identical to completion. Under v1's one-turn-at-a-time dispatch, Lenticel defines three tiers:

| Tier | Mechanism | Code Change | How Turn Attribution & End Work |
| --- | --- | --- | --- |
| **0 (Contained)** | None | 0 lines | No turn drafts; every Data port command executes immediately via `PlotStore::execute_fenced`. Connection port persists `SessionBootstrap` on session open and checkpoints delivered event positions via fenced `PlotStore::advance_level0_cursor`. |
| **1a (Preload Hook)** | `NODE_OPTIONS="--import @lenticel/node-preload"` or Python `sitecustomize` | 0 app lines (env var only) | Preload wraps inbound WS frame / HTTP request dispatch in `AsyncLocalStorage` / `contextvars`, tracks child async I/O handles (ignoring unref'd background timers), tags outbound HTTP that no event caused with `lenticel-turn: none` (stripped by Effect port), and tags Data port commands. Turn closes when the root handler settles **and** tracked child handles drain (bounded by `turn_timeout`). Untracked background timers carry no turn ID: their Data writes coalesce into the active `Draft` if a turn is open (or run via `execute_fenced` when idle), and their HTTP calls run best-effort `verify_generation` before sending. |
| **1b (Explicit SDK)** | `await lenticel.turn(id, fn)` / `async with lenticel.turn():` | 2–5 lines | Application explicitly delimits turn start and end; immune to userland queue context loss. |

### Q4. What may differ on a rerun? (Solving Cold-Start Cache Asymmetry)

**Ruling: Persist session bootstrap state in the Plot, separate reads from effects, and match effects by canonical fingerprint + occurrence.**

- **Cold-start cache asymmetry:** While warm, `discord.js` holds `Guild`, `Channel`, and `User` state in `client.guilds.cache`, emitting zero `GET`s and one `POST`. After a container or node crash, an empty heap would fail or emit unexpected cache-fill `GET`s.
- **Four-part mitigation:**
  1. **Durable Session Bootstrap Synthesis:** The Connection port saves compact bootstrap frames (`READY`, essential `GUILD_CREATE` metadata, or an `oleaph-objects` blob key) in `SessionBootstrap` inside the Plot. Even after full host loss, the new host replays bootstrap frames to warm the new container *before* redelivering `input_pos + 1`.
  2. **Data Port Reads Are Live, Not Journaled:** Extra Redis cache-fill reads on a cold rerun hit `PlotStore::read_in_turn` and never affect the effect journal.
  3. **Idempotent Metadata `GET` Bypass (Optional Policy):** Declared read-only upstream endpoints may run as read-through cache lookups outside mutating `EffectSlot`s.
  4. **Canonical Fingerprinting & Nonces:** `EffectKey` leaves out headers, multipart boundaries and the declared nonce field (`NonceField`), which client libraries fill with random values. The Effect port sets that field itself, derived from the event, the request and its occurrence. A request sent again after an ambiguous crash therefore carries the same nonce, and a service that checks it (Discord: `enforce_nonce`, for a few minutes) carries it out once. Times within five minutes of the request, such as the timestamp of an embed, count as equal: a rerun says a later "now". Some services instead object when what a request asks for is already so, such as Slack with `already_reacted`. After an ambiguous crash that means that the first request arrived, so the program gets the answer which that one would have had (`DoneBefore`). Random values elsewhere in a request, such as the ids of buttons, repeat because the preload hook draws the random values of a turn from a secret seed that the runner derives from the event.

### Q5. What happens when memory is ahead of the database?

**Ruling: Mandatory `SIGKILL` fail-stop AND mandatory new `Generation` claim on every restart.**

If `commit_turn`, `execute_fenced`, `verify_generation`, `save_session_bootstrap`, `prepare_ambiguous_retry`, `record_intent`, or `record_outcome` returns any error, guest heap memory is ahead of durable Plot state and cannot be rolled back:

- On `StaleGeneration`: Lenticel **immediately `SIGKILL`s the container**, closes local ports, and yields ownership without restarting.
- On any other commit/backend failure or divergence halt: Lenticel **immediately `SIGKILL`s the container** and, before starting a replacement container (even on the *same* host!), **MUST call `PlotStore::claim()` to acquire `g + 1`**. Reusing generation `g` across two container lifecycles is forbidden: it would prevent the Plot fence from distinguishing delayed packets of the dying container from the new one and would leave the claim-time `PlotSnapshot` stale.

### Q6. Which protocols and Redis commands are supported?

**Ruling: Wave 1 = WebSocket + HTTP/HTTPS + RESP2/RESP3 & Native KV HTTP. Wave 2 = Native Graph (`Vgp`), S3, and MCP/Search. Execute full Redis atomically at Level 0; support an explicit `Draft` command set at Level 1.**

**Amendment (2026-12-23): PostgreSQL comes before Redis**, because a [census](docs/data-census.md) of twelve programs found it far more often. The program keeps its own database, and the Plot lives there too (`lenticel-postgres`), so one transaction holds a turn's writes and its new position. The program needs no `Draft`: it sees its own writes because they run in that transaction.

**Amendment (2026-12-23): a Redis beside the Plot gets a record of replies, not a `Draft`.** A program with its Plot in PostgreSQL often keeps cooldowns or a cache in Redis as well, and no transaction spans both. `lenticel-redis` therefore carries each command of a turn out at once, in a script that also stores its reply. When the turn runs again, the same command gets the stored reply: it is not carried out twice, and the program takes the same path as before. This works for every command that a script may call, without knowing what it does. Others can see the writes of a turn before it ends, as they could without Lenticel. The points below stay the plan for a Plot that itself lives in Oleaph DB.

**Amendment (2026-12-23): on Oleaph DB the program's Redis data lies in the Plot, and a turn's writes wait in a draft.** `OleaphPlot::with_redis` runs each command in the runner, over what the shard holds and what the open turn wrote. The script that ends the turn stores its writes with the position, so nobody sees a write of a turn that may run again. Halfmoon ([SOSP 2023](https://doi.org/10.1145/3600006.3613154)) proves that a protocol must log either all reads or all writes *with visible effects*; here there are no such writes, and neither is logged. Between turns each command is one fenced script. This assumes that the program owns its data: others may read it, but not write it.

One input still differed when a turn ran again: the time. A cooldown that the first run found may have expired since, and the program then takes another path than the one its recorded requests came from. So the Plot keeps when a turn first ran, and a later run's commands go by a clock set back by the difference, as systems that replay whole processes also virtualize time ([OneBarrier, 2026](https://arxiv.org/abs/2608.14601)). A value that expires within the hour is kept with the next request's intent once the turn has read it, because the shard forgets it. What `SCAN` and `KEYS` list is not kept.

- **RESP key wrapping:** Lenticel's local RESP Data port listens on a container-private Unix/loopback socket dedicated to `(worker_id, generation)` and rewrites every guest key `K` into the Worker's single Plot slot (`{<wid>}:kv:<K>`), eliminating both missing `AUTH` identity and multi-key `CROSSSLOT` failures.
- **Rich Redis commands (`INCR`, `HSET`, `ZADD`, `LPUSH`, `EXPIRE`, `SET NX`):**
  - **At Level 0 (and when idle between Level-1 turns) via `PlotStore::execute_fenced`:** `lenticel-resp` never bypasses `PlotStore` and never lowers rich commands into client-side read-then-put. It passes `FencedCommand::AddI64`, `FencedCommand::Write` (with `KeyExpiry`), or `FencedCommand::Native { protocol: "resp", args }` through `PlotStore::execute_fenced`, which wraps the native command in a fenced shard execution (`MULTI` → `INCRBY {<wid>}:__lenticel:gen 0 MIN <g> MAX <g>` → `<native command on {<wid>}:kv:K>` → `EXEC`). Every command Oleaph DB's RESP engine supports works atomically.
  - **At Level 1 while a turn is open (serialized `&mut Draft`):** Both turn commands and any concurrent background-timer commands serialize against the single open `&mut Draft` + `PlotStore::read`. `Draft` carries `KeyExpiry` (`Persistent`, `AfterMs`, `AtUnixMs`) on `Put` and `Draft::incr_by`, implements an explicit lossless subset (strings with `EX`/`PX`/`EXAT`/`PXAT`/`NX`/`XX`, counters, and hashes), and **cleanly refuses unsupported commands** (`ERR command '<cmd>' is not supported inside a Lenticel Level-1 turn`). Experiment 2 measures command frequencies across real OSS programs to finalize the v1 `Draft` command set.

### Q7. How is a Worker isolated, given secrets, and charged?

**Ruling: Zero direct WAN egress, host-side secret injection, and wall-clock resource leases.**

- **Network isolation:** Container runs in an isolated Linux network namespace (or microVM in multi-tenant production) with **no default route to the internet**—only local sockets to Lenticel's three host-side ports.
- **Host-side secret custody:** Container receives opaque placeholder tokens (`DISCORD_TOKEN=lenticel-secret-ref:discord`); Connection and Effect ports inject real credentials on the host only toward allowlisted destinations (enforcing `oleaph-http`'s private-IP SSRF rules).
- **Resource limits & billing:** Enforced via cgroup v2 (`cpu.max`, `memory.max`, `pids.max`) and billed on `(vcpu_ram_tier × active_lease_seconds) + egress_bytes + plot_ops`.

### Q8. Can this extend to BFT spaces?

**Ruling: Keep v1 strictly CFT; preserve the narrow `PlotStore` boundary for future TEE or zkTLS attestation.**

In BFT spaces (`crates/replication/bft`), independent operators cannot trust one host's unverified external I/O claims. Future BFT support wraps Lenticel's ports in an attested TEE enclave (Oasis ROFL model) signing `PlotStore` batches, or attaches MPC-TLS/zkTLS transcript proofs (DECO) to Effect records, without altering guest containers or turn semantics.

---

## 4. Binding Lenticel to Oleaph DB (Verified Against `oleaph_storage::group`)

Inspecting [`crates/storage/src/group.rs`](https://github.com/perforate-org/oleaph/blob/main/crates/storage/src/group.rs) and [`crates/access/sdk/src/map.rs`](https://github.com/perforate-org/oleaph/blob/main/crates/access/sdk/src/map.rs) in Oleaph DB establishes the exact key-grouping rules required so shard splits never scatter a Worker's Plot.

**Status (2026-12-23):** the crate `oleaph-lenticel` in the Oleaph DB repository implements `PlotStore` with Layout A. It keeps three things differently from the first plan below: an event of the inbox has a key of its own (`{<wid>}:__lenticel:inbox`, place), a request's key is a hash of its slot, because a URI may be of any length, and every write after `claim` is decided by `PlotState` in the runner, so its script checks only the generation. `OleaphLease` there is the lease of §4.3. Layout B and native commands are not implemented.

### 4.1 Unsplittable Key Layouts (`group::whole`)

`oleaph_storage::group::whole(key)` protects **only two** key layouts from being divided by a shard split. Plain SDK maps (`Map::named(ns, "gen")`) begin with the map name rather than `group::MARK` (`0xFF`) or `app/<name>/\xFF`, so `group::whole` returns `None` and a shard split would scatter them.

An Oleaph DB `PlotStore` implementation MUST therefore use `Map::<Raw, Vec<u8>>::whole(space)` (raw space keys) formatted in one of Oleaph DB's two unsplittable layouts:

#### Layout A — Slotted Group Layout (Default, and Required for `lenticel-resp`)

Every key is built with `oleaph_storage::group::key(name, rest)`, producing:

```text
0xFF | CRC16("{<wid>}") % 16384 (2B BE) | escaped("{<wid>}:...") | 0x00 0x01 | rest
```

Because `Slot::of` hashes the `{<wid>}` tag, all control keys and guest RESP keys share the exact same 2-byte `Slot`, sort in one contiguous unsplittable slot span, and work identically through `oleaph-sdk` (`Map::<Raw, _>::whole`) and `oleaph-resp` (`MULTI ... EXEC`):

| Logical Item | Grouped Redis Name (`name`) | Part (`rest`) | Value Encoding |
| --- | --- | --- | --- |
| Fencing generation | `{<wid>}:__lenticel:gen` | `b"s"` | Decimal ASCII `i64` (`1, 2, ...`) |
| Logical input cursor | `{<wid>}:__lenticel:pos` | `b"s"` | Decimal ASCII `i64` (`0, 1, ...`) |
| Open turn | `{<wid>}:__lenticel:open` | `b"s"` | Binary `OpenTurn` (turn number, trigger, generation, attempts; removed on commit/skip) |
| Upstream event cursor | `{<wid>}:__lenticel:ucur` | `b"s"` | Binary `UpstreamCursor` (updated in `commit_turn` / `advance_level0_cursor`) |
| Session bootstrap | `{<wid>}:__lenticel:sess` | `b"s"` | Binary `SessionBootstrap` (includes `initial_cursor`, written on session/guild change) |
| Effect journal slot | `{<wid>}:__lenticel:fx:<turn>:<fp_hex>:<occ>` | `b"s"` | Binary `EffectRecord` (`InFlight` or `Completed(RecordedOutcome)`) |
| Guest Redis key `K` | `{<wid>}:kv:<K>` | `b"s"` / hash field / zset part | Standard `oleaph-resp` encoding (`KeyExpiry::PreserveExisting` → `Lives::AsBefore`) |

#### Layout B — App Plot Layout (For `lenticel-data` Native KV Co-existing with a Wasm App)

Slotted Redis keys (`0xFF...`) and Wasm App spaces (`app/<app_name>/...`) are **disjoint key ranges** in Oleaph DB: a Wasm App's default `Naming::Own` interface prepends `app/<app_name>/` to every key, whereas slotted keys outside `app/<app_name>/` are reachable from Wasm only via `Naming::Shared`.

When a Worker uses `lenticel-data` (Native KV) with the explicit goal of migrating handlers into an App `<app_name>` with **zero data movement**, its `PlotStore` formats keys in Oleaph DB's second unsplittable layout (`group::plot`):

```text
app/<app_name>/ | 0xFF (group::PLOT) | escaped("<wid>") | 0x00 0x01 | <oleaph-data key or __lenticel control suffix>
```

`group::whole` returns `Some(b"app/<app_name>/\xFF<escaped_wid>\x00\x01")`, keeping control metadata and `oleaph-data` records together on one shard while placing the data directly inside `<app_name>`'s `Naming::Own` Plot. **Critical encoding rule:** On the App/SDK side, `oleaph_data::Map::in_plot` MUST be called with a **`Raw` plot key** (`map.in_plot(&Raw::new(wid))`), **never** a `String` (`&String` encodes a null-terminated key part first and `in_plot` escapes that terminator a second time, producing a prefix different from `group::plot(wid.as_bytes())` so the App would not see the Worker's records).

### 4.2 Verified Shard Scripts (`Direct::run`, `Bounds::new`, and Fence-First `claim`)

Note that `oleaph_sdk::Db::run` discards per-operation `Answer` values (`Result<(), Error>`). To receive the newly incremented generation in 1 round trip without an extra read, the Oleaph DB `PlotStore` adapter uses **`oleaph_client::Direct::run`** (which returns `Vec<oleaph_storage::Answer>`, yielding `Answer::Integer(g)` from `Op::Add`) or RESP `INCR {<wid>}:__lenticel:gen`, together with `oleaph_storage::Bounds::new(low, high) -> Option<Bounds>`:

- **`PlotStore::claim()` (2 round trips, fence-first):**
  1. **Fence first (1 RTT):** Execute `Op::Add { key: gen_key, by: 1, within: Bounds::ANY }` via `Direct::run` (or RESP `INCR {<wid>}:__lenticel:gen`), atomically raising generation to `g` and returning `Answer::Integer(g)`. From this log index onward, every `< g` writer is fenced out.
  2. **Quiescent snapshot read (1 RTT):** Read `gen_key`, `pos_key`, `open_key`, `ucur_key`, `sess_key`, and range `fx_prefix..fx_end` on the single shard. Verify `read_gen == g` (returning `Err(PlotError::StaleGeneration)` if `g + 1` superseded `g`); return `PlotSnapshot`. The adapter keeps the journal it read for the first `open_turn`.
- **`PlotStore::open_turn(g, expected_pos, trigger)` & `advance_level0_cursor(g, advance, cursor)` (1 RTT each):**
  - `open_turn` compares `trigger` with the stored `OpenTurn` in the adapter, then runs `Op::Add(gen_key, 0, fence)` + `Op::Add(pos_key, 0, Bounds::new(expected_pos, expected_pos))` + `Op::Put(open_key, OpenTurn { attempts, .. })`, plus `Op::Take` on every `fx_key` of an abandoned turn. Deciding outside the script is safe: only generation `g` can change these keys, so what the adapter read at `claim` (or wrote since) still holds whenever the fence passes.
  - `advance_level0_cursor` runs `Op::Add(gen_key, 0, fence)` + `Op::Add(pos_key, delta, Bounds::new(next_pos, next_pos))` + `Op::Put(ucur_key, cursor)` for Level-0 checkpoints.
- **`PlotStore::verify_generation(g)` & `prepare_ambiguous_retry(g, slot)` (1 RTT):**
  - `verify_generation(g)` runs `Op::Add { key: gen_key, by: 0, within: fence }` (`fence = Bounds::new(g_i64, g_i64)`). `prepare_ambiguous_retry` runs the same fence check and verifies `fx_key` currently holds `EffectRecord::InFlight` before `RetrySend`.
- **`PlotStore::record_intent(g, slot)` & `record_outcome(g, slot, outcome)` (1 RTT each):**
  - `record_intent` runs `Op::Add(gen_key, 0, fence)` + `Op::Refuse { key: fx_key }` + `Op::Put(fx_key, InFlight)`. On `Failure::Taken`, it reads `fx_key` and returns `Ok(IntentOutcome::AlreadyRecorded(record))`.
  - `record_outcome` runs `Op::Add(gen_key, 0, fence)` + `Op::Put(fx_key, Completed { outcome })` (persisting either `RecordedResponse` or handled `TransportFailure`).
- **`PlotStore::commit_turn(commit)` (1 RTT):**
  - Let `delta = i64::try_from(commit.next_pos().get() - commit.expected_pos().get())?` (`delta >= 1`) and `target_pos = i64::try_from(commit.next_pos().get())?`.
  - Let `pos_check = Bounds::new(target_pos, target_pos).ok_or(...)?;`
  - Execute **one** shard script via `Direct::run`:
    1. `Op::Add { key: gen_key, by: 0, within: fence }` — verifies `generation == g`,
    2. `Op::Add { key: pos_key, by: delta, within: pos_check }` — **both verifies `old_pos == expected_pos` AND advances `pos` to `next_pos` in one operation**,
    3. `Op::Take { key: open_key }` — closes the turn (the adapter has checked that `g` opened it),
    4. `Op::Put` (mapping `KeyExpiry::PreserveExisting` to `oleaph_storage::Lives::AsBefore`, `Persistent` to `Ends::Never`, and TTLs to `Lives::Ending`) / `Op::Take` for every staged entry in `commit.draft().ops()`,
    5. `Op::Put` on `ucur_key` when `commit.origin()` is `TurnOrigin::Upstream(cursor)` (`sess_key` bootstrap frames are untouched!),
    6. `Op::Take` on `fx_key` for each consumed effect slot of `turn`.

### 4.3 Decoupling Worker Ownership from Shard Leadership (`Lease`)

Raft elections complete in under a second while cold container startup takes 1–3 seconds. Worker placement stays decoupled from shard Raft leadership: every node that may run a Worker calls `lenticel_runner::keep`, and the one that holds the Worker's `lenticel_core::Lease` starts the container. The holder renews the lease three times per term (2 s of 6 s); the others ask as often, and call `PlotStore::claim()` only once they hold it. A runner that stops by itself or is asked to, as when its machine shuts down, first records the answers to requests on their way and then frees the lease, so the next one need not wait for the end of the term.

**The lease is a hint, not a fence.** It decides who starts the container and lets an idle runner notice that it was replaced; only the generation protects the Plot. A runner that was paused past its term is refused by the generation if it writes, and stops when it sees that another holds the lease. This is why `specs/lenticel.qnt`, in which any runner may claim at any time, needs no lease.

**Losing only Discord.** A runner that still reaches the store but not Discord would renew its lease for ever and do nothing. So each runner opens a connection to the Gateway and to the API once per term and closes it again, and more often while one fails. An idle runner asks for the lease only while that works. The holder, after two failures in a row, *offers* the lease: it frees it for half a term, longer than the others wait between two asks, and takes it back unless another has it by then. The program goes on meanwhile; if another takes the lease, its claim fences this one. So nobody has to be told who reaches what: a lease that comes back means that no other machine does any better, and the program stays where it is while Discord is away for all. One needless handover is possible when Discord comes back during an offer. This is the rule that OmniPaxos (EuroSys 2023) and HoliPaxos (VLDB 2025) apply to partial partitions, that only a well-connected node may lead and a badly connected one does not compete, with Discord in the place of the quorum. The check opens a TCP connection only: it finds a broken path, not a Discord that is up and answers errors, which is the same for every machine.

In Oleaph DB the lease is the key `{<wid>}:__lenticel:lease`. It holds a random number that names the holder, and its lifetime is the term, counted by the shard's clock. `Op::Add { by: 0, within: Bounds::new(holder, holder) }` followed by `Op::Expire` renews it only for its holder; `Op::Put` with `When::Absent` takes it once it ended.

### 4.4 Shared Connection Port for Option B (Outbound Sockets → Wasm Apps)

`lenticel-ws` drives a consumer-agnostic `EventConsumer` trait:

- **Option B (Oleaph Wasm App consumer):** `oleaph-http` implements `EventConsumer`, delivering outbound WebSocket frames to deterministic Wasm Apps via `application/websocket-events` ([`crates/access/http/src/socket.rs`](https://github.com/perforate-org/oleaph/blob/main/crates/access/http/src/socket.rs)) and committing the App's writes + `UpstreamCursor` + `InputPos` together.
- **Option C (Lenticel Worker consumer):** `lenticel-runner` implements `EventConsumer`, dispatching one turn at a time to the container.

### 4.5 Language Portability and Multi-Model Data Ports

Because Lenticel operates at socket boundaries rather than compiling guest code to Wasm, **any language runtime and native C/C++/Rust/CUDA addon runs unmodified**:

| Guest Runtime | Level 0 (Contained) | Level 1 (One Turn at a Time, Serial) | Level 1 with Background Timer Separation (Preload / SDK) |
| --- | --- | --- | --- |
| **JS / TS (Node.js, Bun)** | 0 lines | 0 lines | **0 lines** (`@lenticel/node-preload` via `AsyncLocalStorage`) or 2–5 line SDK |
| **Python (`asyncio`)** | 0 lines | 0 lines | **0 lines** (`lenticel-python-preload` via stdlib `contextvars`) or 2–5 line SDK |
| **Go / Rust / JVM / C#** | 0 lines | 0 lines | 2–5 lines (`X-Lenticel-Turn` context header separating turn work from background timers) |

Beyond `lenticel-resp`, `lenticel-data` exposes local HTTP/JSON, S3, and MCP surfaces over the Worker's Plot:

1. **Native Typed KV (`oleaph-data` over Layout B App Plots):** Enables zero-conversion progressive migration of handlers into Wasm Apps (§4.1 Layout B).
2. **Native Graph (`oleaph-graph` / `Vgp`):** In [`crates/storage/src/group.rs`](https://github.com/perforate-org/oleaph/blob/main/crates/storage/src/group.rs), `holds_partition(span, vgp)` places virtual graph partition `Vgp(n)` on the exact same shard as `Slot(n)`. Choosing `Vgp(Slot::of(b"{<wid>}").get())` co-locates the Worker's dedicated graph partition on the **exact same shard** as its Layout A Plot. Level 0 executes graph mutations fenced immediately; Level 1 pre-allocates vertex ID blocks and layers a `GraphDraft` (`added_nodes`, `added_edges`, `removed_edges`) over `neighbors` queries. Cross-`Vgp` edges use Oleaph DB's two-phase `EdgeIntent` commit at turn end, fail-stopping and restarting the container under `g + 1` if contention aborts the commit.
3. **S3 Objects and Local MCP / Search (`oleaph-objects`, `oleaph-mcp`):** Provides fenced object storage and `remember` / `search` / `ask` RAG tools over local sockets for Python/TS AI agents.

---

## 5. Falsification Experiments and Go/No-Go Gate

**Run Experiments 1–3 with one turn at a time before building distributed scheduling or multi-tenant isolation.**

### Experiment 1: Unmodified `discord.js` Bot Under Container AND Runner Kills

- **Setup:** Unmodified `discord.js` v14 bot pointed at `lenticel-ws` + `lenticel-http` via config/env only. Run two distinct chaos schedules under live message traffic:
  - **Schedule 1a (Container kill):** `SIGKILL` only the guest Node container every 5–15 s while `lenticel-harness` stays up.
  - **Schedule 1b (Full runner + container kill):** `lenticel-harness` runs `MemoryPlot` inside a **separate long-lived store daemon process over a local Unix domain socket** (so `MemoryPlot` outlives killed runners without waiting for Milestone 3's Oleaph DB adapter) and `SIGKILL`s **both** the Lenticel runner process and the guest container—including right after session open/reset before any turn commits, while multiple events are queued, and while a timer turn is open—restarting a fresh Lenticel runner connected to the store socket.
- **Measures:** Upstream Discord session drops / re-identifies, missed or duplicated inbound messages, warm-cache errors after `SessionBootstrap` replay, and lines of bot code changed (target: **0**).
- **Results at a real Discord (2026-12-23, schedule 1b, [`trials/discord`](trials/discord)):** a small `discord.js` bot answers each message, edits the answer and adds a reaction, and sends a file with every fifth.

  | Events are held by | Messages | Runner lives | Kills | Handled once | Lost or incomplete | Answered twice |
  | --- | --- | --- | --- | --- | --- | --- |
  | Discord, until the turn commits | 30 | 3–9 s | 12 | 25 | 5 | 0 |
  | Discord, until the turn commits | 40 | 1.5–4 s | 34 | 3 | 37 | 0 |
  | The Plot, from their arrival (§2.1) | 30 | 3–9 s | 12 | 30 | 0 | 0 |
  | The Plot, from their arrival (§2.1) | 40 | 1.5–4 s | 34 | 40 | 0 | 0 |

  With the events in the Plot, 46 kills led to 46 resumed connections and no new session; 18 kills hit an open turn, and each of those turns ended at its second attempt. The simulated Discord had missed the difference because it sent events again as often as it was asked.
- **Falsification threshold:** Trouble if `discord.js` rejects gateway URL rewriting, fails on replayed `SessionBootstrap` frames after a runner kill, or requires vendor library patches.

### Experiment 2: Preload Turn Attribution & Redis Command Census Across Five Real OSS Programs

- **Setup:** Trace 5 unmodified open-source programs (Node.js `discord.js` + `ioredis` bot, Slack Bolt app, Python or TS tool-calling AI agent, webhook + `setInterval` worker, multi-channel chat bot):
  1. **Turn attribution & completion accuracy:** Measure `%` of event-caused Data/Effect operations attributed to the active turn (vs. leaked to background Tier 0) and `%` of turns whose completion is detected without premature close or >5 s hang.
  2. **Empirical workload & Redis command census:** Record (a) the share of single-turn handlers vs. batching/deferred handlers, and (b) the exact frequency distribution of Redis commands (`GET`/`SET`/`DEL`/`INCR`/`HSET`/`ZADD`/`LPUSH`/`EVAL`, etc.) to freeze the v1 Level-1 `Draft` command set.
- **First results (2026-12-23, Python preload, simulated Discord):** two unmodified bots, [sir-lancebot](https://github.com/python-discord/sir-lancebot) and [RoboDanny](https://github.com/Rapptz/RoboDanny) (with PostgreSQL), 33 commands and messages. All 65 turns ended by detection, none by timeout. All requests caused by events went out inside their turn, except one deletion that a bot schedules 10 s after its message. Still to do: Node.js programs, an agent, and the crash side.
- **Go/No-Go threshold:** Require **≥ 95% attribution recall and 0% cross-turn misattribution** to ship Tier 1a preload as automatic; otherwise require explicit 3-line Tier 1b `lenticel.turn()` wrappers for Level 1 and default zero-code containers to Level 0.

### Experiment 3: Crash-at-Effect-Boundary Replay Determinism

- **Setup:** `SIGKILL` the container immediately after `record_outcome` on each outbound HTTP request (including partial-crash `Promise.all` requests where only one sibling completed, handled transport errors, and streaming LLM calls), claim `g + 1`, replay `SessionBootstrap` + the event, and evaluate `decide_turn_replay` (`HoldUntilPriorConsumed` included) and `commit_turn` (`UnconsumedEffect` check included).
- **Compare:** Naive matching (Config A) vs. `SessionBootstrap` + canonical `(EffectKey, EffectOccurrence)` matching with `HoldUntilPriorConsumed` (Config B) vs. Config B + preload clock/UUID seeding (Config C).
- **First results (2026-12-23, both preloads, simulated Discord):** runner and program killed once after the outcome of every recorded request of three unmodified bots, [RoboDanny](https://github.com/Rapptz/RoboDanny), [sir-lancebot](https://github.com/python-discord/sir-lancebot) and [majobot](https://github.com/igorkowalczyk/majobot): 89 kills in 50 turns, 48 of which could be repeated (96%). The other two answer with a latency they measured. majobot keeps command cooldowns in Redis, outside the turn; they were cleared at each kill, because a rerun that finds the cooldown of its first attempt gives another answer.
- **With the Redis port (2026-12-23):** majobot again, 56 kills in 27 turns, and its cooldowns were left alone. All turns were repeated, `/ping` by chance, because it measured the same latency again. In a run of 10 turns, the program timed out twice with the port, both in `/ping`, and 11 times without it: each other turn once, until the cooldown was over.
- **An agent (2026-12-23):** a small bot written for this trial with the OpenAI agents library, discord.py and PostgreSQL, against a simulated Responses API that streams and answers in other words each time. Its tool writes a row. 42 kills in 13 turns, all repeated: no call of the model was made twice and no row was missing or doubled. Three of the turns showed the answer while it was written, by editing the message. The Effect port passes on a streamed answer only when it is complete, so the reader sees no progress.
- **Go/No-Go threshold:** Require **≥ 90% clean replay** without `Diverged` or `UnconsumedEffect` on standard bot/agent handlers; otherwise scope automatic effect replay to Tier 1b / Level 2 Apps.

### Experiments 4 & 5: Split-Brain Fencing (Including Claim Race) & 3-Node Commit Latency

- **Experiment 4:** Pause `g1` (`SIGSTOP`) both mid-turn AND right between `g2`'s `claim` Step 1 (fence) and Step 2 (read) on a 3-node Oleaph DB cluster; resume `g1` and verify **0 bytes** from `g1` apply and turn $N$ commits **at most once**.
- **First results (2026-12-23, three Oleaph DB nodes on one machine, simulated Discord, the bot of [`trials/discord`](trials/discord)):**
  - The runner and the node that leads the shard were killed together, and a runner with another identity went on: 9 times during 50 messages. Every message was handled once.
  - A runner was stopped with `SIGSTOP`, another took over, and 1.5 s later the first went on: 3 times during 50 messages. Every message was handled once. One of the old runners had a turn open and stopped with `Superseded`; the other two had nothing to write, so they did not notice within 8 s.
  - With the lease of §4.3 (6 s) and `keep` on all three nodes, nobody started runners by hand. The active runner and the node that led the shard were killed together 8 times during 60 messages: every message was handled once, and the bot was ready elsewhere 5.3 to 6.3 s after the kill. An idle runner that was stopped with `SIGSTOP` until another had taken over killed its program within 25 ms of going on, 5 times of 5.
  - The same at the real Discord (2026-12-24), with the bot's own data in Oleaph DB: 100 messages while the active runner was killed with the leader (13 times), stopped (9) and paused (6). Every message was handled once.
  - Three network namespaces, each with a node and a runner, and cuts of 12 s by `iptables` (2026-12-24). A runner that is cut off but alive found three faults that kills do not. Its `claim`, sent before the cut, applied after it and stopped the runner that had taken over, for good. It then kept from its old Discord connection events that the other had handled, so they were answered twice. And a runner that resumed the session while the Plot was out of reach lost what Discord sends again only once. Now a claim in Oleaph DB applies only while its runner has the lease, `keep` claims again when it has the lease and was superseded, a session goes on after a claim only if the Plot is as the runner left it, and the Plot is asked before a program's first `Identify` connects it. After that every message was handled once: 280 with the runner cut off from the other nodes (12 cuts), 60 with it cut off from Discord (3 cuts).
  - With offers (§4.3), cuts of 20 s from Discord only, 80 messages each, every message handled once: with one machine cut off, another took over in 3 of 3 cuts and was ready 11.6 to 12.0 s after the cut; with all three cut off, none did during 3 cuts.
  - On three virtual machines in one data center, each with a node and a runner, at the real Discord (2026-12-24): 340 messages and 51 strikes, every message handled once. Median time until the bot was ready elsewhere: 6.2 s after `SIGKILL`, 1.6 s after `SIGTERM`, 6.9 s after `SIGSTOP`, 6.8 s after a reset of the machine, 6.5 s after a cut from the other machines, 6.0 s after a cut from everything, and 13.6 s after a cut from Discord only. The table is in `crates/access/lenticel/trials/discord` of the Oleaph DB repository.
  - Still to do: a pause between the two steps of a claim, and machines far from each other.
- **Experiment 5:** Benchmark direct `oleaph redis` vs. Lenticel Level 0 (fenced `MULTI`) vs. Lenticel Level 1 (1-RTT `commit_turn` collapsing $M$ writes) on 3 CFT nodes.
- **The program's data on Oleaph DB (2026-12-23, same setup; the runner and the shard's leader killed four times in each run):** a small bot counts each message in a string, a hash, a list and a sorted set.

  | Data kept in | Messages answered once | Count of messages |
  | --- | --- | --- |
  | Oleaph DB, through `with_redis` | 40 of 40 | 40 in all four |
  | A plain Redis beside the Plot | 8 of 40, then stuck | 11 for the 8 answered |

  Unmodified `sir-lancebot`, whose candy game keeps all its data in Redis, ran on Oleaph DB with four kills, and the candies it counted equalled those it had taken away. A kill while it handled a reaction lost that turn: `discord.py` reports reactions only to messages in its memory, so the rerun asked for nothing and the turn was skipped, its writes with it. The bot misses such reactions after any restart.

---

## 6. Workspace Crate Map and Phased Implementation Roadmap

### 6.1 Planned Crate Structure

| Path | Crate / Package | Responsibility |
| --- | --- | --- |
| `crates/core` | `lenticel-core` | **Implemented.** `Generation`, `InputPos`, `TurnId`, `TurnTrigger`, `TurnNumber`, `OpenTurn`, `SessionBootstrap`, `UpstreamCursor`, `KeyExpiry`, `Draft` (`put_with_expiry`, `delete`, `incr_by`), `RecordedOutcome`, `decide_turn_replay` (`HoldUntilPriorConsumed`), `FencedCommand`, `TurnCommit`, `PlotStore`, `MemoryPlot`, `Lease`, `MemoryLease`. |
| `crates/ws` | `lenticel-ws` | **Discord session implemented:** `discord::Link`, a state machine without sockets (identify, heartbeat, resume, close codes, bootstrap frames). The guilds listed in `READY` join the bootstrap frames when their `GUILD_CREATE` arrives and never become turns; later changes to a guild do not update those frames yet, so a new container can start from stale guild data. `discord::Upstream` drives it over TLS WebSockets, with retry backoff and an identify budget; `discord::GuestListener` is the Gateway the container connects to (JSON, uncompressed). Whole scope — Outbound Connection port: persistent WS session, heartbeat/resume, split `SessionBootstrap` + per-turn `UpstreamCursor`, `SessionGap` reporting, one-turn-at-a-time queue. |
| `crates/resp` | `lenticel-resp` | Local RESP2/RESP3 Data port: maps keys into Layout A (`group::key`), routes idle/Level-0 commands via `PlotStore::execute_fenced`, and coalesces open-turn + timer writes into `&mut Draft`. |
| `crates/data` | `lenticel-data` | Multi-model local Data port (HTTP/JSON, S3, MCP): Layout B `oleaph-data` Native KV (`Raw` plot keys), co-located `Vgp` graph overlay, objects, and semantic search. |
| `crates/http` | `lenticel-http` | **Journal logic implemented:** `TurnEffects` decides for each request of a turn whether to send it, answer it from the journal, or hold it until the journaled ones were asked for. `EffectPort` is the server the container uses in place of one service: it sends, journals and replays, and puts the real credentials in. The container cannot choose another host. A `Service` answers in the runner's process instead of behind a URL, and gets a `RequestNumber` with each request of a turn, so that it can answer one that is sent again with its first reply. Planned: a forward proxy for programs that call many hosts. Whole scope — Outbound Effect port: SSRF guard, secret injection, `HoldUntilPriorConsumed` parking, `RecordedOutcome` (responses + handled transport errors), `verify_generation` for background HTTP. |
| `crates/postgres` | `lenticel-postgres` | **Plot implemented:** `PostgresPlot` keeps the Plot in the schema `lenticel` of the program's own database. Each write names its generation in the same statement, so a runner that was replaced writes nothing. **Data port implemented:** a proxy that the program connects to instead of the server; see [the crate's notes](crates/postgres/README.md). It runs what the program writes during a turn in one transaction, which also moves the position. |
| `crates/redis` | `lenticel-redis` | **Implemented:** `RedisPort` wraps any `PlotStore` and serves the program in place of its Redis server; see [the crate's notes](crates/redis/README.md). Commands of a turn are recorded with their replies in Redis, and refused once a newer generation has claimed. |
| `crates/tls` | `lenticel-tls` | **Implemented:** TLS settings that the ports share. |
| `crates/runner` | `lenticel-runner` | **Implemented for a child process and Discord:** `run` starts the program, delivers one event at a time, commits each turn with its cursor, and kills, re-claims and restarts on any failure; an event that fails too often is skipped, or stops the runner if `Worker::on_failure` says so. `keep` does this on one of several machines, chosen by a `Lease` (§4.3). What a service needs of its own (how it is connected to, when it may forget an event, what the program finds in its place) is behind the `Source` and `Line` traits; Discord is the only one so far, and a `Worker` runs with any `Platform`. `Hooks` writes the preloads for Node.js, Bun and Python, which are built into the crate. Drafts stay empty until there is a Data port. Whole scope — Container supervisor (netns / OCI), socket wiring, one-turn-at-a-time coordinator, mandatory `SIGKILL` + fresh `claim()` (`g + 1`) on any `PlotError`. |
| `crates/conformance` | `lenticel-conformance` | **Implemented:** random calls with which every `PlotStore` is tested against `MemoryPlot`, and a check for every `Lease`, also the one in the Oleaph DB repository. |
| `crates/harness` | `lenticel-harness` | **Store implemented:** `lenticel-plotd` serves a `MemoryPlot` over a Unix socket and `RemotePlot` is its `PlotStore` client, so the Plot outlives killed runners. Planned: chaos runner executing Experiments 1–5. |
| `hooks/node` | `@lenticel/node-preload` | **Implemented** (`--require`; `--preload` in Bun): redirects connections to named hosts whatever library opens them, and answers over a control socket when a turn is over. Bun reports no asynchronous work, so there the preload counts the calls that wait for something outside, and asks the garbage collector whether any code of the turn is left. Optional Node.js `--import` module tracking turn completion and background timer separation via `AsyncLocalStorage`. |
| `hooks/python` | `lenticel-python-preload` | **Implemented** (`sitecustomize` on `PYTHONPATH`): the same for `asyncio` programs. Follows which callback caused which, because context variables cannot tell the event that woke a long-lived reader task. |

### 6.2 Ordered Implementation Milestones

1. **Milestone 1 — Falsification Prototype (`lenticel-ws` + `lenticel-http` + `hooks/*` + `lenticel-harness`):** Host `MemoryPlot` in `lenticel-harness`'s separate local-socket daemon process and run **Experiments 1 (1a & 1b runner kill), 2 (with Redis command census), and 3** with one active turn at a time.
2. **Milestone 2 — Option B Integration in Oleaph DB (`oleaph-http` → `lenticel-ws`):** Reuse `lenticel-ws` + durable `SessionBootstrap` / `UpstreamCursor` to deliver outbound WebSocket sessions to deterministic Wasm Apps.
3. **Milestone 3 — Oleaph DB `PlotStore` Adapter & Level 0 Worker (`lenticel-resp` + `Lease`):** Implement Layout A `group::key` + `Bounds::new` fenced `PlotStore` (2-step fence-first `claim`, atomic Level-0 RESP command pass-through) and run **Experiments 4 and 5**.
4. **Milestone 4 — Level 1 Turn Coordinator (`lenticel-runner`):** Ship serialized `Draft` execution (command set frozen from Exp 2), fingerprint-occurrence effect replay, `UnconsumedEffect` commit checks, `SIGKILL` + `g + 1` re-claim on failure, and ITF trace replay against [`specs/lenticel.qnt`](specs/lenticel.qnt).
5. **Milestone 5 — Progressive Migration to Level 2 Apps (`lenticel-data` Layout B):** Route migrated events from `lenticel-ws` directly to Wasm Apps sharing Layout B (`app/<name>/\xFF<wid>`) Plots, or accessing Layout A slotted keys via `Naming::Shared`.

---

## 7. Engineering Rules for Implementers

Every crate added to Lenticel MUST uphold the workspace gate ([`CLAUDE.md`](CLAUDE.md)) so integration into `oleaph` never requires a rewrite:

- **No panics in library crates:** `unwrap`, `expect`, `panic!`, `todo!`, unchecked slice indexing (`buf[i]`), lossy `as` casts, and unchecked arithmetic (`a + b`) are denied at compile time by `[workspace.lints.clippy]`. Use `.get()`, `TryFrom`, and `.checked_add()`.
- **Types over booleans:** `max-struct-bools = 0` and `max-fn-params-bools = 0` are enforced. Represent states, modes, and policies as `#[non_exhaustive]` enums (`EffectRecord`, `IntentOutcome`, `ReplayDecision`, `MismatchPolicy`, `AmbiguousPolicy`), never `bool` flags.
- **Module layout:** Use `foo.rs` + `foo/`, never `mod.rs`. Keep all struct fields private; expose narrow constructors and accessors.
- **Spec co-evolution:** Any change to fencing, draft visibility, or effect replay states in `crates/core` MUST update [`specs/lenticel.qnt`](specs/lenticel.qnt) and its scenario tests in [`specs/lenticel_test.qnt`](specs/lenticel_test.qnt) in the same pull request.

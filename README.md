# Lenticel

Durable boundary runtime for unmodified long-lived programs.

A lenticel is a pore in the bark of a tree: a small opening through which the living
inside exchanges with the outside. Lenticel gives a container three of them.

Lenticel wraps an ordinary container as a disposable process and owns the three
edges where it meets the outside world:

- **Connection port**: holds external sessions (such as outbound WebSockets),
  heartbeats and resume positions outside the guest process, synthesizing
  session bootstrap state on restart and delivering events as turns.
- **Data port**: serves local data protocols (such as RESP) while wrapping keys
  into a single indivisible Plot, fencing every write by monotonic `Generation`,
  and buffering per-turn mutations in a private `Draft` until the turn commits
  atomically with its input position.
- **Effect port**: proxies outbound requests, injecting secrets outside the
  container, recording intent before transmission and responses on return, and
  replaying recorded responses when an unfinished turn reruns after a crash.

 Lenticel does not depend on a specific database. Any engine capable of
single-partition conditional atomic writes can implement
`lenticel_core::PlotStore`. Oleaph DB implements `PlotStore` in one round trip
without core storage changes via hash-tagged Plots and `Guarded::add_within`,
and reuses Lenticel's connection port to drive deterministic WebAssembly Apps.

## Repository layout

- [`DESIGN.md`](DESIGN.md): Architecture, rulings on open research questions,
  storage and wire contracts, falsification experiments, and implementation
  roadmap.
- [`crates/core`](crates/core): Core domain model (`Generation`, `TurnId`,
  `TurnTrigger`, `TurnNumber`, `OpenTurn`, `InputPos`, `SessionBootstrap`, `UpstreamCursor`, `ResumePoint`, `TurnOrigin`,
  `KeyExpiry`, `Draft`, `RecordedOutcome`, `EffectRecord`, `IntentOutcome`,
  `ReplayDecision`, `FencedCommand`, `TurnCommit`, `PlotStore`) and the
  reference in-memory `MemoryPlot`.
- [`crates/ws`](crates/ws): Connection port. Keeps a session with Discord or a
  connection to Slack or Twitch, and serves the container a local one in its place. Asks Telegram
  for updates.
- [`crates/http`](crates/http): Effect port. Sends the container's requests to one service,
  and answers a rerun from the journal instead of sending them again.
- [`crates/runner`](crates/runner): Runs one Discord bot, Slack app, Telegram or Twitch bot as a child
  process: one turn at a time, committed with its position, started again when it dies. Hands it jobs
  that other programs left too, as requests to the program's own HTTP server.
- [`hooks/node`](hooks/node): Preload for Node.js and Bun programs. Points their connections at
  Lenticel and tells when a turn is over.
- [`hooks/python`](hooks/python): The same for asyncio programs in Python.
- [`crates/postgres`](crates/postgres): Data port. Keeps the Plot in the program's own
  PostgreSQL database, and commits what a turn writes there together with its position.
- [`crates/redis`](crates/redis): Stands between a program and its Redis server. Records the
  reply of each command in a turn there, and gives the same one when the turn runs again.
- [`crates/tls`](crates/tls): TLS settings that the ports share.
- [`crates/conformance`](crates/conformance): Random calls with which a store tests itself against `MemoryPlot`
- [`crates/harness`](crates/harness): Test bench for the falsification
  experiments. `lenticel-plotd` keeps a `MemoryPlot` in its own process, so it
  outlives runners killed by an experiment.
- [`trials/discord`](trials/discord): Kills a bot at a real Discord again and again, and counts
  its answers.
- [`trials/slack`](trials/slack): The same with an app on Slack's own library, at a simulated Slack.
- [`trials/telegram`](trials/telegram): The same with bots on grammY and python-telegram-bot, at a
  simulated Telegram.
- [`trials/twitch`](trials/twitch): The same with bots on Twurple and TwitchIO, at a simulated
  Twitch, and with several runners that all listen.
- [`specs/lenticel.qnt`](specs/lenticel.qnt): Formal Quint specification of
  generation fencing, mid-turn effect journaling, and end-of-turn atomic commit,
  paired with [`specs/lenticel_test.qnt`](specs/lenticel_test.qnt).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any
additional terms or conditions. [`CONTRIBUTING.md`](CONTRIBUTING.md) says more.

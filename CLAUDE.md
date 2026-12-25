# Lenticel: rules for contributors and agents

日本語でやりとりする。コードとドキュメントのコメントは英語。

## Architectural boundary

- Lenticel is a storage-agnostic durable boundary runtime for disposable long-lived
  programs (containers).
- **Dependency direction**: `lenticel-*` crates MUST NOT depend on `oleaph-*` crates.
  Storage integration crosses the [`lenticel_core::PlotStore`] trait; Oleaph DB
  depends on Lenticel and implements `PlotStore` (and consumes Lenticel's connection
  port for App outbound sockets).

## Design principles (shared with Oleaph DB)

- DRY: one definition per rule or state transition (`lenticel_core::decide_turn_replay`
  governs all effect journal lookups).
- Behaviour lives in types: enums, newtypes and typestates, never `bool` flags or
  sentinel integers (`Generation`, `TurnId`, `DraftEntry`, `EffectRecord`,
  `IntentOutcome`, `ReplayDecision`). `max-struct-bools = 0` and
  `max-fn-params-bools = 0` enforce this.
- Encapsulation: private fields, `#[non_exhaustive]` public types, narrow
  interfaces. No `pub(crate)` fields.
- No `mod.rs`; use `foo.rs` + `foo/`.
- Library code never panics: no `unwrap`, `expect`, indexing or unchecked
  arithmetic.
- Core safety invariants:
  - `PlotStore::claim` MUST raise `Generation` **before** reading the Plot
    snapshot and verify `generation == claimed` on that read.
  - Every container start or respawn MUST claim a fresh `Generation`.
  - v1 runs strictly one active turn at a time per Worker.
  - A turn's journal and attempt count belong to one event (`TurnTrigger`), never
    to a position. `PlotStore::open_turn` MUST run before the event is delivered,
    and MUST NOT drop the journal of an event upstream can still redeliver.
  - If a Plot write or commit fails while the guest process is alive, the runner
    MUST terminate (`SIGKILL`) the guest process and claim a new `Generation`
    before starting a replacement, because guest heap state cannot be rolled back.

## Gate (all must pass)

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace      # needs LENTICEL_TEST_POSTGRES=postgres://user:password@host/database
                            # and LENTICEL_TEST_REDIS=redis://host
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
(cd hooks/node && node --test && bun test --timeout 6000)   # Bun 1.5 or later
(cd hooks/python && python3 -m unittest discover -s tests)
quint typecheck specs/lenticel.qnt && quint typecheck specs/redelivery.qnt && quint typecheck specs/listeners.qnt
quint test --backend typescript specs/lenticel_test.qnt
quint run --backend typescript --max-samples 2000 --max-steps 30 --invariant safety specs/lenticel.qnt
quint run --backend typescript --max-samples 2000 --max-steps 40 --invariant safety specs/redelivery.qnt
quint run --backend typescript --max-samples 2000 --max-steps 40 --invariant safety specs/listeners.qnt
```

- Lints are not silenced with `allow`. Where an exception is justified, use
  `#[expect(lint, reason = "...")]`.
- Protocol changes in `crates/core` MUST update `specs/lenticel.qnt` and
  `specs/lenticel_test.qnt` in the same change.

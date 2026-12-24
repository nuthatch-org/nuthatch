# Design

How to make an architecture call here. The full text is
[agent-brief/architecture.md](agent-brief/architecture.md); design history is in the
[RFCs](rfcs/README.md).

## Shape

```
RPC (or reth ExEx) -> deterministic decode -> redb hot store (unsealed tip)
                                                   | past finality
                                        content-addressed Parquet segments
                                                   |
                              Burrmill (DataFusion), read-only -> SQL over hot + sealed
```

- **Embedded mode** is the default and the product: one process, no external service.
- **Scaled mode** is the same crates with Postgres as the hot store, split into control plane, writer
  pool and query tier, opt-in at build time (`postgres-store`).
- **Runtime:** N nests, one cursor per chain. A single nest is N=1, not a separate mode.

## Where code goes

| Area | Path |
|---|---|
| The binary: CLI, serving, ingestion, runtime | `src/` |
| Deterministic decode, also builds for wasm | `decode/` |
| Shared engine that also builds for wasm | `core/`, `seal/`, `identity/`, `scaffold/`, `timelapse/` |
| Parquet row window, a path dependency of the binary | `window/` |
| Browser tab and plain wasm module | `embed/` |
| Reference read gateway and dev tools | `tools/` |

Most of these are separate workspaces: a root `cargo test` does not test them. Their tasks are in
`yatr.toml`; `window/` has none.

## Calls

- **Fix the cause.** If a design needs mutable segments, a second segment writer or two chains behind
  a cursor, it is the wrong design.
- **Reorgs are retractions.** Only the affected cursor's hot store changes.
- **Same inputs, same bytes.** Segment boundaries come from the data, not from RPC tuning or fetch
  windows. No clock, randomness or iteration order in anything that reaches stored state.
- **Never rewrite history.** Better ABIs make a new decoding version.
- **Bound everything.** Caches, queues, buffers and per-row state count against 2 GB per cursor. Refuse
  a configuration that does not fit rather than finding out at run time.
- **Blast radius stops at the nest and the cursor.** One bad view, factory or chain must not harm
  another.
- **Variation goes behind a trait or a role flag**, never a `#[cfg]` fork of business logic.
- **Heavy or parked capability is feature-gated**, and a default build behaves as if it were absent.
- **Pick the derivation that fits:** decoded tables first, then a query-time view in `views/*.sql`, then
  an incremental entity in `entities.toml` when recomputing per query is too slow. No imperative
  handlers.
- **The core guards, the operator layer decides.** Timeouts, caps and metrics belong here;
  authentication, metering and billing belong in a gateway.
- **Compatibility:** config, on-disk layout and public surfaces on 5.x are bound by the
  [stability contract](operators.md#stability-contract). A public API or schema change stops an agent
  worker.

## Before merging a change to a hot path

RSS, point-read p50 and tip-lag p50 gate in CI ([correctness rules](agent-brief/correctness.md)); they
run in the slow tier, so ask for the `full-ci` label. Measure instead of predicting:
[benchmarks.md](benchmarks.md).

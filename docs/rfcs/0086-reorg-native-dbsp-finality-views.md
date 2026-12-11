# RFC-0086: Reorg-native incremental views - entities as of any block, labelled by finality

- Status: **Draft (2026-12-11).** Not accepted. Written 2026-12-11 (the 2026 feature freeze lifted on 2026-09-08, per the status log), in
  the same wave as RFC-0082 to RFC-0085.
- Author: Pete (cargopete)
- Date: 2026-12-11
- Depends on: RFC-0041 (authored incremental entities, shipped 3.0.0-alpha), RFC-0062 (maintained
  views, S1 and S2 built), RFC-0021 (one cursor per chain), RFC-0026 (fault quarantine), RFC-0047
  (the sealed directory as a storage contract), RFC-0050 §4 (the missing `safe` arm), RFC-0085 (the
  receipt's `at` field, which this RFC widens to a vector).
- Blocks: RFC-0085 L1 receipts over entity reads at a past block; RFC-0087's `as_of` and finality
  negotiation for agents.
- Nature: changes to entity maintenance and the read path behind an off-by-default cargo feature,
  `finality-views` (§13); a default build is unchanged. In a build with the feature, new on-disk files
  (entity snapshots and delta segments) exist only for nests that declare entities, so a nest without
  `entities.toml` is byte-for-byte unchanged on disk; on the wire, the `finality` field (§5.4) appears
  only on answers to requests that ask for it, so a request that does not opt in gets today's bytes from
  any nest. Outside the delightful core and the multitenant admin surface.

## 1. Abstract

Reorgs already enter RFC-0041's circuits as retractions: the rows the hot-store rollback removes are fed
at weight `-1` before deletion and the replacement rows at `+1` (RFC-0041 §5.2). That part of the memo's
"reorg-native" ask is shipped. What is not:

1. **Entities hold only the present.** `/sql?at_block=N` answers raw tables as they stood at `N`, and
   leaves authored entities out "because they hold only the present" (#2942, `docs/operators.md`). A
   client can ask what the chain said at block `N`, but not what a derived balance was.
2. **Finality is a seal policy, not a label.** `Finality` (`core/src/window.rs:18`) has two arms, `Depth`
   and `FinalizedTag`, and decides only when a block may seal. Nothing tells a reader whether the block
   an answer is as of is `latest`, `safe` or `finalized`, and there is no `safe` arm at all (RFC-0050 §4).
3. **An answer over more than one cursor has no single "as of".** RFC-0058's cross views (parked) and
   RFC-0081 §3.2's `attach` already compose answers across nests, and the moment two of those nests are
   on different chains, a scalar `as_of` is the wrong type.
4. **State grows without a finality boundary.** A retractable `min`/`max` keeps every value per group,
   forever, because the circuit is never told that a block can no longer be retracted.

This RFC makes an entity readable **as of any indexed block** from immutable snapshots sealed past
finality plus Z-set deltas held in redb for the unsealed tail; labels every answer with a **finality
vector**, one entry per cursor read; specifies what happens when a finality label moves backwards; and
uses the finality boundary as the circuit's **lateness** so retractable state is compacted once nothing
can retract it.

## 2. What exists, read 2026-12-11 at `38a29e3b`

- **The circuit.** `core/src/entity_circuit.rs` builds a DBSP circuit from a lowered `Plan` at nest load
  (no generated Rust, no `cargo`, no JVM). Linear aggregates (`count`, `sum`, `avg`) share one `LinAcc`;
  overflow is a fault via `dbsp::algebra::CheckedInt` and a faulted circuit is dead (RFC-0041 §3.3.1).
  Declarations and refusals are `src/entities.rs`. The built-ins `balances`, `exposure`
  (`core/src/exposure.rs`) and `velocity` (`core/src/velocity.rs`) are DBSP-maintained too, with
  reorgs as retractions.
- **Restart.** The circuit is seeded from one finalized relation computed over sealed facts and then
  replays the hot tail (RFC-0041 §5.3). Durable entity checkpoints were explicitly deferred to "a
  follow-up RFC" if restart measurements asked for one: "immutable content-addressed entity
  checkpoints". This is that RFC, asked for by a read requirement rather than a restart one.
- **Reads.** `/derived`, `/derived/{entity}`, `/derived/{entity}/{key}` (`src/serve.rs:611`) and `/sql`
  by name. `provenance.entities` reports `applied_through` and `current` per relation
  (`core/src/answer.rs`, `sql_entity_item`).
- **Historical reads.** `at_block` / `at_time` on `/sql` choose a block, raw tables are cut at it, and
  `read_set_hash` names the sealed segments read (`core/src/seal.rs:45`). Maintained views never answer
  an `as_of` statement from a copy (RFC-0062 §3.3).
- **Reorgs.** The hot store's rollback removes rows above the fork point; sealed segments never see a
  reorg. The seal watermark is one value per nest (`src/seal.rs` module doc).
- **Finality.** `Depth(n)` and `FinalizedTag { fallback_depth }`. Monad seals at `Depth(8)`, Robinhood and
  Arbitrum at the tag with a fallback (RFC-0050, RFC-0051). No `safe` reading is taken anywhere.
- **Embedded DBSP.** dbsp 0.320 is a direct dependency (`Cargo.toml:147`) and runs single-threaded on
  wasm32 with a cfg-only patch (RFC-0075 S0).

## 3. Goals

1. `GET /derived/{entity}/{key}?at_block=N`, `/derived/{entity}?at_block=N` and `/sql?at_block=N`
   naming an entity answer the entity's state as it stood after block `N`, for any `N` from the
   entity's first indexed block to the head, equal to evaluating the authored `SELECT` over facts cut at
   `N`.
2. Every answer to a request that opts in (§5.4) carries a **finality vector**: for each cursor it read, the block it is as of, that
   block's hash, and its finality label, with labels taken from the chain and never inferred from a
   depth unless the chain's policy is a depth, in which case the label says so.
3. A reorg changes an entity's history only above the fork point, by retraction, with no replay of the
   circuit from a checkpoint, and an `as_of` read of a block number that was reorged answers for the
   new canonical block and names its new hash.
4. A finality label that moves backwards is represented, never hidden; one that moves backwards below
   sealed data is a terminal cursor fault named as such.
5. Retractable entity state above the sealed boundary is bounded by the unsealed tail, not by history.
6. Measured targets (§7), labelled as targets, and a reference comparison against Feldera running the
   same SQL, so we know the cost of embedding DBSP rather than guess it.

## 4. Non-goals

- **Rollback-and-replay.** Not reintroduced anywhere. A reorg is a retraction or it is not handled.
- **Mutating sealed data.** Snapshots and delta segments are written strictly past finality, append-only
  and content-addressed. An entity snapshot that would need rewriting means the design is wrong.
- **Merging two chains' block streams in one cursor.** The vector is a label over answers that read
  several cursors; it never orders one chain's blocks against another's.
- **A new cross-chain query surface.** This RFC defines the label such answers must carry. Which
  surfaces compose cursors (RFC-0058, parked; RFC-0081 §3.2 in the engine; agents in RFC-0087) is
  decided by those RFCs.
- **Widening RFC-0041's v1 SQL subset.** Outer joins, `DISTINCT`, holistic aggregates stay refused.
  §5.6 makes the admitted subset cheaper to keep, not larger.
- **Benchmark claims.** §7's Feldera comparison is an internal reference, published as a measurement
  with its conditions, never as a ranking.

## 5. Design

### 5.1 The two halves of an entity's history

For an entity `E` with declaration hash `d` (its identity under RFC-0041 §6):

**Sealed half: snapshots and delta segments.** At each seal of the nest's tables through block `S`, the
cursor also seals, for each entity:

- a **delta segment** `entities/<d>/delta/<from>-<to>.parquet`: every change the circuit emitted for
  blocks in `(previous S, S]`, as rows `(block, key..., weight, value columns...)`, weights in `{-1,
  +1}`, ordered by `(block, key)`; and
- every `snapshot_every` seals (default: when the summed delta rows since the last snapshot exceed the
  entity's current row count), a **snapshot** `entities/<d>/snap/<S>.parquet`: the full keyed state
  after block `S`, ordered by key.

Both are written by the ingestion thread, which is already the only segment writer, through the same
`SegmentSink` (`core/src/seal.rs`), catalogued in the manifest under the entity's declaration hash, and
hashed like any segment (BLAKE3 once RFC-0082 lands). Both describe finalized blocks only, so neither is
ever rewritten. A declaration change moves `d` and starts a new history; the old one is collected by
`nuthatch prune` like any unreferenced segment.

**Hot half: Z-set deltas in redb.** For each unsealed block, the same delta rows are written to a redb
table `ENTITY_DELTAS` keyed `(d, block, key)` in the transaction that commits the block's facts, so a
crash never leaves facts and deltas disagreeing. A reorg's rollback deletes the deltas above the fork in
the same transaction that removes the facts, after feeding the retractions to the circuit as today. The
hot deltas of a sealed range are pruned in the transaction that prunes its facts.

### 5.2 Reading as of a block

`state(E, N)`:

1. `N >= head`: the circuit's live state, as today.
2. `sealed_through < N < head`: the circuit's live state minus the hot deltas for blocks `(N, head]`,
   applied as a Z-set difference keyed by the entity key. This touches only keys changed above `N`.
3. `N <= sealed_through`: the nearest snapshot at or below `N`, plus every delta segment row with
   `snap < block <= N`, consolidated by key (weights summed, keys with weight zero dropped).

Case 3 is a Burrmill scan of Parquet the plan can bound by row group statistics on `block`, which is the
column delta segments are ordered by. Cases 2 and 3 run in the request's own task under `/sql`'s
existing guards (time, rows, the hot-row cap, the byte cap of RFC-0048), and case 2's subtraction counts
against the hot-row cap as the hot rows it reads.

**Correctness rule (normative):** for every `N`, `state(E, N)` equals the authored `SELECT` evaluated
over the facts cut at `N`. This is RFC-0041 §8's parity gate with a block parameter, and it is what the
deterministic simulation in §8 checks at random `N`.

`at_block` on `/sql` stops leaving entities out (#2942): an entity named in the statement binds to
`state(E, N)`. `/derived` gains `at_block` and `at_time` with `/sql`'s placement rules. A maintained view
(RFC-0062) that reads an entity still never answers an `as_of` statement from a copy.

### 5.3 Finality labels

Sealing policy is untouched: `Finality` keeps deciding when a block may seal. Beside it, each cursor
records a **label watermark** per poll:

```
labels(chain) = { latest: (n, hash), safe: Option<(n, hash)>, finalized: (n, hash), source }
```

- `latest` is the cursor's own head. `finalized` is the `finalized` tag where the chain's policy reads
  it, or `head - depth` under `Depth(n)`, in which case `source` is `"depth:n"` and the label is reported
  as `finalized_by_depth` so no reader mistakes a proxy for consensus. `safe` is read from the `safe`
  tag where the endpoint serves it, and absent otherwise. This adds one tag read per poll where `safe`
  is served; it adds no seal-loop arm, which is the change RFC-0050 §4 declined to make.
- Where RFC-0083's light client is configured, `finalized` comes from it and `source` is
  `"consensus"`. That is the only source that RFC-0085 L2 accepts.

A block's label is the strongest watermark at or above it. Labels are kept per cursor in redb meta,
written with the block's commit.

### 5.4 The finality vector

An answer's provenance gains `finality`, one entry per cursor the answer read, when the request opts
in: by `finality=1`, by any of the placement forms of §5.7 (`at_block`, `at_time`, `at=finalized`,
`at=safe`), or by the MCP tools' `at` argument. A request that does none of these gets no `finality`
field and today's response bytes, from a nest with or without `entities.toml`:

```json
"finality": {
  "ethereum": { "chain_id": 1,     "as_of": 24100512, "hash": "0x…", "label": "latest",
                "safe": 24100480, "finalized": 24100416, "source": "tag" },
  "base":     { "chain_id": 8453,  "as_of": 39001220, "hash": "0x…", "label": "safe",
                "safe": 39001220, "finalized": 39000901, "source": "tag" }
}
```

A single-nest answer has one entry, and its `as_of` equals today's scalar `provenance.as_of`, which
stays for compatibility. The vector is what RFC-0085's receipt carries in `at` for a multi-cursor answer,
and **an answer over several cursors is defined only relative to its vector**: two runs with the same
vector and the same inputs must give the same rows; two runs with different vectors are different
questions. A client that needs a consistent cut asks for one by label:

- `at=finalized` binds each cursor to its own `finalized` watermark at request time;
- `at=safe` to `safe`, refusing by name for a cursor whose chain serves no `safe`;
- `at_block` remains per nest; for a multi-cursor surface the form is `at_block[<chain>]=N`.

A multi-cursor answer is never labelled with the weakest or strongest entry alone. A UI that wants one
word shows the vector's minimum label and says it is the minimum.

### 5.5 When a label moves backwards

Labels are observed, not derived, so they can regress: a `safe` head can be reorged on Ethereum, an L2's
`finalized` can be re-reported lower by a different endpoint after failover, a `Depth` proxy can be
contradicted by a deeper reorg. Normative handling:

1. **`latest` or `safe` regresses above `sealed_through`.** The hot store's rollback runs as for any
   reorg (retractions into every circuit, hot deltas deleted), and the label watermark is set to the new
   value. Answers given earlier keep their vector, which now names a hash that is no longer canonical;
   that is exactly what lets a client or a verifier (RFC-0085 §5.8 step 3) see the answer was reorged,
   rather than wrong.
2. **`finalized` regresses but stays above `sealed_through`.** Treated as (1) for the hot store. The
   cursor logs it at `warn` with both values and the endpoint, increments
   `nuthatch_finality_regressions_total{chain,label}`, and does not seal past the lower value until the
   label recovers. A `finalized` regression on a chain with a consensus source is a fault of that source
   and is surfaced as one.
3. **`finalized` regresses below `sealed_through`, or a block at or below it changes hash.** Sealed
   segments and entity snapshots are immutable, so there is nothing to retract into. This is a terminal
   cursor fault under RFC-0026, named `finality regressed below the seal`, with the sealed block, the old
   and new hashes and the source. The cursor stops; its co-tenants on other cursors do not. Recovery is
   a person's decision: if the chain really finalized two histories, nuthatch is not the place to choose.

**Non-monotone views across finality.** A view over "rows not yet finalized" (a pending-withdrawals
panel) is non-monotone in the label: rows leave it when they finalize, not when they are retracted.
That is expressible today as a statement over hot facts with a block predicate, and stays a request-time
view. It is **refused as an entity**: the circuit's input is the fact stream, and a label watermark is
not a fact; feeding it as one would make entity state depend on when an endpoint answered a tag, which
non-negotiable 4 forbids. `entities.rs` gains the refusal, named.

### 5.6 Finality as lateness: bounding state

RFC-0041 admits `min` and `max`, which under retraction must keep every value of a group, since
retracting the current maximum needs the next one. Over long horizons this is the state that grows. But
a fact at or below `sealed_through` can never be retracted (§5.5 rule 3 makes the contrary a fault). So:

- The cursor advances a per-circuit **waterline** to `sealed_through` after each seal.
- Operators keeping retraction history consolidate history at or below the waterline: a `min`/`max`
  group keeps the extreme of its sealed values as one scalar plus the full multiset of its unsealed
  values only. Linear aggregates already keep only sums.
- The joins RFC-0041 admits (inner equijoins on named keys) keep their integrated traces; consolidation
  below the waterline merges a key's sealed rows into one weighted row, which is DBSP's trace
  compaction applied at a boundary the chain, not the clock, decides.

[VERIFY: whether dbsp 0.320's lateness and waterline support (Feldera's `LATENESS`) applies to the
operators `entity_circuit.rs` constructs, or whether the consolidation must be done by restructuring the
plan into a sealed scalar input plus a retractable tail input. S0 answers this; the second form needs
nothing from DBSP that the circuit does not already use.]

State above the waterline is then bounded by the unsealed tail's distinct keys and values, which is the
property goal 5 asks for. Restart becomes: load the latest snapshot of each entity, apply sealed deltas
after it, then replay the hot tail, replacing RFC-0041 §5.3's whole-history seed query.

### 5.7 Surfaces

- `/derived/...?at_block=N|at_time=T|at=finalized|at=safe`.
- `/sql?at_block=N` includes entities. `at=finalized` and `at=safe` join `at_block` and `at_time` as
  placement forms on `/sql`.
- The MCP entity and SQL tools take the same `at` argument (RFC-0016's tools, RFC-0087 §5).
- Provenance: `finality` (§5.4) on every answer to a request that opts in, never otherwise; `entities[].as_of` per relation where a statement reads
  an entity at a past block.

## 6. Against the non-negotiables

1. **Single static binary.** No new dependency; dbsp and redb are in the tree. No external service:
   Feldera appears only in §7's bench job.
2. **Footprint.** The waterline reduces resident state. Delta segments add sealed bytes on disk, not RAM.
   Case 2 reads are bounded by the hot-row cap. S4 gates on the dense multi-nest RSS benchmark, and a
   regression there stops the slice, per `docs/agent-brief/correctness.md`.
3. **No phone-home.** One more tag read (`safe`) per poll to the operator's own RPC, nothing else.
4. **Determinism.** Snapshots and deltas are deterministic functions of finalized facts and the
   declaration; their bytes follow RFC-0082's writer profile. A label watermark never enters a circuit
   (§5.5). Reorgs touch only the hot store of the affected cursor.
5. **Licence.** dbsp is already a dependency; Feldera/DBSP are on non-negotiable 5's safe-dependency
   list (MIT OR Apache-2.0). Feldera itself is not a dependency.

## 7. Targets and the Feldera reference

Targets, not results. Baselines are RFC-0041's measured figures on the Lodestar copy: one block's update
flat at about 285 µs against 309,548 groups, and the replaced panel at p50 87.7 ms.

| Measure | Target |
|---|---|
| Per-block entity update, with delta writes | within 1.2× RFC-0041's 285 µs at the same group count |
| A 64-block reorg's retraction across all of a nest's entities | under 50 ms, no circuit replay |
| `state(E, N)` point read, `N` in the hot tail | p50 under 10 ms |
| `state(E, N)` point read, `N` sealed, one snapshot interval back | p50 under 150 ms |
| Restart from snapshot vs RFC-0041's seed query on Lodestar | at least 5× faster |
| Resident entity state on a 3-year `max`-heavy entity, after the waterline | bounded by the unsealed tail; within the cursor's 2 GB with the dense multi-nest set |

**Feldera as reference.** A bench-only job runs the same entity SQL in Feldera (the open-source DBSP
pipeline) over the same recorded fact stream (RFC-0039's tape), with the same retraction schedule,
single worker, and records throughput and latency beside nuthatch's embedded circuit. Its purpose is to
know what embedding costs: if nuthatch is more than 2× slower per block on an identical plan, that is a
bug to find in `entity_circuit.rs`, not a number to publish. Results go into `docs/bench/` as a measured
artefact with conditions, under the benchmark rules in `correctness.md`; they are not compared with any
other indexer, and Feldera is never in the default build or a user's path.

## 8. Order of work

| Slice | What | Gate | Size |
|---|---|---|---|
| S0 | **Kill question: can state at an arbitrary block be served within budget, and does the waterline need DBSP's lateness?** Spike on a copy of Lodestar: write delta rows for 30 days of blocks, take snapshots, answer `state(E, N)` at 1,000 random `N`, compare to the authored `SELECT` cut at `N`; answer §5.6's [VERIFY]. | All 1,000 equal. Delta bytes per sealed range recorded, and under 2× the facts' bytes for Lodestar's entities. **Stops the RFC** if a sealed-range read exceeds 1 s p50 at one snapshot interval, or delta bytes exceed 5× facts. | 4 days |
| S1 | Hot deltas in redb with the commit; case 2 reads; `/derived?at_block` for the hot tail. | Random reorg property test (RFC-0041 §8's, extended): after any apply/retract sequence, `state(E, N)` for every hot `N` equals a clean replay of the surviving chain. A crash between facts and deltas impossible by construction (one transaction), tested with a killed process. | 5 days |
| S2 | Sealed deltas and snapshots, case 3, restart from snapshot, `prune` collecting old declaration histories, `at_block` on `/sql` including entities (#2942). | Parity at random `N` across the sealed range on two fixture nests; a nest without `entities.toml` byte-identical on disk; restart target met or recorded. | 6 days |
| S3 | Finality labels and the vector in provenance; `safe` tag reads; §5.5's three rules with their metric and fault; `at=finalized`, `at=safe`. | Fixture RPC that regresses `safe`, regresses `finalized` above the seal, and below it: rollback, warn-and-hold, terminal fault respectively, each named. Multi-chain runtime test: an opted-in answer naming two cursors carries two entries; a request that does not opt in is byte-identical to today's, with and without `entities.toml`. | 4 days |
| S4 | The waterline (§5.6), by DBSP lateness or plan restructuring as S0 decided. | Resident state on a `max`-heavy fixture entity flat as sealed history grows 10×; dense multi-nest RSS benchmark not regressed. | 5 days |
| S5 | Feldera reference job and §7's figures recorded; the non-monotone-entity refusal; docs. | `docs/bench/rfc-0086-feldera-reference.json` written; the refusal names the construct. | 3 days |

## 9. Testing

- **Parity at a block** is the gate on every slice: authored `SELECT` over facts cut at `N` equals
  `state(E, N)`, for random `N`, on every fixture entity and on the built-ins.
- **Reorg convergence**: the existing apply/retract property test gains reads at random past blocks
  between operations.
- **Immutability**: a test asserts no code path opens an entity snapshot or delta segment for writing
  after it is catalogued, mirroring the sealed-segment rule.
- **Mutation**: the hot-delta subtraction, the snapshot-plus-delta consolidation and the waterline are
  each mutated in tests that must go red.

## 10. Risks

1. **Delta volume.** An entity whose every block touches many keys writes many delta rows; S0 measures
   it on the real workload before anything is built.
2. **Label sources disagree.** Two endpoints can report different `safe` heads. The vector records the
   source; RFC-0083's consensus source is the only one that can be trusted without an endpoint.
3. **The waterline is subtle.** A consolidation that runs one block early loses a value a reorg would
   need. §5.5 rule 3 makes that reorg a fault anyway, but the property test asserts the waterline never
   passes `sealed_through`.
4. **Two history mechanisms.** RFC-0062's copies and this RFC's snapshots both store derived state. They
   answer different questions (a view at the served watermark; an entity at any block) and RFC-0062 §3.3
   already keeps copies out of `as_of` reads, so they never answer the same request.

## 11. Alternatives

- **Replay from a checkpoint to answer `as_of`.** Correct, and costs a circuit replay per request.
  Rejected for the same reason RFC-0041 rejected request-time derivation.
- **Store a full snapshot per block.** Simple to read, and state times blocks on disk.
- **Bitemporal entity tables in redb.** Puts unbounded history in the hot store, which only the tip
  should occupy.
- **Feed finality labels into the circuit as facts.** Non-deterministic input to stored state (§5.5).

## 12. Open questions

1. `snapshot_every`: a fixed number of seals, or the delta-to-state ratio §5.1 proposes.
2. Whether delta segments should be published to the mirror (RFC-0052) so a tab or a peer can answer
   `as_of` entity reads, and whether that waits for RFC-0082's format version.
3. Whether `at=safe` should fall back to `finalized` on a chain without a `safe` tag, labelled, rather than
   refuse.
4. Whether the vector's chain keys are registry names (`ethereum`, `base`) or chain ids alone.

## 13. Feature boundary and zero-impact guarantee

Everything this RFC adds to the binary is behind the cargo feature `finality-views`, **off by default**. The `at_block`/`at_time`/`at` placement forms on `/derived`, `at=finalized` and `at=safe` on `/sql`, the `finality` provenance field, the `safe` tag read, the snapshot and delta files, the waterline and the metrics and fault of §5.5 exist only in that build; entity maintenance in a default build is today's.
Without it:

- **The delightful core is untouched.** `init` writes nothing new, `dev` behaves as today, CLI help,
  config, on-disk layout and every response byte are what they would be had this RFC not been written.
- **The multitenant admin surface is untouched.** No runtime route, `mounts.toml` key, admin API field or
  admin-page element is added in any build; settings that exist are per nest, two mounts of one NID share
  one setting as they share one dataset, and a tenant label never enters what this RFC produces.


## 14. RFC-0044 §8

New query parameters, an opt-in provenance field and new sealed files, behind the off-by-default
`finality-views` feature. If accepted, this
wants its line in `docs/agent-brief/build-order-status.md`, scoped to S0's evidence.

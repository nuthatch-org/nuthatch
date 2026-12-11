# RFC-0085: Tiered verification receipts - answers that say how far they can be checked

- Status: **Draft (2026-12-11).** Not accepted. Written 2026-12-11 (the 2026 feature freeze lifted on 2026-09-08, per the status log), in
  the same wave as RFC-0082 (deterministic, content-addressed segments), RFC-0083 (light-client-anchored
  ingestion) and RFC-0084 (the nest swarm). Where this RFC needs a detail of one of those, it states the
  detail it needs, so it stands or falls on its own text if theirs changes in review.
- Author: Pete (cargopete)
- Date: 2026-12-11
- Depends on: RFC-0082 (BLAKE3 segment roots and the segment manifest, for S4 onward), RFC-0083
  (anchored headers and completeness proofs, for L2), RFC-0016 §4 (the provenance stamp), RFC-0052 (the
  mirror, where a verifier fetches segments), RFC-0061 (256-bit values stay decimal text), RFC-0062 §3.2
  (the canonical serialization of hot rows), RFC-0073 FR4 (the opt-in `Nuthatch-Cost` header, the model
  for an opt-in response field), RFC-0079 (the Arrow answer and its `x-nuthatch-answer` header).
- Blocks: RFC-0087 (receipt tier negotiation and the browser verifier), RFC-0088 (receipts on the graph
  surface and on Amp-sourced data).
- Nature: new capability behind an off-by-default cargo feature, `receipts` (§12), opt-in per request
  even in that build; a default build is unchanged and a default answer is byte-identical to today's.
  L0 signing stays behind a further off-by-default feature until S0 and S3 have measured it. L3 is a
  reserved label and nothing is built for it (§5.6). Outside the delightful core and the multitenant
  admin surface.

## 1. Abstract

Every `/sql` answer already says where it came from: `provenance.nid`, `as_of`, `sealed_through`,
`registry_hash`, and, when asked as of a sealed block, `segments_sha256` (`core/src/answer.rs:413`).
`nuthatch evidence` (`src/evidence.rs`, #2944) turns one answer into a bundle someone else can replay
against a nest with the same identity. `nuthatch audit chain` (`src/chain_verify.rs`, #3096) re-reads a
sealed block from an RPC and proves its rows are what the block commits to. Three good tools, none of
which tells a client, in the answer itself, **what it would take to check this answer and how far the
check reaches**.

This RFC defines a **verification receipt**: a versioned object attached to an answer on request,
carrying exactly the facts a verifier needs, labelled with the strongest **tier** those facts support.

| Tier | Name | A verifier can establish | Trusts |
|---|---|---|---|
| L0 | Signed | This operator's node, at this nest identity, gave this answer | the operator |
| L1 | Reproducible | Re-running the statement over the named inputs gives the same rows | the inputs' provenance (the RPC or dataset that fed them) |
| L2 | Anchored | L1, and the inputs are in Ethereum's finalized chain, and (optionally) none is missing | Ethereum consensus (sync committee) and the hash functions |
| L3 | Succinct | Reserved. A proof checkable without re-running. Not built, not proposed for build (§5.6) | - |

The tiers are a ladder of what a client may stop trusting, not a ladder of features. L1 needs no key
and no network call by the node; it is the property `docs/agent-brief/out-of-scope.md` already names as
the whole of nuthatch's verifiability ("deterministic re-execution of the core + content-addressed
segments; nothing heavier"), written down as a wire format. L2 adds hash and Merkle checks against
consensus, the same class of check RFC-0081 §3.5 and §3.6 argued are not zk.

## 2. What exists, read 2026-12-11 at `38a29e3b`

- **Provenance.** `SqlFacts` (`core/src/answer.rs:370`) carries `as_of`, `sealed_through`,
  `first_indexed`, `history_from_deployment`, `registry_hash`, `nid`, the maintained relations that
  answered (`entities`), `reproducibility` (`SNAPSHOT_REPRODUCIBLE` when offchain data was read),
  `labels_sha256` and `segments_sha256`. `sql_envelope` writes them; the node's router and a tab's
  worker both build responses here, so a field added once appears in both (RFC-0075 §7).
- **The read set.** `read_set_hash` (`core/src/seal.rs:45`) hashes the sorted `table\tsegment-hash`
  lines of every segment a statement at a block reads, and returns `None` if any is provisional. It is
  sha256, and it is computed only when the statement names a block (`historical_block`,
  `src/serve.rs:5978`).
- **Segment identity.** A segment's hash is sha256 over the Parquet file bytes, `created_by` included
  (`src/seal.rs`, audit F-D3): same binary, same bytes; across arrow-rs releases, possibly not. RFC-0082
  is the RFC that pins the writer profile and moves segment roots to BLAKE3.
- **Replay.** `evidence::make` records `rows_sha256` (each row's JSON, keys sorted, rows sorted),
  `labels_sha256` and `segments_sha256`; `evidence::verify` asks a nest with the same identity again.
  It replays against another node, not against bytes.
- **Chain checks.** `chain_verify.rs` checks header hash and parent link, transactions and receipts
  roots, the logs bloom, and that sealed rows equal the receipts' logs decoded by the nest's registry.
  `sealed_audit.rs` (RFC-0049 §10 item 5) compares samples against a second endpoint. In the engine,
  `embed/src/verified.rs` and `embed/src/complete.rs` carry RFC-0065 S5's Helios-verified head and
  RFC-0081 S4's receipts-root completeness check.
- **The engine.** Burrmill (DataFusion beneath, `burrmill` v0.5.3, `Cargo.toml:146`) replaced DuckDB in
  4.1. DuckDB is no longer in the binary. DataFusion's default batch is 8,192 rows
  (`tests/engine_batch_boundary.rs` records the batch figures), and DataFusion's `target_partitions`
  defaults to the core count; nothing in this tree sets it [VERIFY: whether Burrmill pins it]. If it is
  not pinned, the same statement may aggregate in a different order on two machines.
- **An opt-in response field already exists:** `Nuthatch-Cost: 1` (`src/cost.rs`, RFC-0073 FR4). With
  the header absent, nothing in that module runs.
- **Signing material in the tree:** `k256` and alloy's EIP-712 hasher, behind the `counter` feature for
  x402 (`src/x402.rs`). No signing key exists in a default build, and the node holds none.

## 3. Goals

1. A client that sends `Nuthatch-Receipt: L1` (or `receipt=L1`) to `/sql`, `/q/{name}`, an entity read
   or an MCP query tool gets the answer plus a receipt, or a named refusal saying which tier is
   available and why the requested one is not.
2. **An L1 receipt is sufficient to re-execute.** Given the receipt, the statement and access to the
   named segments (any mirror, any peer, a local copy) and to any RPC for the hot part, an independent
   verifier reproduces the same `result.root` or proves the answer wrong.
3. **The tier is never overstated.** A receipt that cannot support L1 says L0; one that cannot support
   L0 is not attached. A tier is computed from facts in hand, never configured.
4. Burrmill's execution of a receipted statement is deterministic across machines, partition counts
   and restarts, under a named **determinism profile**, and DuckDB serves as an out-of-binary
   reference oracle for that profile (§5.4).
5. With no receipt requested, every answer is byte-identical to today's, and no receipt code runs.

## 4. Non-goals

- **General zero-knowledge SQL.** L3 is a reserved label over a restricted query class, and even that is
  not proposed for build (§5.6). Nothing here is a ZK-SQL headline.
- **TEE attestation of any kind.** Out of scope by `out-of-scope.md`, and a receipt whose trust root is a
  vendor's attestation key is the opposite of re-execution.
- **Trusting the operator's signature as verification.** L0 is attribution: it makes a lie
  attributable, not detectable.
- **A hosted verifier or a verification service of ours.** `nuthatch verify` runs where the client
  runs. RFC-0087 puts it in a browser; nobody calls us.
- **Receipts on writes, admin routes, metrics or health.** Read answers only.
- **Receipts over offchain data beyond what it is.** An answer that read RFC-0045 snapshots is
  reproducible by snapshot, not re-derivable from chain; the receipt names the snapshot hashes and
  caps the tier at L1 (§5.2).

## 5. Design

### 5.1 The receipt object

Version 1. Every hash field is a self-describing string `alg:hex` (`sha256:…`, `blake3:…`), so S1 can
ship over today's sha256 read set and S4 can move to RFC-0082's BLAKE3 roots without a version bump.

```json
"receipt": {
  "v": 1,
  "tier": "L1",
  "offered": ["L0", "L1"],
  "identity": {
    "nid": "…", "registry_hash": "…", "binary": "nuthatch 5.31.0",
    "engine": "burrmill 0.5.3", "profile": "det-1"
  },
  "statement": { "sha256": "…", "kind": "sql" },
  "at": { "as_of": 24100512, "sealed_through": 24100380 },
  "sealed": {
    "root": "sha256:…",
    "segments": [ { "table": "transfer", "from": 23900001, "to": 24000000, "id": "sha256:…" } ]
  },
  "hot": {
    "from": 24100381, "through": 24100512,
    "block_hash": "0x…", "finality": "latest",
    "rows_root": "blake3:…", "rows": 412
  },
  "offchain": null,
  "plan": { "hash": "blake3:…" },
  "result": { "root": "blake3:…", "count": 97, "truncated": false, "order": "total" },
  "anchor": null,
  "signature": null
}
```

Normative rules:

- `identity.profile` names the determinism profile (§5.4) the statement ran under. A statement that ran
  outside every profile cannot carry L1.
- `statement.sha256` is over the statement's bytes as received, plus, for `/q/{name}`, the declared
  query's name and its typed arguments in canonical form (RFC-0034's types: `int`, `address`). The
  client already holds the statement; the receipt binds it rather than repeating it.
- `sealed.segments` lists every segment the plan *scans*, from the same read set `read_set_hash`
  computes, extended from `as_of`-pinned statements to every receipted one. `sealed.root` is the hash
  of their sorted `table\tid` lines, as today. A provisional segment in the read set caps the tier at
  L0, as `read_set_hash` already returns `None` for one.
- `hot.rows_root` is BLAKE3 over RFC-0062 §3.2's canonical serialization of every hot row the statement
  read: tables in name order, rows in canonical byte order, keys sorted, length-prefixed. `block_hash`
  is the hash of `hot.through` as the store recorded it at ingestion. `finality` is `latest`, `safe` or
  `finalized` as the cursor's own policy (`core/src/window.rs:18`) labelled that block.
- `result.root` is BLAKE3 over the answer's rows in canonical encoding: each row as the JSON answer
  writes it (decimal text for 256-bit values, RFC-0061), keys in column order, length-prefixed. When
  `order` is `total` the rows are hashed in answer order; when it is `multiset` they are hashed sorted
  by their encoded bytes, as `evidence::rows_hash` does. `truncated: true` is permitted only with
  `order: total` (§5.4 rule 5).
- `signature`, when present, is over the receipt with `signature` set to `null`, serialized as
  canonical JSON (RFC 8785).

Carriers: the JSON envelope gains a top-level `receipt`. The Arrow answer carries it in an
`x-nuthatch-receipt` header beside `x-nuthatch-answer` (RFC-0079 §13). Flight SQL repeats that header.
MCP tool results carry it in the structured content beside the rows. GraphQL answers carry it in
`extensions.nuthatch_receipt` (RFC-0088). A receipt is computed in the same task as the rows, for the
same reason provenance is (#932): read out on the response path, it can name a newer state than the
rows came from.

### 5.2 How the tier is decided

Computed per answer, highest first, from facts in hand:

1. **L2** if every input row is covered by an anchor (§5.5) for the blocks it came from, the hot part
   is empty or `finalized` and anchored, and L1 holds.
2. **L1** if the statement ran under a determinism profile, no input segment is provisional, the read
   set and hot rows were captured with the rows, no offchain table was read *or* every offchain read is
   named by snapshot hash, and §5.4's statement rules all pass.
3. **L0** if a signing key is configured.
4. Otherwise no receipt, and a request for one is refused with `409` and
   `{"error": "receipt unavailable", "reasons": [...]}` naming each failed condition. A request for
   `L1` that can be met only at `L0` is refused the same way; the node never silently downgrades.

An answer that read offchain data carries `offchain` (the snapshot hashes `provenance.offchain`
already lists) and is capped at L1: a verifier can re-execute it only by obtaining the same snapshots,
and nothing anchors a snapshot to a chain. An answer served from a maintained view's copy (RFC-0062) is
receipted over the copy's own inputs, which its identity already enumerates, or refused when that
enumeration is unavailable; a copy is never itself an input a verifier is asked to trust.

Entity reads (`/derived`, RFC-0041) are receipted at L1 by naming the entity's declaration hash and
the facts it was maintained from up to `applied_through`. Re-execution is the authored `SELECT` over
those facts in DuckDB-parity form, which RFC-0041 §8 already proves equal to the circuit's state.

### 5.3 Requesting a receipt

`Nuthatch-Receipt: L1` asks for at least L1. `Nuthatch-Receipt: any` asks for the strongest available
without refusing. `Nuthatch-Receipt: >=L2` is the form an agent uses (RFC-0087 §5.3). Absent, no
receipt code runs: the gate is checked once, before the statement, exactly as `Nuthatch-Cost`.

A receipted statement may be **refused for its shape before it runs**, by name, when §5.4's rules show
it cannot be reproduced. That refusal costs no scan, so it cannot be used to measure a nest.

### 5.4 Burrmill determinism: the profile, the rules, and the oracle

A receipt promises that a second machine gets the same rows. That is a property of the engine, not of
the receipt, and today it is unmeasured. Normative requirements for profile `det-1`:

1. **Fixed physical shape.** A receipted statement runs with `target_partitions = 1` and the batch size
   Burrmill pins, regardless of the host's cores, unless S0 shows the admitted statement class is
   partition-invariant at higher counts, in which case the profile records the counts it was proven
   at. The plan hash is taken after optimisation under these settings.
2. **No floating-point aggregation and no float arithmetic feeding a result column.** Refused, as
   RFC-0041 §3.3 refuses it, because addition over floats is not associative and partial aggregation
   order is the engine's choice.
3. **Exact decimals with stated rounding.** 256-bit values enter as decimal text (RFC-0061); `_dec`
   columns are `Decimal(76, 0)` or wider-by-text. Division and `avg` round to the result scale
   half-to-even; an operation whose result cannot be represented **refuses** (RFC-0041 §3.3.1), never
   wraps or saturates. Where Burrmill's semantics differ from this rule, the function is outside
   `det-1` until it is changed or the rule is amended; the profile's function allowlist is the
   authority, not the engine's documentation.
4. **No volatile input.** `now()`, `random()`, `uuid()`, bare `current_timestamp` (RFC-0033 §4's
   `COLUMN_REF` finding) and any function reading the clock, the environment or the filesystem refuse.
   Time functions evaluate in UTC.
5. **Order and truncation.** A statement with `LIMIT` or `OFFSET` must have an `ORDER BY` that is total
   over its output (a unique key, or every output column) or it is refused. Without `LIMIT`, an answer
   is hashed as a multiset, so plan-dependent output order cannot change `result.root`. A truncated
   answer (`max_rows`) is receiptable only when the order is total, since otherwise which rows were cut
   is the engine's choice.
6. **Canonical hot materialisation.** The hot rows copied for a statement (`analytics.rs`'s hot side,
   RFC-0048 §2) are registered in canonical order, so a plan that preserves input order sees the same
   order on every machine.
7. **Engine identity is part of the answer.** `identity.binary` and `identity.engine` name exact
   versions. A verifier on a different engine version may still reproduce `result.root`, and when it
   does the answer is verified; the plan hash is then expected to differ and is informational. A
   verifier on the *same* versions that gets the same `result.root` but a different `plan.hash` has
   found configuration drift, and reports it.

**The plan hash** is BLAKE3 over Burrmill's optimised logical plan rendered in its canonical display
form, with literal values and table bindings substituted by their receipt identities. It is evidence
about *how* the answer was computed, used to diagnose a mismatch; it is not what makes an answer
verified. `result.root` equality under re-execution is.

**DuckDB as the reference oracle.** DuckDB is not in the binary and this RFC does not put it back.
In CI, a `receipt-oracle` task runs the receipt corpus (§8) through the DuckDB CLI over the same
Parquet segments and an exported copy of the same hot rows, computes `result.root` the same way, and
compares it with Burrmill's. DuckDB is the oracle because it was nuthatch's engine until 4.1 and every
RFC before then states its semantics as DuckDB's (RFC-0041 §8, RFC-0033 §4); two independent engines
agreeing is evidence neither has a private bug. Disagreement is not resolved by preferring either:
the statement class leaves `det-1` until a person decides which is right, and the decision is recorded
in the profile's changelog. The oracle never sits in a data path and never runs in a user's binary.

### 5.5 L2: anchoring the inputs

L2 consumes two objects RFC-0083 defines and this RFC needs only in the following shape:

- An **anchored header**: an execution block header `(number, hash, parent_hash, receipts_root,
  logs_bloom)` together with a chain of evidence to a beacon `finalized` checkpoint verified through the
  sync committee, or, for history older than EIP-2935's 8,191-block window, through an accumulator
  (pre-merge era1 epoch accumulators, post-Capella `historical_summaries`). How that evidence is
  produced and stored is RFC-0083's.
- A **completeness statement** for a block range and a filter: either every block's full receipts were
  hashed to `receipts_root` (the all-receipts check `chain_verify.rs` and `embed/src/complete.rs` do),
  or a bloom-gated check (RFC-0081 §3.5), or a proof of the kind RFC-0083 specifies for sparse scans.

The receipt's `anchor` field then carries:

```json
"anchor": {
  "chain": 1,
  "checkpoint": { "slot": 10512345, "block_root": "0x…" },
  "segments": [ { "id": "blake3:…", "first_hash": "0x…", "last_hash": "0x…", "complete": "receipts" } ],
  "rows": null
}
```

- **Aggregate answers** are L2 when every input segment's block range is anchored (its last block hash
  linked to the checkpoint, its first block's parent linked to the previous segment's last) and each
  segment carries a completeness statement for the nest's filter. RFC-0082's segment manifest is where
  a segment's block-hash range lives; the anchor binds that range to consensus. The answer is then
  "re-executable (L1) over inputs that are exactly the chain's (anchored and complete)".
- **Row-level answers** (point reads and filters returning event rows, up to a cap, default 1,000 rows)
  may carry `anchor.rows`: per row, the receipt-trie Merkle-Patricia inclusion proof of the
  transaction's receipt under `receipts_root`, and the log's index within it. A verifier then checks
  each row against the chain without obtaining any segment. Above the cap the answer is L2 by segment
  or not at all; the node never builds an unbounded proof.
- **Without completeness**, an answer whose inputs are anchored but not proven complete is labelled
  `L2-` in `tier` with `complete: false`: every row is shown to be in the chain, none is shown not to be
  missing. That is RFC-0065 §6's honest claim, given a name. Agents asking `>=L2` do not accept `L2-`
  unless they say `>=L2-`.
- **L2 on chains other than Ethereum L1** is whatever RFC-0083 can anchor. An Arbitrum block anchored
  through a confirmed assertion is a week behind (RFC-0081 §3.6, declined by Chief for the engine); a
  hot or recent L2 answer is L1 at best and says so.

Proof material is assembled on request, from receipts the node fetches or holds, and is bounded per
request by the same byte budget `/sql` answers live under. Inclusion proofs are not stored by default.

### 5.6 L3: reserved, and why it is not proposed

`out-of-scope.md` lists zk proofs. This RFC does not ask to change that, and nothing in §7 builds
toward it. L3 is reserved in the tier enum so that a later decision does not need a receipt version
bump, and so that a client can see the word and know it is not offered. The research question, recorded
so it is asked properly if Chief ever reopens it: whether a zkVM (SP1 or RISC Zero, both Apache-2.0 or
MIT) can prove execution of a **narrow Burrmill sub-engine** - filters over one table, point lookups,
`count`/`sum`/`min`/`max` over exact integers, no joins - over inputs identified by BLAKE3 segment roots,
in a time and memory a ≤2 GB cursor tolerates. Until that question is answered by a spike Chief has
authorised, L3 answers `409` with reason `tier not offered`.

### 5.7 Signing (L0)

With the `receipt-sign` feature, an operator may configure `[receipts] key_file = "…"`, a secp256k1 key
generated locally by `nuthatch receipts keygen` and never transmitted. The signature is EIP-191 over the
canonical receipt, so any Ethereum tool recovers the operator's address; the address is the nest
operator's identity in RFC-0087's catalogue. Nuthatch holds no key and ships none; an operator who
configures none loses only L0. Key rotation is a new address; the old one's receipts remain checkable.

### 5.8 Verifying

`nuthatch verify <answer.json> --statement <file>` extends `src/evidence.rs` from replaying against a
node to replaying against bytes:

1. Check the receipt's own consistency (hash formats, tier against fields present, signature if any).
2. Fetch every named segment by id from a configured source (local `data/<nid>`, a mirror prefix,
   RFC-0084 peers), verify each against its id before reading it.
3. Rebuild the hot rows by re-indexing `hot.from..=hot.through` from any RPC with the nest's registry,
   check the block at `hot.through` hashes to `hot.block_hash`, and check the rebuilt rows hash to
   `hot.rows_root`. A block hash no longer canonical is reported as **reorged since the answer**, not as
   a false answer.
4. Run the statement under the named profile and compare `result.root`.
5. For L2, check the anchor through RFC-0083's verifier, and any row proofs.

Output is per check: passed, failed (with the differing value), or not run (named, with the reason).
The verifier is the same code the browser build uses (RFC-0087 §6).

## 6. Against the non-negotiables

1. **Single static binary.** L1 adds no dependency until S4 (BLAKE3: the `blake3` crate, CC0-1.0 OR
   Apache-2.0, both on `deny.toml`'s allowlist; it is not in `Cargo.lock` today, so S4's dependency
   is RFC-0082's to introduce and this RFC's to reuse). Signing reuses `k256`, already locked. L2's Merkle-Patricia proofs use alloy's
   trie crates (MIT OR Apache-2.0) or are written; Helios-class verification is RFC-0083's dependency.
2. **Footprint.** Hashing streams over rows already produced. The read set is a list the planner already
   builds. Row proofs are capped per request and assembled from receipts fetched on demand; S5 records
   peak RSS for the cap and the cap is lowered before the budget is raised.
3. **No phone-home.** The node makes no call to compute L0 or L1. L2 uses anchors RFC-0083 produced
   from sources the operator configured. The verifier fetches from sources its user names.
   RFC-0046 §1's deletion test: remove every receipt feature and a self-hoster loses nothing, because
   the default answer is unchanged.
4. **Determinism.** This RFC is the determinism rule written as a wire contract. No generated or
   probabilistic output is in any receipt or any verified path.
5. **Licence.** DuckDB (MIT) is CI-only, outside the binary. zkVMs are named only as a research question.

Out of scope respected: no TEE, no zk built, no hosted service, no token.

## 7. Order of work

Each slice ends runnable. An S0 that fails stops the RFC.

| Slice | What | Gate | Size |
|---|---|---|---|
| S0 | **The kill question: is Burrmill reproducible?** The receipt corpus (§8) run 20 times each at `target_partitions` 1, 4 and the core count, on x86_64 Linux and aarch64 macOS, computing `result.root`; and through DuckDB as the oracle. | Every admitted statement gives one `result.root` across all runs and both machines; DuckDB agrees on every admitted statement, and each disagreement is classified. **Stops the RFC** if `target_partitions = 1` is not stable on one machine. Narrows `det-1` to the stable class otherwise. | 4 days |
| S1 | L1 over sealed inputs only (statements whose `as_of` is at or below `sealed_through`), sha256 ids from today's read set, `Nuthatch-Receipt`, §5.4's refusals, `nuthatch verify` against a local directory and a mirror. No new dependency. | A receipt replayed by `nuthatch verify` on a second machine passes; one altered row, one swapped segment and one changed statement each fail by name; a `LIMIT` without total order refused before it runs; a default answer byte-identical (`a_default_answer_is_unchanged` pinned on the fixture suite). | 6 days |
| S2 | The hot part: `hot.rows_root`, `hot.block_hash`, re-derivation from RPC in the verifier. | The recorded tape (RFC-0039) replayed as the verifier's RPC reproduces `hot.rows_root`; a reorged block reported as reorged, not false. | 4 days |
| S3 | L0 behind `receipt-sign`; `receipts keygen`; signature check in `verify`. | Recovered address equals the configured one; a default build has no key flag in `--help`. | 2 days |
| S4 | BLAKE3 ids once RFC-0082's segment roots are on main. Both alg prefixes verify. | A sha256 receipt from S1 still verifies; a new one names BLAKE3 roots equal to RFC-0082's manifest. | 2 days |
| S5 | L2 by segment, then row proofs, consuming RFC-0083's anchored headers and completeness statements. | On a recorded mainnet range: an anchored, complete answer labelled L2; one row removed from a segment fails the completeness check; a forged inclusion proof fails; a range past the proof cap refused with the figure; peak RSS recorded. | 8 days after RFC-0083 S2 |
| S6 | Carriers: Arrow header, Flight SQL, MCP structured content. GraphQL is RFC-0088's. | Each carrier's receipt verifies identically to the JSON one for the same statement. | 3 days |

L3 has no slice.

## 8. Testing

- **The receipt corpus** is the SQL fixture suite plus Lodestar's panels plus RFC-0041's entity
  definitions as `SELECT`s, each tagged admitted or refused under `det-1`. It is the S0 input, the
  oracle's input in CI, and the regression suite for every slice.
- **Mutation-checked verifier.** Each check in §5.8 is mutated to pass unconditionally in a test that
  must then go red: the segment id check, the hot rows root, the block hash, the result root, the tier
  rule. A verifier check that cannot fail is the RFC-0049 §7 shape again.
- **Tier honesty.** A property test generates statements and inputs that violate one tier condition at a
  time and asserts the tier is never above what the facts support.
- **The default is unchanged.** Every existing `/sql` test runs once without the header and must be
  byte-identical to `main`.

## 9. Risks

1. **The engine is not reproducible enough.** That is why S0 is first and can stop the RFC. A `det-1`
   that admits only a narrow class is still worth shipping if it covers Lodestar's panels and point
   reads; one that admits nothing is not.
2. **A receipt will be read as more than it is.** L1 is "you could check", not "someone did", and L1
   inputs are only as true as the RPC that fed them. The tier names and the refusal reasons are the
   mitigation; docs say what each tier does not establish, beside what it does.
3. **Engine upgrades break old receipts' plan hashes.** By design: rule 7 makes `result.root` the
   verdict. Old receipts stay verifiable with the old engine version, which the release archive keeps.
4. **L2 proof cost.** Receipts per block are about 1 MB on mainnet (RFC-0065 §12); row proofs over a
   busy range are expensive to assemble. The cap and the per-segment form bound it.
5. **The oracle drifts.** DuckDB changes semantics between versions (CTE semantics moved at 1.4,
   RFC-0033). The oracle's version is pinned in CI and moved deliberately.

## 10. Alternatives

- **Sign everything, verify nothing (L0 only).** SQD-style parity, cheap, and it detects nothing.
  Kept as the floor, not the offer.
- **Return the segments instead of a receipt.** Too large, and a client that wants the segments can
  fetch them by the ids the receipt already names.
- **Put DuckDB back in the binary as the engine of record for receipts.** Two engines in the binary,
  and the RFC-0042 cost re-paid. The oracle earns the same confidence from CI.
- **Hash the result as Burrmill produced it, without canonicalisation.** Fragile under any plan change,
  and order-dependent where the statement is not.

## 11. Open questions

1. Whether `det-1` should allow `target_partitions > 1` for the classes S0 proves invariant, trading a
   larger profile for receipted statements that use more than one core.
2. Whether L1 should be on by default for `as_of`-pinned statements, which already compute the read set,
   once S1 has measured its cost.
3. Whether the row-proof cap (1,000) should follow the `/sql` byte budget instead of a row count.
4. Whether `L2-` (anchored, not proven complete) should be a tier of its own rather than a flag.
5. Whether the receipt format should be published as part of RFC-0082's Verifiable Segment Format spec
   or versioned separately.

## 12. Feature boundary and zero-impact guarantee

Everything this RFC adds to the binary is behind the cargo feature `receipts`, **off by default**. The request header, the response field, the `nuthatch verify` subcommand and their metrics exist only in that build, and even there a request that does not ask for a receipt gets today's bytes.
Without it:

- **The delightful core is untouched.** `init` writes nothing new, `dev` behaves as today, CLI help,
  config, on-disk layout and every response byte are what they would be had this RFC not been written.
- **The multitenant admin surface is untouched.** No runtime route, `mounts.toml` key, admin API field or
  admin-page element is added in any build; settings that exist are per nest, two mounts of one NID share
  one setting as they share one dataset, and a tenant label never enters what this RFC produces.
- RFC-0087 and RFC-0088 build on this feature and add nothing to a build without it.

## 13. RFC-0044 §8

Receipts are new supported surface behind the off-by-default `receipts` feature (a request header, a
response field, a CLI subcommand). If accepted, this wants its line in `docs/agent-brief/build-order-status.md`, scoped to the
slices accepted and to S0's evidence, and stating that L3 is not authorised.

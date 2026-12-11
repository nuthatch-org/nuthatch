# RFC-0088: The subgraph wedge, made verifiable - receipts on what already ports, and Amp datasets as a checked source

- Status: **Draft (2026-12-11).** Not accepted. Written 2026-12-11 (the 2026 feature freeze lifted on 2026-09-08, per the status log), in
  the same wave as RFC-0082 to RFC-0087. **This RFC does not unpark RFC-0053, RFC-0059 or RFC-0060**, adds
  no GraphQL field coverage, and makes no compatibility claim beyond the one already on record: a partial
  read surface, exact for event-shaped fields, a named refusal for the rest. Never a drop-in replacement.
- Author: Pete (cargopete)
- Date: 2026-12-11
- Depends on: RFC-0038 (subgraph parity: any subgraph's inputs reproducible as a nest), RFC-0053 (the
  GraphQL dialect, shipped S0 to S2 and parked), RFC-0044 (the port skill and port report), RFC-0043
  (lessons from Amp, its licence boundary and reading discipline), RFC-0082 (deterministic segments),
  RFC-0083 (anchoring), RFC-0085 (receipts), RFC-0052 (the mirror), RFC-0079 (Flight SQL),
  `docs/subgraph-stopgap.md` (the stopgap programme and its measured S0).
- Blocks: nothing.
- Nature: Part A is receipts on the existing GraphQL routes and changes to what `init --from-subgraph`
  and `port-emit` scaffold, behind RFC-0085's off-by-default `receipts` feature (opt-in per request, no
  new dependency); a default build's routes, scaffold and port report are unchanged. Part B is a new
  history source behind an off-by-default cargo feature, `amp`, that reuses the `flight` feature's
  dependencies; a default build is unchanged. Both parts stay outside the delightful core and the
  multitenant admin surface (§13).

## 1. Abstract

Subgraph compatibility is how people who already have a working system arrive. It is not what makes
nuthatch different, and this RFC treats it accordingly: **the wedge, not the revolution.** What it can do
is make every nest that arrives through it a nest whose answers are checkable from day one, so adoption
feeds the properties RFC-0082 to RFC-0087 build rather than routing around them.

**Part A.** The GraphQL routes that ship today (`/graphql`, `/subgraphs/id/{id}`, `/subgraphs/name/{*name}`,
`src/serve.rs:567`) compile a query to SQL (`src/graph_query.rs`) and answer from the nest. They gain
RFC-0085 receipts, carried in GraphQL's `extensions`, over the SQL they compiled. Nests scaffolded from a
subgraph (`init --from-subgraph`, `port-emit`) and the stopgap nests we operate are set up so that L1 is
available on every answered field and their sealed segments can be mirrored, without the binary
publishing anything on its own.

**Part B.** Amp (Edge & Node's Parquet-and-DataFusion data platform, read in RFC-0043) publishes datasets
over Arrow Flight. A nest can read a raw-logs dataset from an Amp endpoint as a **history source**, the
way `--history-source xatu` reads ethPandaOps' Parquet today: as untrusted bulk transport whose logs are
decoded by nuthatch's own registry, sealed into segments that must be byte-identical to the RPC path's,
and then checked against the chain by RFC-0083's anchoring. An Amp user gets the same data back with
receipts; nuthatch gets a fast backfill source it does not have to trust.

§6 lists what this RFC refuses to do, because each refusal is a positioning decision as much as an
engineering one.

## 2. What exists, read 2026-12-11 at `38a29e3b`

**The subgraph path.**

- `init --from-subgraph` (`src/subgraph_import.rs`) builds a nest from a manifest: contracts, chain, start
  blocks, ABIs pinned by CID and verified against their CIDs (RFC-0037 slice 1), inferred factory rules.
- `port-emit` and the port report (`src/port_emit.rs`, `src/port_report.rs`, RFC-0044) classify each
  entity field exact / call-derived / fixed-point / unreachable and emit views and
  `graph/schema.graphql`.
- The GraphQL dialect (RFC-0053): S0's comparison core, S1, S2 and `block.number_gte` shipped; parked
  2026-09-12. Measured: 70 of 184 fields the report calls exact are answered (38%,
  `docs/graph-compatibility-what-it-is.md`). An analytics client cannot adopt it unmodified, because
  GraphQL fails a whole query for one refused field.
- **The stopgap** (`docs/subgraph-stopgap.md`): S0's gate failed under both wordings, **0 of 21** BNB and
  Polygon deployments yielding a serving nest from a CID alone, because `port-emit` classifies fields from
  AssemblyScript source and IPFS holds only compiled WASM (`docs/subgraph-stopgap-s0.md`). BetSwirl's nest
  was built by hand, served, handed back and retired. The offer stands on demand.
- `graph_history.rs`: opt-in historical Graph reads over block-stamped facts, a read policy, not an
  indexer.

**The Amp path.**

- RFC-0043 records Amp's shape (extract via providers including batched RPC and Firehose, transform in
  DataFusion with EVM UDFs, Parquet segments, Arrow Flight / Flight SQL serving, external PostgreSQL for
  coordination), its licence (**BUSL-1.1**), and what may and may not cross into this repository:
  black-box use of the wire protocol and public docs, yes; code, at any size, no.
- `--history-source xatu` (`src/xatu/`, `docs/history-from-xatu.md`) is the precedent for a non-RPC
  history source: a `Source` wrapper, not a second indexer; a flag, not a nest setting, so the NID does not
  move and segments are shared with RPC-backfilled nests; off unless named; handoff to RPC for whatever
  the dataset does not hold.
- `arrow-flight` 59 with `flight-sql` is an optional dependency under the `flight` feature
  (`Cargo.toml:194`), with `tonic` and `prost`. RFC-0079 §16 tested its client against our own server and
  ADBC's Go driver.
- `src/chain_verify.rs` (`nuthatch audit chain`) proves sealed rows equal a block's receipts' logs under
  its roots, whatever wrote them, "an RPC or a dataset".
- No Amp client exists in this tree. An unofficial Rust Amp client exists under the nuthatch-org GitHub
  organisation [VERIFY: its licence, and whether any of it is generated from or transliterated from
  BUSL-licensed sources such as Amp's protobuf definitions; if so it may not be used].

## 3. Goals

**Part A.**

1. A GraphQL answer from a nest can carry an RFC-0085 receipt covering every SQL statement the query
   compiled to, and the receipt verifies with `nuthatch verify` and with RFC-0087's verifier.
2. A nest scaffolded from a subgraph offers L1, with no step by its author beyond the scaffold, on every
   field the port report calls exact whose emitted view meets RFC-0085's `det-1` rules. A field whose
   view does not is diagnosed, not promised: the report calls it `exact, L0 only` and names the rule, so
   the author can fix the view. The share of exact fields at L1 is measured (S2), not assumed.
3. The stopgap nests nuthatch operates publish their sealed segments to a public mirror and answer with
   receipts on request, so a developer we host can check us, and a developer who leaves takes
   verifiable data with them.
4. Nothing here changes which fields answer, or how.

**Part B.**

5. With the `amp` feature and `--history-source amp=<endpoint>/<dataset>@<version>`, a nest backfills
   finalized history from an Amp raw-logs dataset and the rest from RPC.
6. **A range sealed from Amp is byte-identical to the same range sealed from RPC** under RFC-0082's
   writer profile. Where it is not, the range is not sealed from Amp.
7. Amp-sourced ranges are checkable against the chain at the same tiers as RPC-sourced ones, and receipts
   never claim more for them.

## 4. Part A design: receipts on the graph surface

### 4.1 The carrier

A GraphQL request with `Nuthatch-Receipt: L1` (header; GraphQL clients cannot add query parameters to a
`POST` body uniformly) answers:

```json
{
  "data": { … },
  "extensions": {
    "nuthatch_receipt": {
      "v": 1,
      "compiler": "nuthatch 5.31.0 graph_query",
      "query_sha256": "…",
      "statements": [
        { "sql": "SELECT … FROM \"transfer\" WHERE …", "receipt": { …RFC-0085 receipt… } }
      ],
      "refused": [ { "path": "token.derivedETH", "reason": "unreachable: ordered mapping state" } ]
    }
  }
}
```

- `statements[].sql` is the compiled SQL **text**, so a verifier need not trust or even run our GraphQL
  compiler: it verifies each statement's receipt as an ordinary SQL receipt and then checks that `data` is
  the documented projection of those rows. A verifier that also wants to check the compilation re-runs
  `graph_query` at the version named in `compiler`, which is deterministic (no planner choices; it refuses
  rather than approximates, `src/graph_query.rs` module doc).
- `refused` mirrors the named refusals GraphQL already returns in `errors`. A refused field has no data and
  so needs no receipt; listing it in the receipt makes the receipt a complete account of the query.
- Where the surface answers `_meta { block { number hash } }`, it answers from the receipt's `at` (RFC-0085 §5.1), so a subgraph client
  that already reads `_meta` sees the block the receipt binds.
- The tier of the whole answer is the minimum tier over its statements.

GraphQL's own rule (one refused field fails the query) is untouched. A receipt is never attached to a
partial answer that GraphQL would not otherwise return.

### 4.2 What the port scaffolds

In a build with `receipts`, `init --from-subgraph` and `port-emit` change in three places, none of which
touches the NID of an existing nest; a default build scaffolds exactly what it does today (§13):

1. **Receipt-ready views.** `port-emit` checks each emitted view against RFC-0085 §5.4's `det-1` rules (no
   float aggregation, total order where it limits, no volatile functions) and records in the port report,
   per field, the tier it can answer at. A field that is exact but whose view breaks a `det-1` rule is
   reported as `exact, L0 only` with the rule named, so the author can fix the view rather than discover
   it from a refusal. This is a new column in the report; it changes no classification.
2. **A commented `[publish]` stanza** in the scaffolded `nuthatch.toml` with the mirror layout RFC-0052
   expects and a line saying what publishing does. It is commented because publishing is a network write
   to an operator's bucket, which the binary does only when the operator turns it on (non-negotiable 3).
3. **The handback package** (the one `docs/subgraph-stopgap.md` records writing for BetSwirl) gains a
   verification section: how to run `nuthatch verify` on an answer from the hosted nest, and how to seed a
   self-run nest from the published mirror by digest so the developer's own copy starts byte-identical to
   ours.

### 4.3 Stopgap nests we operate

Operator policy, not binary behaviour: every stopgap or hosted nest nuthatch runs (the out-of-scope
amendments of 2026-10-06, 2026-10-09 and 2026-10-21) publishes its sealed segments to the public mirror
and answers receipts at L1, and at L2 once RFC-0083's anchoring is configured on that cursor. Nothing in
the tree is built for this beyond Part A's carrier; the stock binary runs it, as the amendments require.

### 4.4 What this is worth, stated against the measurement

The stopgap S0 says the wedge is narrow: from a CID alone, nothing ports; with source and by hand, a few
deployments do, for their event-shaped fields. This RFC does not widen it. What it changes is what a
developer who does arrive through it gets: answers they can check, and data they can take away whole.
If the wedge stays narrow, Part A costs one carrier and three scaffold changes. Its gate (§8 S2) is
written so that it can fail on the real stopgap corpus.

## 5. Part B design: Amp datasets as a checked history source

### 5.1 The licence boundary, first

Amp is BUSL-1.1. RFC-0043 §3's discipline applies to every slice, and this RFC adds two rules:

1. **Protocol only.** Nuthatch talks to an Amp endpoint through Apache Arrow Flight SQL, an Apache-2.0
   protocol, using `arrow-flight`'s own client (Apache-2.0), sending SQL text. No Amp-specific protobuf,
   client library or generated code enters the tree unless its licence has been checked and is MIT,
   Apache-2.0 or compatible, and it contains nothing derived from BUSL sources (§2's [VERIFY]).
2. **Black-box only.** Behaviour is learned from Amp's public documentation and from observing a running
   endpoint (Flight schemas, SQL answers). Every idea taken from Amp material gets a provenance line in the
   issue that introduces it, per RFC-0043 §3.

### 5.2 The source

`--history-source amp=<flight-url>/<namespace>/<name>@<version>` (and `NUTHATCH_HISTORY_SOURCE`), built
only with `--features amp`, which enables `flight`'s dependencies and adds no other crate. It is a `Source`
wrapper beside `src/xatu/`, sharing its handoff discipline (`src/xatu/handoff.rs`):

- For each window below the cursor's finality boundary, ask the Amp endpoint for the raw logs in the
  window matching the nest's address and topic0 filters, by Flight SQL over the dataset's raw logs table,
  ordered `(block_number, log_index)`. Block timestamps likewise, where the dataset carries them.
- **Raw logs only, decoded by nuthatch.** Amp's decoded tables and its decode UDFs are never consumed:
  RFC-0043 §6 rejects query-time decoding because it re-decodes history whenever an ABI improves, against
  RFC-0001's versioned-decodings rule. Nuthatch decodes with its own registry, so decode identity is the
  nest's, not Amp's.
- **Version pinned.** Amp addresses datasets `namespace/name@version` with a pinned Arrow schema. The
  source refuses an unversioned reference and checks the schema it receives against the columns it reads,
  refusing a mismatch by name.
- **Finalized ranges only.** Amp serves revisions of immutable files and swaps the active view on a reorg
  (RFC-0043 §1). The source asks only for blocks at or below the cursor's own finality boundary; the hot
  tail always comes from RPC, so a reorg in Amp's view can never reach a sealed segment.
- **Handoff.** A window the dataset does not cover, refuses, stalls or answers with a gap in its block
  coverage goes to RPC, as Xatu's does, and the source backs off the dataset for that range.
- **Credentials.** An endpoint that wants a token takes it from the environment by variable name
  (`NUTHATCH_AMP_TOKEN`), never on the command line, the rule #3319 proposes for RPC URLs. No token is required by
  nuthatch, and the source is off unless named.
- **Identity.** As with Xatu, the history source is a flag, not a nest setting, and does not move the NID:
  where bytes came from does not change what a nest is.

### 5.3 Same bytes or no seal

The property that makes an Amp-sourced segment trustworthy is that it is **the same segment** the RPC path
would have written. RFC-0082's writer profile makes that testable as byte equality of BLAKE3 roots. Two
checks, normative:

1. **Before a range is sealed from Amp**, the logs bloom of every block in it is checked against the logs
   received (the one-sided check `chain_verify.rs` uses): a block whose bloom admits the nest's filter and
   for which Amp returned no log is fetched from RPC. This catches an empty answer where one should not be;
   it cannot count, and it is not claimed to (RFC-0049 §1).
2. **In CI and by `nuthatch audit chain`**, ranges sealed from Amp are re-sealed from RPC and compared by
   root. A difference is a defect in one of the sources, reported with the block and log, never repaired in
   place (sealed segments are immutable).

### 5.4 Receipts and tiers for Amp-sourced data

Segment provenance records the history source per sealed range (`source: "amp:<dataset>@<version>"` beside
`"rpc"` and `"xatu"`), in the manifest entry, not in the segment bytes, so it cannot break byte identity.
Receipts carry it per segment:

- **L1** is available as for any segment: the answer re-executes over named segments. What L1 does not
  say is that Amp's logs were the chain's, exactly as it does not say an RPC's were.
- **L2** requires RFC-0083's anchoring and completeness for the range, which treat Amp as one more
  untrusted transport. Until a range has them, its receipts are L1 at best and the catalogue (RFC-0087
  §5.1) says so.

That is the layering the source exists for: Amp supplies bytes quickly; nuthatch supplies determinism,
anchoring and receipts on top, and neither depends on trusting the other.

### 5.5 The other direction, noted

An Amp client speaks Flight SQL, and a nuthatch binary built with `flight` answers Flight SQL (RFC-0079
§14, §16). Whether an Amp client can read a nest unmodified is a question of catalogue calls and dialect,
untested; this RFC records it and proposes nothing.

## 6. Non-goals and refusals

Positioning decisions, recorded so the next proposal does not have to re-argue them:

- **No general ZK-SQL headline.** Verifiability here is re-execution (L1) and hash/Merkle checks against
  consensus (L2). RFC-0085 §5.6 reserves L3 and builds nothing; no document in this wave leads with zk.
- **No TEE-only trust.** No tier rests on an enclave's attestation. Out of scope by
  `docs/agent-brief/out-of-scope.md`, and an attestation key is a vendor to trust, the opposite of
  re-execution.
- **No token.** No token, staking, slashing or bonded network, for the stopgap, for Amp interop or for
  receipts. Payment is RFC-0046's x402 counter, an operator's choice, deletable.
- **No benchmark wars.** Nothing here is justified by, or produces, a speed comparison with Amp, The Graph,
  or any other indexer. Amp-sourced backfill speed is measured as an internal figure (S3) under the
  benchmark rules in `docs/agent-brief/correctness.md`, never published as a ranking.
- **No drop-in replacement claim**, anywhere, in docs, scaffolds, receipts or the site. RFC-0053's rescope
  stands.
- **No AssemblyScript**, in the indexing path or anywhere else (RFC-0038 §8).
- **No unparking.** RFC-0053's remaining slices, RFC-0059 and RFC-0060 stay parked; `graph` and `folds`
  stay off by default.
- **No Amp code, and no Amp in the default build.**
- **No CRDT sync, and not MCP or x402 alone as a strategy.** Those are carriers.

## 7. Against the non-negotiables

1. **Single static binary.** Part A adds no dependency. Part B is behind `amp`, off by default, using
   `flight`'s already-vetted crates. Part A, including §4.2's scaffold changes, is behind `receipts`,
   off by default. A default build's `--help`, `init` output (with or without `--from-subgraph`),
   port report, on-disk layout and behaviour are unchanged, with no exception (§13).
2. **Footprint.** Receipts add hashing over rows already produced. The Amp source streams windows like
   Xatu's; S3 records peak RSS on a long backfill and the source is bounded like any `Source`.
3. **No phone-home.** The binary publishes nothing unless `[publish]` is uncommented; the Amp source calls
   only the endpoint the operator named. RFC-0046 §1's deletion test: delete `amp` and a self-hoster loses
   a backfill source they never had to use.
4. **Determinism.** Raw logs decoded by nuthatch; byte identity with the RPC path as the gate; no Amp
   decode, no `eth_call` in a query, no generated or probabilistic output
   anywhere near either.
5. **Licence.** §5.1. Nothing BUSL, nothing copyleft.

## 8. Order of work

| Slice | What | Gate | Size |
|---|---|---|---|
| S0 | **Kill question for Part B: does Amp give the same bytes?** Against a reachable Amp endpoint (a public one if there is one, else `ampd dev` run locally as a black-box binary, which RFC-0043 §3 permits) [VERIFY: which is available], read 10,000 mainnet blocks of raw logs for a fixture nest's filters with `arrow-flight`'s Flight SQL client; decode with the registry; seal; compare with the RPC path. | Rows identical, and segment roots identical once RFC-0082's profile is on main. Wall clock and bytes recorded. **Stops Part B** if rows differ for a reason that is not a defect we can name and fix, or if raw logs are not offered with `(block_number, log_index)` order and coverage we can check. Part A proceeds either way. | 3 days |
| S1 | Receipts on the GraphQL routes (§4.1), after RFC-0085 S1. | For the RFC-0053 corpus's answered queries, each receipt verifies by `nuthatch verify` over its statements; a tampered `data` value detected as not the projection of verified rows; `_meta.block` equals the receipt's `at`; a query with a refused field returns GraphQL's error, no receipt. Default (no header) responses byte-identical. | 4 days |
| S2 | Port scaffold changes (§4.2): the `det-1` column in the port report, the commented `[publish]` stanza, the handback verification section. | On the stopgap S0 corpus with source added (the four that served a collection): every field the report calls `exact, L1` answers with a verifying L1 receipt; every `exact, L0 only` names its rule; the share of exact fields at L1 is recorded per nest, and an `exact, L0 only` field without a named `det-1` violation fails the slice. A default build's `init`, with and without `--from-subgraph`, and its port report byte-identical. **Can fail**: one field reported L1 that does not verify fails the slice. | 3 days |
| S3 | The Amp source behind `amp` (§5.2, §5.3 check 1), handoff to RPC, provenance per range. | A fixture-nest backfill from Amp then RPC equals an RPC-only backfill by segment root; a stalled endpoint hands off within Xatu's limits; an unversioned dataset reference refused; a schema mismatch refused by name; a default build has no `amp` flag in `--help`. | 5 days |
| S4 | Amp-sourced ranges in receipts and the catalogue; `audit chain` re-seal comparison in CI (§5.3 check 2); L2 for those ranges once RFC-0083 S2 is on main. | A receipt over an Amp-sourced range names its source; it is L1 until anchored and L2 after; a deliberately altered Amp answer (a test proxy dropping one log) is caught by the bloom check or by the CI re-seal, and named. | 3 days |

## 9. Testing

- **The default is unchanged.** Every GraphQL test runs without the receipt header and must match `main`.
- **Receipts cover the whole answer.** A property test over the RFC-0053 corpus asserts every value in
  `data` is derivable from the rows of a receipted statement.
- **Byte identity is the Amp gate.** CI's re-seal comparison runs on a recorded Amp answer (RFC-0039's tape
  generalised to Flight responses), so it runs without network.
- **Mutation.** The projection check, the bloom gap check and the version-pin refusal are each mutated in
  tests that must go red.

## 10. Risks

1. **The wedge stays narrow.** The stopgap S0 is the evidence. Part A is cheap enough to be worth it on the
   few nests that do arrive, and its S2 gate measures that rather than assumes it.
2. **Amp's surface changes.** It is a competitor's product, versioned on its schedule. The source pins a
   dataset version and refuses mismatches, and it is optional, so a break costs a fallback to RPC.
3. **Licence contamination.** The highest-consequence risk in Part B, and the cheapest to avoid: §5.1's two
   rules, the [VERIFY] on the unofficial client, and provenance lines.
4. **"Receipt" is read as "endorsed by The Graph" or "equivalent to the subgraph".** Receipts verify a
   nest's answer over its own inputs. They say nothing about what the original subgraph would have
   returned; the port report says that, field by field.

## 11. Alternatives

- **Widen GraphQL coverage first.** That was RFC-0053's programme and it was parked for want of a named
  consumer. Coverage is not the trigger; this RFC changes nothing about that.
- **Consume Amp's decoded tables.** Faster to adopt and incompatible with versioned decodings (RFC-0043 §6).
- **Ingest Amp's Parquet files directly from object storage.** Couples us to Amp's file layout, which is
  not a published contract, rather than to Flight SQL, which is.
- **Use the unofficial Rust Amp client.** Only if §2's [VERIFY] clears it, and only if it gives something
  `arrow-flight`'s client does not.

## 12. Open questions

1. Whether, in a build with `receipts`, the GraphQL surface of scaffolded nests should advertise receipts
   (still opt-in per request), once RFC-0085 S1 has measured the cost. The feature stays off by default.
2. Whether the Amp source should also be offered for non-mainnet chains Amp serves, each a chain RFC-0030's
   endpoint bar would have to clear for its RPC handoff.
3. Whether an Amp-sourced range should be published to the mirror with its source named, or only after the
   CI re-seal comparison has passed for it.
4. Whether §5.5 (Amp clients reading a nest over Flight SQL) is worth one measured S0 of its own.

## 13. Feature boundary and zero-impact guarantee

Everything this RFC adds to the binary is behind cargo features, **off by default**: `receipts` for Part A and `amp` for Part B. Part A's response extension and scaffold changes exist only in a build with `receipts`; Part B's history source, its flag and its provenance only in a build with `amp`. Neither unparks RFC-0053, RFC-0059 or RFC-0060, and neither touches the `graph` or `folds` features.
Without it:

- **The delightful core is untouched.** `init` writes nothing new, `dev` behaves as today, CLI help,
  config, on-disk layout and every response byte are what they would be had this RFC not been written.
- **The multitenant admin surface is untouched.** No runtime route, `mounts.toml` key, admin API field or
  admin-page element is added in any build; settings that exist are per nest, two mounts of one NID share
  one setting as they share one dataset, and a tenant label never enters what this RFC produces.


## 14. RFC-0044 §8

Part A adds a response extension on existing routes and changes `--from-subgraph`'s scaffold, behind
the off-by-default `receipts` feature. Part B adds
an off-by-default feature and a history source. If accepted, each wants its line in
`docs/agent-brief/build-order-status.md`, and that line should repeat that RFC-0053, RFC-0059 and RFC-0060
remain parked.

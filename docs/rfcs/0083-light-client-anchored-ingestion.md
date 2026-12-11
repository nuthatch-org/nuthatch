# RFC-0083: Light-client-anchored ingestion - RPC as untrusted transport

- Status: **Draft (2026-12-11).** Written 2026-12-11; the 2026 feature freeze lifted on 2026-09-08 (status log). Not
  accepted; new binary capability is Chief's decision and is recorded in the status log
  (`docs/agent-brief/build-order-status.md`) when made. S0 (§10) can stop this RFC.
- Author: Pete (cargopete)
- Date: 2026-12-11
- Depends on: RFC-0082 (manifests name block hashes; anchoring makes those hashes checkable),
  RFC-0049 §10 item 5 (the sampled audit, `src/sealed_audit.rs`), #3096 (`nuthatch audit chain`,
  `src/chain_verify.rs`), RFC-0021 (one cursor per chain, one failure boundary).
- Blocks: RFC-0084 §5.5 (spot-checks a peer's segment against anchored roots).
- Nature: new ingestion mode behind an off-by-default cargo feature, `anchor` (§7). New dependencies
  for BLS12-381 and SSZ, each a `deny.toml` decision (§12 item 1).

## 1. Abstract

The ingest path believes `eth_getLogs`. `src/chain_verify.rs` says so in its first paragraph, and
answers it after the fact: `nuthatch audit chain`, run by hand, re-reads sealed blocks and checks that
headers hash to their hashes, that receipts hash to the receipts root and that the rows are the
receipts' logs. Its own limit is stated there too: *"that the endpoint's chain is the canonical one is
a matter of which endpoint is asked."*

This RFC closes that limit and moves the check onto the ingest path. A cursor under `anchor` follows
Ethereum consensus as a light client does (sync-committee signatures over beacon headers, from a
checkpoint the operator chooses), takes each execution block hash from a verified beacon block, and
accepts a block's logs only once they hash to that block's receipts root. RPC becomes bulk transport
that may lie and cannot make the nest believe it. For sparse nests, which today skip blocks on the
strength of a hint, it adds a **completeness proof** built from the anchored headers' logs blooms,
so a skipped block is a proven absence rather than an assumption.

Once any byte can be checked, any source of bytes will do: a free public RPC, era1 files, a Portal
client, a peer's segments (RFC-0084). The RFC is honest that this holds for Ethereum L1 and is weaker
everywhere else, and defines the labels that say how much weaker (§5.7).

## 2. What exists, read 2026-12-11 at `38a29e3b`

- `src/chain_verify.rs` (#3096): per block, header hash, parent link, transactions root, receipts root
  and logs bloom, then row equality with the nest's decode. Two requests per block. Opt-in, by hand,
  never by `dev`, and against an endpoint the operator trusts. Its helpers (`served_header`,
  `served_body`, `op_stack`, `nonstandard_tx_chain` in `src/address_partitions.rs`) already handle the
  header and receipt encodings of the chains we index, including OP Stack deposit transactions.
- `src/sealed_audit.rs` (RFC-0049 §10 item 5): a sampled row comparison against a second endpoint.
  Reports, never repairs.
- `src/chains.rs:57`: every chain carries a `finality`, a block-depth rule. Sealing happens past it.
  Nothing distinguishes depth-based finality from consensus finality.
- `--history-source xatu` (`src/cli.rs:24`): old history from ethPandaOps' Parquet, believed as served;
  `chain_verify` is its only check.
- `alloy-consensus`, `alloy-rlp` and `alloy-primitives` are dependencies, so header RLP, receipt
  encoding and Merkle-Patricia roots are already in the tree. There is no SSZ, no BLS and no beacon API
  client.
- No era1 reader. No Portal client.

## 3. Goals

1. **An anchored cursor accepts no block it cannot tie to finalized consensus.** For Ethereum L1 every
   sealed block's hash is the `block_hash` of an execution payload in a beacon block whose root is
   attested by a sync committee the cursor has verified from its checkpoint.
2. **Every log is checked against its block.** The logs of each accepted block reach decode only after
   its receipts hash to the anchored receipts root (receipts carry logs; logs have no root of their
   own).
3. **Sparse nests prove their gaps.** A block a sparse nest skipped has an anchored header whose logs
   bloom does not match the nest's filter. That set of headers is the completeness proof (§5.4).
4. **Any source.** Public RPC, era1 files, a Portal client, a peer's segment: all are acceptable because
   none is trusted.
5. **Honest labels.** Every sealed range records the anchor level it was accepted at (§5.7), and
   nothing outside Ethereum L1 is labelled as strongly as Ethereum L1.
6. **Zero impact on the default binary** (§7).

## 4. Non-goals

- A full beacon node or execution client. We verify headers and roots; we do not execute blocks or
  verify state.
- Verifying `eth_call` or state reads. The only state a nest reads is through decode of logs and, for
  some nests, calldata and traces; state proofs (`eth_getProof`) are a later question (§12 item 4).
- Verifying traces. Traces are not committed to by any header root; a nest that reads traces is labelled
  `unanchored` for those tables, and says so.
- Proof-carrying query answers. A later RFC turns an anchored range into a receipt a client checks.
- Trusting a hosted light-client service. The checkpoint and every endpoint are the operator's choice.

## 5. Design

### 5.1 The anchor

A new module, `src/anchor/`, behind the feature, holds one `Anchor` per anchored cursor. It is a
sync-committee light client in the shape Helios and Colibri implement:

1. **Bootstrap** from a weak-subjectivity checkpoint, a beacon block root the operator supplies
   (`[anchor] checkpoint = "0x…"` in `nuthatch.toml`). Fetch `LightClientBootstrap` for it from a beacon
   API endpoint, verify the current sync committee's branch against the block's state root.
2. **Follow** with `LightClientUpdate`s per sync-committee period and `LightClientFinalityUpdate`s at
   the tip: verify the BLS aggregate signature of at least 2/3 of the committee over the attested
   header, the finality branch to the finalized header, and the next-committee branch at period
   boundaries.
3. **Expose** `finalized(): (slot, beacon_root, execution_block_hash, execution_number)` and
   `execution_hash_at(number)` for numbers at or below finalized, by walking verified beacon headers
   (or, for history, §5.5).

The anchor holds two committees and a header chain bounded by the cursor's seal window; its memory is a
few MB and is charged to the cursor's `max_rss_mb` like every other cursor structure.

**The checkpoint has no default.** `nuthatch init` writes `[anchor]` commented out with the sentence
"choose a checkpoint you trust: your own beacon node, or a block root you have checked against two
sources". A default checkpoint would be a root we chose, which is a trust we hold for the operator.
[Open question 2: whether `init --anchor` may fetch a candidate from the operator's own configured
beacon endpoint and print it for confirmation.]

**Implementation, not dependency, for the client itself.** Helios is MIT and Colibri's licence must be
checked [VERIFY]; neither is consumed whole, because both bring their own RPC layers, runtimes and
networking. We read them for the protocol and implement the light-client state machine (a few hundred
lines over SSZ types) in-tree, with BLS from `blst` (Apache-2.0) and SSZ merkleisation from a small
permissive crate or our own [VERIFY: candidates and licences].

### 5.2 The anchored block path

For each block the cursor ingests at or below the anchor's finalized height:

1. Fetch the header (any source). Accept it iff `keccak(rlp(header)) == execution_hash_at(n)`.
2. Fetch the block's receipts (`eth_getBlockReceipts`, era1, or a peer). Accept them iff their trie root
   equals the header's `receipts_root` and their logs make the header's `logs_bloom`. This is
   `chain_verify`'s check, moved: it becomes a function `verify_block(header, receipts) -> Verified`
   both paths call.
3. Decode only the logs of `Verified` receipts. A block that fails is refetched from the next source in
   the list (§5.6); a block no source can verify halts the cursor with the block named, as a decode
   failure does today. A cursor never seals an unverified block under `anchor`.

The hot tip (above finalized) is served as today, from the RPC, labelled `unanchored-tip` (§5.7).
Reorgs above finality are handled as today. Sealing already waits for finality; under `anchor`
"finality" for Ethereum L1 is the anchor's finalized height, not a depth.

**Cost.** Full nests already fetch every block's logs; the anchored path fetches every block's
receipts instead, which is more bytes. S0 measures it. Receipts are the unit of verification because
they are what the root commits to; there is no cheaper honest unit.

### 5.3 What `eth_getLogs` becomes

For a full nest, `eth_getLogs` is no longer used for finalized ranges under `anchor`: receipts carry
every log, and are verifiable. For the hot tip it stays.

### 5.4 Sparse nests and completeness proofs

A sparse nest (one that fetches only blocks a hint says contain its events) cannot today prove the
blocks it skipped held nothing for it. Under `anchor`:

- Every block in the range has an anchored header (§5.5 makes this cheap for history). That is
  required; a sparse anchored nest fetches all headers.
- For each skipped block, the header's `logs_bloom` MUST NOT match the nest's filter (any of its
  addresses, and any of its topic0s, under the bloom's three-hash rule). A bloom has no false negatives,
  so a non-matching bloom proves the block has no matching log.
- A block whose bloom matches is fetched in full (§5.2), whether or not the hint named it. False
  positives cost a fetch; they cannot cost a missed row.

The **completeness proof** for a sealed range is therefore: the anchored header chain for the range,
plus the nest filter. It is recomputable by anyone holding the headers, which era1 and RFC-0084 peers
distribute. It is recorded in the RFC-0082 segment manifest as `anchor.complete = "bloom-v1"` with the
filter's hash. [VERIFY: bloom saturation on mainnet blocks since 2023; if most blocks match a popular
topic0 such as ERC-20 `Transfer`, the proof degrades to "fetch everything" for those nests, which is
correct but not sparse. S0 measures the match rate for the fixtures.]

Colibri's approach to proving log completeness is read for whether it does better than the bloom for
high-match filters; adopting it is an S3 decision.

### 5.5 History: pre-merge and post-merge anchoring

- **Post-merge, older than the sync-committee window.** Beacon state's `historical_summaries` commit to
  every block root since Capella. The anchor proves a historical beacon block root with a branch from
  the current finalized state, then the execution hash from that block. For Bellatrix to Capella,
  `historical_roots` serves the same purpose.
- **Pre-merge.** Headers are anchored by the era1 accumulator: each era1 file's accumulator root is
  checked against the published, fixed list of pre-merge epoch accumulator roots, a constant compiled
  into the binary and identical in every client that implements EIP-4444 history. [VERIFY: the
  canonical source of that list and its licence.]
- **Sources for history.** era1 files from any mirror the operator names; a Portal history client if
  the operator runs one [VERIFY: the Portal history network's 2026 status]; RFC-0084 peers; the
  existing Xatu source, now verified block by block instead of believed. The strategy memo also names
  "The Legacy" as a history distributor [VERIFY: what it is and its access terms]; any source
  that serves era1 or receipts is usable without code specific to it.

### 5.6 Sources as a list

`[anchor] sources = ["rpc:https://…", "era1:https://…", "peer:", "rpc:https://…"]`, tried in order per
block, with a failed verification counting against the source as a hard error in `doctor` and the
metrics (`nuthatch_anchor_rejected_total{source}`). A source that serves one unverifiable block is not
dropped silently; it is named. Beacon API endpoints are a separate list, `beacon = [...]`, for the same
reason: none is trusted, and more than one makes withholding harder.

### 5.7 Anchor levels and honest finality

Each sealed segment's manifest carries `anchor.level`, one of:

| Level | Means |
|---|---|
| `l1-finalized` | Ethereum L1; header tied to a sync-committee-verified finalized beacon block; receipts verified to its root |
| `l1-history` | As above via `historical_summaries`/`historical_roots` or the era1 accumulator |
| `l2-l1-settled` | An OP Stack or Arbitrum chain; header tied to an output root or assertion that is finalized on L1 *and* past its challenge window, via §5.8 |
| `l2-l1-posted` | The same, posted to L1 but inside the challenge window |
| `root-verified` | Receipts verified to the header the source served; header not tied to consensus. Any chain without a supported anchor, and today's `audit chain` |
| `unanchored` | Nothing verified: the default build, traces, offchain data |

A query surface that reports provenance reports the lowest level among the segments it read. A level
is never inferred upward: an L2 block the derivation has not reached is `root-verified`, not
`l2-l1-posted`. A sequencer's soft confirmation is never an anchor.

### 5.8 L2s and non-EVM

- **OP Stack.** The L2 output root (or, after fault proofs, the dispute game's root claim) posted to
  L1 commits to the L2 block hash. The anchor reads the L1 contract's event logs through its own L1
  anchored path, then checks the L2 header against the output root's preimage. It requires an L1 anchor
  in the same runtime, which RFC-0021 allows as a second cursor; the L2 cursor reads the L1 cursor's
  verified rows, it does not share its failure boundary. [VERIFY: the output-root preimage fields under
  the current fault-proof contracts.]
- **Arbitrum.** Assertions on L1 commit to the L2 block hash through a send root; same shape. [VERIFY.]
- **Others** (zk rollups, other L2 families, non-EVM chains when a named user asks for one) are
  `root-verified` until an RFC adds their anchor. No chain is labelled stronger than its anchor.

## 6. Against the non-negotiables

No external services and no phone-home: the anchor talks only to beacon and execution endpoints the
operator lists, and there are none by default. Footprint: two committees and a bounded header chain per
cursor, under the ≤2 GB ceiling; receipts are fetched and dropped per block, never held per range.
Determinism: verification is a pure function of bytes; a verified block decodes exactly as an
unverified one does, so anchoring never changes a row, only whether it is accepted. Licence: in-tree
light client; `blst` is Apache-2.0; nothing from copyleft clients is ported.

## 7. Feature boundary and zero-impact guarantee

All of this is behind the cargo feature `anchor`, off by default: `src/anchor/`, the `[anchor]` table,
the `blst` and SSZ dependencies, the era1 reader, the `anchor.*` keys in segment manifests and the
`nuthatch_anchor_*` metrics. Without the feature:

- **The delightful core is untouched.** `init` writes no `[anchor]` table (it writes the commented one
  only in a build with the feature), `dev` ingests via `eth_getLogs` exactly as today, and the demo's
  time to first query is unchanged.
- **The multitenant admin surface is untouched.** No route, setting or `mounts.toml` key in the shared
  runtime; the admin page shows no anchor column. In a build with the feature, an anchored cursor is
  configured in its nest's `nuthatch.toml`, not by the runtime, so a tenant label still never touches
  anchoring.
- `chain_verify` keeps working in the default build; S1 refactors it to share `verify_block` without
  changing its output.

## 8. Risks

- **Receipts are heavy.** A full mainnet block's receipts are tens to hundreds of KB; an anchored full
  nest over a long history fetches far more than `eth_getLogs` returned. Mitigation: era1 for history,
  where receipts arrive in bulk files. S0 measures backfill events/sec.
- **Beacon API availability.** Free beacon endpoints with the light-client routes are fewer than
  execution RPCs. An anchor that cannot reach any halts sealing, not ingestion; the tip keeps serving.
- **Bloom saturation** (§5.4) may make sparse proofs expensive for popular events.
- **A security component.** BLS and SSZ verification bugs are trust bugs. The light client's state
  machine gets the spec's own test vectors and a fuzz target in `fuzz/`.

## 9. Alternatives

- **Trust one's own node.** Correct and what `audit chain` asks for; it is also the expensive thing this
  RFC exists to make optional.
- **Quorum of RPCs.** Agreement of N endpoints is not verification; N endpoints may share one upstream.
- **Depend on Helios as a crate.** Rejected in §5.1 for its weight, not its licence; revisit if it
  publishes a minimal verifier crate.

## 10. Order of work

| Slice | What | Gate | Size |
|---|---|---|---|
| S0 | Spike: anchor from a checkpoint to finalized on mainnet, verify 10,000 consecutive blocks' receipts through a free RPC, measure bytes, time, RSS and the bloom match rate for the Uniswap and USDC fixtures. Can stop the RFC. | Verification throughput at least the current backfill rate on the fixture, or a stated cost Chief accepts | one week |
| S1 | §5.1 anchor, §5.2 path, `verify_block` shared with `chain_verify`, levels `l1-finalized` and `root-verified` | Reorg property suite passes on an anchored cursor; a source serving one altered receipt is rejected and named | two weeks |
| S2 | §5.5 history: `historical_summaries`, era1 reader and accumulator, `l1-history` | Anchored backfill of the fixture from era1 alone, no RPC | two weeks |
| S3 | §5.4 completeness proofs for sparse nests | A planted omitted log in a hint is caught by the bloom check | one week |
| S4 | §5.8 OP Stack, then Arbitrum | One L2 fixture labelled `l2-l1-settled` end to end | two weeks each |

## 11. What an operator sees

```toml
# nuthatch.toml, in a build with --features anchor
[anchor]
checkpoint = "0x…"              # a beacon block root you trust
beacon     = ["https://…", "https://…"]
sources    = ["era1:https://…", "rpc:https://…"]
```

`nuthatch doctor` reports the anchor's finalized slot, its lag behind the beacon endpoints' heads, and
per source the blocks served and rejected. `/health` adds `anchor_level` per cursor.

## 12. Open questions

1. `blst` and an SSZ crate as new dependencies: Chief's decision under `deny.toml`.
2. Whether `init` may help choose a checkpoint without supplying one (§5.1).
3. Whether a cursor whose anchor falls behind should keep sealing at `root-verified` and say so, or
   stop sealing. Proposed: stop, since a segment's level is immutable once sealed.
4. Whether state proofs (`eth_getProof`) for the few nests that read state are in scope later.
5. Calldata-decoding nests: transactions verify against `transactions_root` the same way; whether S1
   includes them or S2.

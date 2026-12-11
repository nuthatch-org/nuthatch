# RFC-0087: Verifiable answers for agents, and verify-in-place nests - priced by what is read, checked where it lands

- Status: **Draft (2026-12-11).** Not accepted. Written 2026-12-11 (the 2026 feature freeze lifted on 2026-09-08, per the status log), in
  the same wave as RFC-0082 to RFC-0086. Two halves that share one object, the receipt of RFC-0085:
  the first sells an answer with a receipt to an agent, the second checks that receipt in a browser,
  a wallet or an auditor's laptop without trusting the server that gave it.
- Author: Pete (cargopete)
- Date: 2026-12-11
- Depends on: RFC-0085 (receipts and tiers), RFC-0016 (the semantic layer and the agent-grade MCP),
  RFC-0046 (x402 at the counter, implemented behind `counter`), RFC-0048 (one pricing unit: source bytes
  read; quotes that hold nothing), RFC-0065 (the nest in a tab, S5's Helios-verified head), RFC-0075
  (the whole nest in a tab), RFC-0077 and RFC-0081 (the embeddable engine, its host package and
  `verify`), RFC-0082 (BLAKE3 segment roots), RFC-0083 (anchored headers and completeness), RFC-0084
  (segment exchange between nests, for the per-segment price).
- Blocks: nothing.
- Nature: Part A adds to the MCP and catalogue surfaces behind RFC-0085's off-by-default `receipts`
  feature (no new dependency), and to the `counter` feature (off by default) only where both are
  built; a default build is unchanged. Part B is an engine-side artefact outside the binary, opt-in as
  RFC-0077 §1a requires; the binary is unchanged by it. Outside the delightful core and the multitenant
  admin surface.

## 1. Abstract

Agents already query nests through the MCP server compiled into the binary (`src/mcp.rs`: `schema`,
`tables`, `table`, `sql`, `at`, `explain`, `entity`, `diff` and the compliance tools), read what the data
means from `semantic.toml` (`src/semantic.rs`), and can pay an operator per question through the x402
counter (`src/counter.rs`, `src/x402.rs`), which verifies an authorisation locally, quotes from the plan
(RFC-0048) and settles out of process (`src/settle.rs`). What an agent cannot do is ask **how far the
answer it is paying for can be checked**, pay for a stronger answer, and check it.

**Part A** makes the receipt tier a first-class part of what an agent asks for and what an operator
offers: a machine-readable catalogue of a nest's tables, meanings, tiers and prices; MCP tools that
take a minimum tier and return the receipt; and x402 price tags that differ by tier and are denominated
in RFC-0048's unit. It is a counter an operator runs, not a marketplace anyone runs: there is no
registry, no fee, no account and no intermediary of ours.

**Part B** puts the verifier where the answer lands. A browser tab, a wallet or an auditor's script loads
a read-path Burrmill compiled to wasm, fetches only the byte ranges of the sealed segments a statement
needs, verifies each range against the segment's BLAKE3 root as it arrives, rebuilds the hot rows from
its own RPC under a light-client head, re-runs the statement and compares it with the receipt. The tab
trusts the chain's consensus and the hash functions; it does not trust the server that answered.

## 2. What exists, read 2026-12-11 at `38a29e3b`

**For agents.**

- MCP tools (`src/mcp.rs` around line 1041) map onto the HTTP routes; RFC-0025's `GET /shape` filters
  them per nest. `nuthatch mcp --authoring` (`src/mcp/authoring.rs`) and the wallet tools of RFC-0063
  (`src/mcp/wallet.rs`) follow the same pattern: the bridge reads routes, adds arithmetic, and puts
  nothing into the data path.
- `semantic.toml` is the author's statement of meaning, generated at `init` with derived footguns. It is
  in the package NID and outside the data identity (`src/blob.rs`'s cosmetic-file list), so editing it
  never re-indexes.
- The counter (`counter` feature, a per-mount option, `src/serve.rs:372`): an unpaid request gets a `402`
  whose body carries a quote of what the answer would read (`planned.quote(counter)`,
  `src/serve.rs:5008`); `quote_id` rides in x402's seller-controlled `extra` (`src/x402.rs:85`); a paid
  retry is pinned to its quote and revalidated, and a stale quote is refused (RFC-0048).
- `Nuthatch-Cost` reports what one request read (`src/cost.rs`, RFC-0073 FR4). It is a report, not a
  price.

**For verification in place.**

- `burrmill-wasm` answers a mirrored nest's authored views in a tab, hash-checked (RFC-0065).
  `nuthatch-events.wasm` runs ingest, the hot store, reorgs and entities in a tab (RFC-0075, RFC-0077).
- `embed/src/mirror.rs` hydrates sealed history from a mirror and checks each segment against its content
  address before naming it. Today that address is sha256 over the whole file, so a segment can be
  checked only once all of it has arrived.
- `embed/src/verified.rs` holds sealing to a finalized block the host verified (Helios in a browser) and
  links every header to it; `embed/src/complete.rs` is RFC-0081 S4's receipts-root completeness check.
- `embed/hosts/package/verify.js` is RFC-0081 S3's `verify`: it re-opens a hosted nest by NID, runs the
  same statement, and compares columns as text. It establishes agreement with the visitor's RPC, not
  proof, and RFC-0081 §7 risk 2 says so.
- RFC-0081 S0 measured that **row-group reads are not selective** on Lodestar's published segments:
  segments are ordered by block, so an address filter touches most row groups. The hybrid open was
  narrowed to whole segments of named tables.
- The event build's size gate is 5,500,000 bytes brotli, with 232,752 bytes of headroom recorded in
  RFC-0081 §2 before RFC-0080's client and RFC-0081's later slices spent some.

## 3. Goals

**Part A.**

1. An agent can discover, from one MCP resource or one HTTP document, what a nest holds, what each column
   means, which receipt tiers each surface offers, and what each tier costs, without trying queries.
2. An agent can ask any query tool for a minimum tier (`>=L1`, `>=L2`) and gets either the answer with a
   receipt at or above it, or a refusal that names the tier available and why.
3. An operator can price tiers differently, in RFC-0048's unit (source bytes read) for answers and per
   segment for raw segment fetches, and a paying agent receives exactly the tier it paid for or pays
   nothing.
4. RFC-0046 §1's deletion test holds: with `counter` absent, every surface works unpriced; with it present
   and unconfigured, likewise.

**Part B.**

5. A tab given an answer and its L1 receipt over sealed inputs can verify it with **no request to the
   answering server**: segments from any mirror or peer, verified range by range against BLAKE3 roots.
6. With an L2 receipt and a Helios-verified head (or RFC-0083's accumulators for old history), the tab
   verifies the inputs are in Ethereum's finalized chain and, where the receipt carries completeness,
   that none is missing.
7. Bytes fetched for a verification are a measured, reported figure, and a verification whose fetch
   plan exceeds a host-set ceiling is refused before it starts, with the figure.

## 4. Non-goals

- **A marketplace.** No listing service, no discovery network, no ranking, no fee, no escrow, no
  dispute process. An agent finds an operator the way a person finds a website. Discovery between nests
  is RFC-0084's and is not extended here.
- **A token, staking, slashing or any bonded economics.** Out of scope. A false paid answer is answered
  as RFC-0046 §5.3 answers a failed payment: it is attributable (an L0 receipt is signed) and bounded to
  one query's price.
- **Billing, accounts, API keys or metering beyond the counter.** The counter verifies an authorisation
  per request and records it; nothing aggregates a customer's usage in the node.
- **Pricing open `/sql`.** RFC-0048 does not meter open SQL and neither does this. Prices attach to
  bounded surfaces (RFC-0034) and to segment fetches.
- **A hosted verifier.** Part B runs in the user's tab or process. Nothing calls us.
- **Changing the binary for Part B.** The engine and host package are separate artefacts.
- **MCP or x402 as the point.** Either alone is table stakes; the point is the receipt they carry.

## 5. Part A: the counter, made tier-aware

### 5.1 The catalogue

`GET /<route>/catalogue` and the MCP resource `nuthatch://<route>/catalogue` serve one JSON document,
assembled at request time from what already exists:

```json
{
  "v": 1,
  "nid": "…", "chain": "ethereum", "sealed_through": 24100380,
  "operator": { "receipt_key": "0x…" },
  "tables": [ { "name": "transfer", "description": "…", "columns": [ … ], "footguns": [ … ] } ],
  "surfaces": [
    { "kind": "sql", "tiers": ["L1", "L2-"], "price": null },
    { "kind": "query", "name": "holder_balance", "params": { "holder": "address" },
      "tiers": ["L1", "L2"], "price": { "L1": { "per_mib_read": "1000" }, "L2": { "per_mib_read": "1000", "per_row_proof": "50" } },
      "asset": "USDC", "network": "eip155:8453", "pay_to": "0x…" }
  ],
  "segments": { "price": { "per_segment": "2000" }, "tiers": ["L1"] }
}
```

- `tables` comes from `semantic.toml` and the schema, exactly as the MCP `schema` tool serves them.
- `tiers` per surface is what RFC-0085 §5.2 can achieve for that surface's statement class under the
  node's configuration: `L2` only where RFC-0083 anchoring is on, `L0` only where a key is configured.
  It is computed, never authored.
- `price` comes from the mount's counter configuration. **Prices never go in `semantic.toml`.** That file
  is the author's and is in the package NID; a price is the operator's choice, and two mounts of one NID
  may price differently, as RFC-0034 phase 1 keeps a surface in mount config so tenants share a dataset.
- `operator.receipt_key` is the address RFC-0085 §5.7's L0 signature recovers to, so an agent can pin
  which operator it is paying.

Without `counter`, every `price` is `null` and `pay_to` is absent; the document is otherwise the same.

### 5.2 Units

Two things are sold, in two units, and they are not mixed:

- **Answers**, in **source bytes read**, RFC-0048's one unit (cold scan bytes per physical scan operator,
  without dedup, plus hot scan bytes), quoted from the plan before execution and enforced as a byte-scan
  cap at execution. A tier adds to it: L1 and L0 add nothing (the receipt costs hashing already done); L2
  adds `per_row_proof` for row-level proofs, counted from the answer's rows up to RFC-0085's proof cap,
  and nothing for L2 by segment, whose anchors are assembled once per segment and reused.
- **Segments**, per segment fetched in full or per MiB of verified range fetched, for an agent or peer that
  wants the sealed data itself. This is the price RFC-0084 attaches to its segment exchange; this RFC
  only lists it in the catalogue and in the `402`. Sealed, non-provisional segments only; hot data is
  never sold as data, because it can still be reorged.

"Segments touched" is deliberately **not** an answer unit. RFC-0048 §3 records why: a self-join reads a
segment twice, so a set of segments is not an upper bound on work, and a price on it is either a loss or
a lie.

### 5.3 Negotiating the tier

Every MCP query tool (`sql`, `at`, `entity`, `table`, the declared-query tools) gains an optional
`receipt` argument (`"L1"`, `">=L2"`, `"any"`), mapped to RFC-0085's `Nuthatch-Receipt` header. The tool
result carries the rows and, in its structured content, `receipt`.

With the counter on, an unpaid request returns x402's challenge, and its `accepts` array carries **one
price tag per tier the agent's request admits**, best first:

```json
"accepts": [
  { "scheme": "exact", "network": "eip155:8453", "asset": "0x…USDC", "payTo": "0x…",
    "maxAmountRequired": "4200", "extra": { "quote_id": "q…", "tier": "L2" } },
  { "scheme": "exact", "network": "eip155:8453", "asset": "0x…USDC", "payTo": "0x…",
    "maxAmountRequired": "3000", "extra": { "quote_id": "q…", "tier": "L1" } }
]
```

The agent chooses by paying one. `tier` rides in `extra` beside `quote_id`, which x402 leaves to the
seller and which the counter already carries back without the client knowing anything about nuthatch
(`src/x402.rs:85`). The quote pins the tier as it pins the read boundary: at execution the counter
revalidates both and **refuses, unserved and uncharged, if the paid tier cannot be produced** (an anchor
became unavailable, a segment turned out provisional). The node never serves a lower tier than paid
for, and never accepts a payment for a tier §5.1 did not list.

Over MCP's stdio bridge, a challenge comes back as a tool error whose structured content is the `402`
body; an agent with a wallet retries the same tool with a `payment` argument holding the base64
authorisation, which the bridge forwards as `Payment-Signature`. The bridge holds no key and signs
nothing.

### 5.4 What an agent can rely on

- **The receipt is part of the purchase.** A paid answer without the receipt it was priced with is a
  served answer the payer can prove was short, by the signed authorisation and the `402` it answered.
- **A failed verification is attributable, not refundable.** x402 `exact` has no refund, and the node
  holds no escrow. With an L0 signature the payer holds the operator's signed claim beside proof that
  it is false; that is a reputation fact, the same trade RFC-0046 §5.3 states plainly for payments.
- **Prices hold nothing.** A quote is a statement about the current boundary, never a reservation
  (RFC-0048).
- **No fisherman.** RFC-0048 §4 already observes that sealed, content-addressed segments let a client
  recompute a quoted byte bound, which is The Graph's fisherman game without the bonds, and says not to
  build slashing to get it. Receipts extend the same primitive from the price to the answer; this RFC
  builds no bonds, challenges or slashing either.

## 6. Part B: verify in place

### 6.1 The artefact

`nuthatch-verify.wasm` and its host functions in `nuthatch-engine.js` (RFC-0081 §3.3's host package),
built from `embed/` with a `verify` feature: Burrmill's read path under RFC-0085's `det-1` profile, a
BLAKE3 range verifier, the receipt checker, and the header-linking already in `embed/src/verified.rs`.
No ingest, no circuit, no OPFS writer. It is a separate module from the event build, so it neither
spends the event build's headroom nor waits on it, and its own size gate is set from S0's figure. A tab
that already runs the event engine for the hot part uses both.

```js
const v = await Verifier.open({ module, sources: [mirrorUrl, peerUrl], rpc, head: helios })
const report = await v.check(answer, statement, { maxBytes: 64 << 20 })
// report.tier, report.checks[{name, status, detail}], report.bytes_fetched
```

`verify.js`'s answer-comparison helpers are reused for the final comparison; what changes is what the
comparison is against: inputs proven by hash and, at L2, by consensus, rather than whatever the visitor's
RPC said.

### 6.2 Fetching only what the plan reads, verified as it arrives

The tab plans the statement against each segment's Parquet footer, then fetches the column chunks and
row groups the plan admits, by HTTP range, from any source. Each range is verified against the
segment's BLAKE3 root using the segment's **outboard** (the hash tree stored beside the segment, as
RFC-0082 and RFC-0084 publish it, at their chunk-group size) before Burrmill reads a byte of it. A range
that fails verification is discarded and fetched from the next source; a segment whose every source
fails is reported by id. This is what sha256-over-the-file cannot do: a whole-file hash verifies nothing
until the whole file is in hand, which is why RFC-0077 S4 hydrates whole segments.

RFC-0081 S0's finding binds this: block-ordered segments make row groups unselective for address
predicates. Two consequences, stated rather than worked around:

- Column projection still saves bytes on every statement (a statement over three of twelve columns reads
  three column chunks per row group), and block-range predicates are selective, so `at_block`,
  windowed panels and point reads by `(block, log_index)` gain the most.
- A statement filtering by address over long history may need most row groups of the column it filters.
  The fetch plan says so before fetching, and `maxBytes` refuses it with the figure. Reordering sealed
  segments to make address predicates selective changes sealed bytes and is not proposed (RFC-0081 §7
  risk 1); a per-dataset sorted copy would be an RFC of its own.

### 6.3 The hot part and the head

For a receipt with a non-empty `hot` section, the tab re-indexes `hot.from..=hot.through` with the event
engine against the visitor's RPC under the Helios-verified head (RFC-0065 S5, `embed/src/verified.rs`),
checks `hot.block_hash` and `hot.rows_root`, and binds the rebuilt rows into the statement. A tail longer
than the host's ceiling is refused by name, as RFC-0081 §3.5 refuses a header count.

For L2, the tab checks `anchor` with the same verified head for recent blocks. Header provenance through
Helios reaches about 27 hours back (EIP-2935's 8,191 hashes, RFC-0065 §6); older anchors need RFC-0083's
accumulator path, and until the verifier carries it, an old-history L2 receipt is checked as L1 plus
"anchor not checkable here", never silently as L2. Colibri.Stateless-style proofs, if RFC-0083 adopts
them, plug in at the same point [VERIFY: Colibri's licence before any code is taken; a copyleft licence
excludes it under non-negotiable 5].

### 6.4 What the report says

Per check: passed, failed (with the value), or not run (named, with why). Always: which tier was
verified (which can be lower than the receipt claims, never higher), which sources served which bytes,
how many bytes, which head the hot part ran under, and which RPC served it. The page says "verified at
L1 against sealed data from <sources>", not "verified".

### 6.5 Who embeds it

- **Wallets** show a balance with "checked at L2 against block N" beside it, from a server's answer.
- **Auditors** run the Node host over an evidence bundle (`src/evidence.rs`) with its receipt, offline
  except for segment fetches from a mirror they choose.
- **Agents** that cannot run a nest verify a sample of paid answers, which turns L0 attribution into
  detection at the agent's chosen rate.

## 7. Against the non-negotiables

1. **Single static binary.** Part A adds no dependency (catalogue and tool arguments over existing
   modules; tier price tags inside `counter`). Part B is outside the binary; RFC-0077's gates (the
   binary's `Cargo.lock`, `cargo tree`, `--help`, `init` output and suite unchanged) hold in every slice.
2. **Footprint.** The catalogue is assembled per request from data in memory. In the tab, RFC-0077's
   ceilings bind; `maxBytes` bounds fetches.
3. **No phone-home.** The node calls nothing new. The verifier fetches only from sources and an RPC its
   embedder names. **RFC-0046 §1's deletion test**: delete `counter` and the catalogue still lists tiers
   with `price: null`; nothing requires payment, and no price is unconditional.
4. **Determinism.** The verifier is RFC-0085's re-execution; its verdicts are equality checks. No generated or
   probabilistic output is in any path; the agent is a client.
5. **Licence.** BLAKE3 (CC0-1.0 OR Apache-2.0), Helios (MIT, as RFC-0065 uses it). Colibri subject to the
   check in §6.3.

Out of scope respected: no token, no staking, no decentralised network, no hosted service, no billing or
accounts, no zk, no TEE.

## 8. Order of work

| Slice | What | Gate | Size |
|---|---|---|---|
| S0 | **Kill question for Part B: what does verified partial fetch save?** A Node spike: BLAKE3 outboards for Lodestar's published segments at RFC-0082's chunk-group size; for the receipt corpus's statements, bytes fetched with column projection plus row-group pruning plus range verification, against whole-segment fetch; outboard bytes as a share of segment bytes; verifier module size brotli. | Recorded per statement. **Stops Part B** if the median statement fetches more than 50% of the bytes a whole-segment hydrate would, or if outboards exceed 2% of segment bytes at the chosen chunk size. Part A proceeds either way. | 3 days |
| S1 | The catalogue (§5.1) and the MCP `receipt` argument (§5.3 without payment), after RFC-0085 S1. | Catalogue equals `semantic.toml` and the schema for every fixture nest; tiers listed equal the tiers RFC-0085 actually produces for each surface (a test that asks for each listed tier and gets it); `price: null` in a build without `counter`. | 4 days |
| S2 | Tier-aware price tags in `counter`: one `accepts` entry per admitted tier, `tier` in `extra`, revalidation of the paid tier, refusal unserved and uncharged. | A payment for L2 when anchoring fails mid-quote is refused and recorded as unserved; a payment for an unlisted tier refused; a default build's deletion test (#1217) green; settle (S3 of RFC-0046) records the tier. | 4 days |
| S3 | `nuthatch-verify.wasm`, L1 over sealed inputs, in a tab and in Node: range fetch, range verification, re-execution, report. | The corpus's admitted statements verified in Chromium and Node from a local mirror with the server offline; one flipped byte in a served range rejected and refetched from a second source; a statement over `maxBytes` refused before fetching, with the figure. | 6 days, after RFC-0082's outboards |
| S4 | The hot part and L2 anchors in the tab, recent history via Helios. | On RFC-0075's recording under S5's verified head: hot rows rebuilt and matched; a forged `hot.rows_root` and a forged anchor each fail by name; an old-history L2 receipt reported as L1 plus "anchor not checkable here". | 5 days, after RFC-0085 S5 |
| S5 | Old-history anchors through RFC-0083's accumulators; completeness checks in the verifier; Firefox and the Node host in CI. | An anchored, complete receipt over a 2023 range verified in the tab; one omitted log found. | 5 days, after RFC-0083 |

## 9. Testing

- **Tier honesty end to end.** For every tier a catalogue lists, a test buys it (with a test signer from
  an independent EIP-712 implementation, as RFC-0046 S1 tests) and verifies the receipt with Part B's
  verifier. A listed tier the verifier cannot confirm fails the build.
- **Verifier mutations.** The range check, the root comparison, the hot rows check and the anchor check
  each mutated to pass; each must go red, in Node, in CI.
- **No server in the loop.** S3's gate runs with the answering server's port closed.
- **Privacy.** The fetch log of every test is inspected: no request carries a value from the statement's
  private filters to a mirror (RFC-0081 §3.1's rule, extended to range requests).

## 10. Risks

1. **Agents over-trust the label.** "L2" will be read as "true". The catalogue and the report say what
   each tier does not establish; docs lead with it.
2. **Partial fetch saves less than hoped**, per RFC-0081 S0. That is S0's question, and Part A does not
   depend on the answer.
3. **Range requests leak the query's shape** to a mirror: which row groups were read reveals a block
   range. Address values never leave (§9), but a block range can be revealing; the report names the
   sources so an embedder can choose its own mirror.
4. **Price tags multiply 402 bodies.** Bounded by the tier count, at most four.
5. **x402 wire drift.** The `accepts` format follows what The Graph's gateway served on 2026-08-18
   (RFC-0046 §5.4); a change there is a change here.

## 11. Alternatives

- **One price per answer, tier included.** Simpler, and it forces every buyer to pay for L2's proofs or
  every seller to give them away.
- **Prices in `semantic.toml`.** Moves the package NID on every price change and makes two operators of one
  nest share a price. Rejected (§5.1).
- **Verify by asking a second operator.** That is `evidence::verify` today: useful, and it measures
  agreement, not truth. Part B replaces agreement with proof where the tier allows.
- **Ship the verifier inside the event build.** Spends the event build's last headroom and couples two
  release decisions. Rejected for a separate module.

## 12. Open questions

1. Whether the catalogue should also be served unauthenticated at the runtime root, listing every mount,
   or only per route (a tenant's mounts are not each other's business, RFC-0073 FR8).
2. Whether `per_row_proof` should instead be `per_block_proved`, since receipts are fetched per block and
   several rows in one block share a proof's cost.
3. Whether the verifier module is published as an asset only or also on npm (RFC-0081 §9 question 1,
   still open).
4. Whether an agent's verification of a sample should be reportable back to the operator, and how
   without an identity (probably not at all).

## 13. Feature boundary and zero-impact guarantee

Everything this RFC adds to the binary is behind the cargo feature `receipts`, **off by default**. Part A's route, MCP resource and tool argument exist only in a build with `receipts`, and its pricing only where `counter` is built too; Part B is outside the binary altogether.
Without it:

- **The delightful core is untouched.** `init` writes nothing new, `dev` behaves as today, CLI help,
  config, on-disk layout and every response byte are what they would be had this RFC not been written.
- **The multitenant admin surface is untouched.** No runtime route, `mounts.toml` key, admin API field or
  admin-page element is added in any build; settings that exist are per nest, two mounts of one NID share
  one setting as they share one dataset, and a tenant label never enters what this RFC produces.
- Building `receipts` without `counter` gives receipts with no price; the RFC-0046 §1 deletion test holds.

## 14. RFC-0044 §8

Part A adds supported surface behind the off-by-default `receipts` feature (a route, an MCP resource, a
tool argument) and to the `counter` feature. Part B is supported surface outside it, of the kind RFC-0077 §10 and RFC-0081 §10
recorded lines for. If accepted, each wants its line in `docs/agent-brief/build-order-status.md`.

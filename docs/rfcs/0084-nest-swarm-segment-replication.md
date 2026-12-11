# RFC-0084: Nest swarm - index once, verify everywhere

- Status: **Draft (2026-12-11), needs a scope decision before anything else.** Written 2026-12-11; the 2026 feature freeze lifted on 2026-09-08 (status log). `docs/agent-brief/out-of-scope.md` lists "token, staking,
  decentralized network features" as out of scope. This RFC proposes peer-to-peer replication between
  self-hosted nests with **no token, no staking and no network of record** (§4), and argues in §7 that
  it is a transport between operators rather than a decentralized network. Whether that reading holds is
  Chief's call, recorded in the status log, before S0. If it does not, this RFC is parked as written.
- Author: Pete (cargopete)
- Date: 2026-12-11
- Depends on: RFC-0082 (VSF-1 segments, BLAKE3 roots, nest manifests), RFC-0083 (anchor levels, the
  checks a fetched segment is held to), RFC-0046 (x402 at the counter, `src/x402.rs`, the deletion test),
  RFC-0019 (the nest registry), RFC-0012 (NIDs).
- Blocks: nothing.
- Nature: new networking capability behind an off-by-default cargo feature, `swarm` (§8). New
  dependencies (`iroh`, `iroh-blobs`, `iroh-gossip`), each a `deny.toml` decision (§12 item 1).

## 1. Abstract

Two operators who index the same nest today index it twice. Under RFC-0082 they would write the same
bytes twice; under RFC-0083 they could each check those bytes against Ethereum consensus without
trusting the other. Once both hold, the second operator need not fetch from RPC what the first has
sealed: it fetches the segments from a peer and, by default, re-derives every block from receipts
checked against anchored roots before treating them as sealed, which is no less trustworthy than
indexing and saves the RPC fetch.

This RFC lets nests announce what they have sealed, as signed `(nest manifest root → segment roots,
block-hash ranges, anchor level)` records over a gossip topic per NID, and fetch segments from each
other with BLAKE3-verified streaming, so a reader can take a Parquet footer and one row group from one
peer and the next row group from another, each piece verified before it is parsed. A fetched segment is
admitted as sealed only after every block is checked against the chain, independent of the peer (§5.5);
a sampled check is an explicit opt-in whose segments stay provisional. Only sealed, finalized data is ever
shared. An operator may charge per segment through the x402 counter that already exists, and pays
nothing to anyone by default. The same machinery distributes pre-merge and post-merge raw history that
EIP-4444 lets execution clients drop.

## 2. What exists, read 2026-12-11 at `38a29e3b`

- Sealed segments are content-addressed by SHA-256 (`seal/src/lib.rs:29`), immutable, and shared
  between mounts of one NID on one machine (RFC-0032). Followers fetch them from a writer over HTTP and
  name them by hash (`src/seal.rs:549`, `follower_may_name`); that is replication between processes one
  operator runs.
- RFC-0080's federation joins against a remote nest an operator names. It moves answers, not segments.
- The registry (RFC-0019, `src/registry.rs`, `src/publish.rs`) publishes a nest's definition to S3 or a
  directory. It is a place, not a peer.
- `src/x402.rs` (RFC-0046 S1) verifies an x402 `exact` authorisation locally, with no facilitator and no
  RPC. The `counter` feature (`Cargo.toml:221`) gates it and is off by default; #1217 enforces the
  deletion test.
- `src/cid.rs` verifies IPFS content locally rather than trusting gateways. The same stance applies
  here: a peer is a gateway that may lie.
- No peer-to-peer dependency is in the tree. RFC-0082 adds `blake3`; RFC-0083 adds the checks.
- No Graphcast integration exists. Graphcast is Waku-based and tied to The Graph's indexer identities;
  §11 says why it is not the transport.

## 3. Goals

1. **A second operator of a nest backfills from peers.** With the feature on and one peer holding the
   nest's sealed history, a new node reaches the peer's sealed height without fetching a block body
   from RPC, then follows the tip itself.
2. **No peer is trusted.** Every byte is verified against a BLAKE3 root before use; every segment is
   admitted only after §5.5's checks, which are independent of who served it. By default a segment is
   admitted only after every block in it has been re-derived and checked against anchored roots; a
   segment checked on a sample is provisional and is never treated as sealed (§5.5).
3. **Sealed only.** Nothing above a cursor's sealed height, and nothing from the hot store, is ever
   announced or served.
4. **Free by default, priceable by choice.** Serving is free unless the operator configures the x402
   counter; fetching never pays unless the operator configures a payer and a ceiling.
5. **Abuse-bounded.** A Sybil flood of announcements or junk segments costs the victim bounded memory,
   bandwidth and CPU, and cannot cause a wrong row (§5.6).
6. **Zero impact on the default binary** (§8).

## 4. Non-goals

- A token, staking, slashing, reputation markets, or any on-chain registry of peers. None, ever, under
  this RFC (out-of-scope.md).
- A network of record. There is no global swarm nuthatch runs or bootstraps; there are no bootstrap
  peers compiled into the binary. Peers are found through the operator's own configuration (§5.2).
- Sharing hot or unfinalised data, query results, or anything not in a VSF-1 segment.
- A hosted relay or discovery service run by nuthatch.
- Being a Graph Horizon data service (deferred in out-of-scope.md).

## 5. Design

### 5.1 Identity

A node under `swarm` has an Ed25519 key, generated on first use into the nest's data directory
(`swarm.key`, mode 0600) and used as its iroh node id. It identifies a machine to its peers and
nothing else: it is not an account, carries no name and is never sent anywhere the operator has not
configured. Deleting the file gives the node a new identity.

### 5.2 Discovery and announcement

- **Topic.** One iroh-gossip topic per NID: `BLAKE3("nuthatch/swarm/v1/" || nid)`. A node joins the
  topics of the nests it mounts with `swarm.share` or `swarm.fetch` on, and no others.
- **Bootstrap.** `swarm.peers = ["<node-id>@<addr>", ...]` in `nuthatch.toml`, chosen by the operator.
  None by default. iroh's public relay and discovery servers are **off**; an operator who wants NAT
  traversal names a relay they run or trust. [VERIFY: the iroh version's switches for disabling n0's
  default relays and DNS discovery, and that none is contacted when disabled.]
- **Announcement.** A signed record, at most once per new seal and at most once per 10 minutes per
  topic otherwise:

```json
{ "v": 1, "nid": "…", "node": "<node-id>",
  "nest_manifest_root": "<blake3>", "tables": { "transfers": { "from": 0, "to": 19099999,
  "to_hash": "0x…" } }, "anchor_level": "l1-finalized", "price": null, "ts": 1765400000 }
```

  It names the nest manifest root (RFC-0082 §5.1), never individual segments, so its size is constant.
  A peer that wants segments fetches the nest manifest itself as a blob by that root.
- **What is announced** is exactly the sealed nest manifest. A node never announces a range above its
  sealed height, and the announcement is built from `manifest.json`, which only the sealer writes.

### 5.3 Fetching

Segments and nest manifests are iroh-blobs, addressed by BLAKE3 root. Verified streaming means each
1 KiB chunk (verified in iroh-blobs' chunk groups [VERIFY: group size]) is checked against the root
before it is passed on, so a peer that serves a wrong byte is caught at that byte.

- **Range fetch.** A reader that wants a segment for a query, not a full backfill, fetches the Parquet
  footer (the file's last bytes) first, then the byte ranges of the row groups its predicate needs, as
  Burrmill's pruning already decides. Each range verifies independently.
- **Multi-source and resumable.** Ranges are spread across the peers that announced the root; a
  stalled or lying peer's ranges are reassigned. A partial download resumes from verified chunks.
- **Landing.** A fetched segment is a candidate and is held in the candidate area, outside the sealed
  set, until §5.5 decides. Only a segment admitted with `verified = "full"` is written under its SHA-256
  name (`segment_path`), after the SHA-256 is also checked against the nest manifest; from then on it is
  indistinguishable from a segment the node sealed, except for `origin = "<node-id>"` in its manifest
  entry. A segment that passed only the sampled check (opt-in, §5.5) is stored separately as
  **provisional**: never written under `segment_path`, never listed in the node's own `manifest.json`,
  never announced or served to peers, and replaced when the node re-derives that range itself.

### 5.4 Serving

A node with `swarm.share = true` serves every blob in its announced nest manifests, read-only, from the
segment files on disk. Serving never touches the ingestion thread and never writes a segment. It is
bounded by `swarm.max_upload_mbps` and `swarm.max_peers`, charged to the cursor's `max_rss_mb` for its
buffers, and shed first under memory pressure, as feed connections are.

### 5.5 Admission: full verification by default

Equal manifests and matching hashes show that a peer's objects are self-consistent, not that they are
the bytes this node would have sealed: a peer can alter a row, rebuild the Parquet file and publish
fresh SHA-256 and BLAKE3 roots that match. Admission therefore rests on content checked against the
chain, not on the peer's manifests. A fetched segment is a candidate until admitted. The checks, all
local and none trusting the peer:

1. **Integrity.** BLAKE3 and SHA-256 match the nest manifest (§5.3).
2. **Form.** It parses as VSF-1 and its embedded `vsf.manifest` matches the nest manifest's entry: same
   NID, table, range, decoder and profile. A segment from another decoder version is refused, not
   re-decoded.
3. **Chain.** Its `from_hash`/`to_hash` are checked against the node's own RFC-0083 anchor when the
   feature is on: the boundary headers must be anchored. Without `anchor`, the boundaries are checked
   against the node's configured RPC and the segment is labelled `root-verified` at best.
4. **Content, full (the default, `swarm.verify = "full"`).** For **every** block in the segment's
   range, the node fetches the block's receipts, checks them against that block's anchored
   `receiptsRoot` (RFC-0083 §5.2), decodes them with its own registry, and requires the segment's rows
   for that block to equal the result; then it requires the re-encoded segment to be byte-equal to the
   candidate (RFC-0082's `repro`). This costs what indexing the range costs in decode, and saves only
   the fetch of block bodies the node would otherwise make; it is the only check under which a fetched
   segment is admitted as sealed. Without `anchor`, the receipts are checked against the headers of the
   node's configured RPC instead, and the segment is labelled `root-verified` (check 3), never
   `l1-finalized`.

   **Content, sampled (opt-in, `swarm.verify = "sample"`).** For a deterministic random sample of
   blocks (seeded by the node's key and the segment root, so a peer cannot predict which), the same
   check runs per block: 16 blocks per segment plus every block whose bloom matches nothing in the
   segment's rows but matches the filter. A sampled check is probabilistic for content, so a segment
   that passes it is stored only as **provisional** (§5.3): it may answer this node's own queries, and
   every answer that reads a provisional segment carries `provenance.verified = "sample-16"` and is
   never served with a verified receipt (RFC-0085) or a sealed-range claim. It is never announced,
   served to peers, counted toward the node's sealed height or used as the base for local sealing.
   When the node's own ingestion reaches that range, its locally derived segment replaces the
   provisional one; if they differ, the provisional segment is deleted, the peer is counted as a
   failure and banned for that root.
5. **Completeness.** For a sparse nest, the segment's completeness proof (RFC-0083 §5.4) is recomputed
   from anchored headers.

A segment that fails any check is discarded, the peer's failure is logged and counted
(`nuthatch_swarm_rejected_total{reason}`), and the peer is not asked for that root again. The node
falls back to indexing the range itself. Every admitted or provisional segment's entry records
`verified = "full"` or `verified = "sample-16"` so the claim is never larger than the check; only
`"full"` entries are sealed state.

### 5.6 Sybil and spam controls

Correctness does not depend on the number or honesty of peers; only availability does. So the controls
bound cost, not truth:

- Announcements are accepted only from peers in the topic's neighbour set and rate-limited per node id;
  an announcement for a NID the node does not mount is dropped unread.
- A node fetches a nest manifest root only after at least one announcing peer answers a
  proof-of-possession challenge: a verified random 1 KiB range of that blob. Announcing roots one does
  not hold costs the announcer a failed challenge and a local ban.
- Concurrent fetches, total pending bytes and candidate segments on disk are capped
  (`swarm.max_pending_mb`). A candidate that does not admit within a deadline is deleted.
- `swarm.allow` and `swarm.deny` lists of node ids. An operator who wants a closed swarm of known
  peers sets `allow` and is done.
- No peer score is shared between nodes. Reputation is local and forgets.

### 5.7 x402 per segment

When the operator builds with `counter` and sets `swarm.price`, a serving node answers a blob request
without an x402 authorisation with the price and its address, and serves once `src/x402.rs` verifies an
authorisation locally. The price is per segment root, stated in the announcement (`price`), and set by
the operator; nuthatch sets none and takes none. A fetching node pays only with `swarm.payer` and
`swarm.max_spend` configured, and never more than the ceiling per day. Settlement is the operator's
business, as RFC-0046 states; there is no token and no facilitator in the path.

The deletion test (RFC-0046 §1, #1217): remove `counter` and every swarm node serves free; remove
`swarm` and nothing a self-hoster had is lost, because every segment can still be indexed from source.

### 5.8 EIP-4444 history distribution

Execution clients may drop pre-merge history, and the RFC-0083 anchor needs headers and receipts for
history. A **history nest** is a nest with no contracts whose tables are raw headers and receipts, sealed
as VSF-1 and anchored at `l1-history`. It replicates through the same swarm. It is the last slice (S4)
and exists only if S0 to S3 show the swarm works for ordinary nests; era1 mirrors remain the primary
history source.

## 6. What an operator sees

```toml
# nuthatch.toml, in a build with --features swarm
[swarm]
share = true                    # serve my sealed segments
fetch = true                    # backfill from peers before RPC
peers = ["<node-id>@203.0.113.7:4919"]
verify = "full"                 # default; "sample" stores provisional segments only (§5.5)
max_upload_mbps = 50
```

`nuthatch doctor` lists peers, announced roots, admitted and rejected segments with reasons, and bytes
served and fetched. `/health` adds `swarm_peers` per nest.

## 7. Against the non-negotiables and the scope list

- **No phone-home.** Nothing connects anywhere unless `[swarm]` is configured, and then only to the
  listed peers and their neighbours on that NID's topic. iroh's default relays and discovery are
  disabled. The announcement carries a machine key and the nest's public manifest, both of which the
  operator chose to publish.
- **Single binary, no external services.** iroh is a library; no daemon.
- **Footprint.** Serving and fetching buffers are charged to the cursor and shed first.
- **Determinism.** A fetched segment enters sealed state only if it is the segment the node would have
  sealed: every block re-derives from receipts checked against anchored roots, and the re-encoded
  segment is byte-equal to the candidate (RFC-0082). Equal manifests alone are never enough. A segment
  checked only on a sample (opt-in) stays provisional, labelled as such in every answer that reads it,
  is never served with a verified receipt or to a peer, and is replaced by local re-derivation. Nothing
  unverified enters sealed state.
- **Sealed immutability.** Fetched segments are written once under their content name and never
  modified; hot data is never shared, so reorgs never cross a peer.
- **Scope.** The scope list excludes decentralized network *features* alongside token and staking, the
  economic machinery of a network. This RFC has no token, no staking, no consensus among peers, no
  global membership and nothing nuthatch operates; each peer set is configured by its operators.
  It is closer to rsync with verification than to a network. That is an argument, not a ruling: the
  status line asks Chief to rule.

## 8. Feature boundary and zero-impact guarantee

Everything here is behind the cargo feature `swarm`, off by default, which implies `verifiable`
(RFC-0082) and works better with `anchor` (RFC-0083). The `iroh*` dependencies, `src/swarm/`, the
`[swarm]` table, the key file, the port, the metrics and the `doctor` lines exist only in that build.
Without it:

- **The delightful core is untouched.** `init` writes no `[swarm]` table, `dev` opens no port beyond
  today's, creates no key file and makes no peer connection. CLI help is unchanged.
- **The multitenant admin surface is untouched.** No runtime route, `mounts.toml` key or admin-page
  element. In a build with the feature, swarm settings are per nest in `nuthatch.toml`; two mounts of
  one NID share one swarm membership exactly as they share one dataset, and a tenant label is never
  sent to a peer.
- `counter` stays independent: building `swarm` without `counter` is a free-only swarm.

## 9. Order of work

| Slice | What | Gate | Size |
|---|---|---|---|
| S0 | Chief's scope ruling (status line). Then a spike: two nodes on two machines, one seals the Uniswap fixture, the other backfills it over iroh-blobs with full re-derivation. Can stop the RFC. | Byte-equal datasets; fetch plus verify at least 3× faster than indexing the range; no connection to any host not configured (checked by packet capture) | one week |
| S1 | §5.1 to §5.4 with `verify = "full"` only | A peer serving one flipped byte is rejected at that chunk; a peer announcing a root it does not hold fails the challenge | two weeks |
| S2 | §5.5 opt-in sampled (provisional) admission, §5.6 controls | A soak with 50 hostile nodes announcing junk: the honest node's RSS, bandwidth and disk stay within configured caps and no wrong row enters sealed state; a provisional segment with one altered unsampled row is replaced, and the peer banned, when local ingestion reaches it | two weeks |
| S3 | §5.3 range fetch for queries, §5.7 x402 | A query over a remote-only segment fetches only the row groups it reads; the deletion test passes | two weeks |
| S4 | §5.8 history nests | An anchored backfill from history-nest peers alone | two weeks |

## 10. Risks

- **The scope ruling.** The largest risk is building something the scope list forbids. S0 starts after
  the ruling.
- **Sampled checks are probabilistic.** A malicious peer that alters one block in a million passes a
  16-block sample with high probability, and a self-consistent rebuilt file carries matching manifests.
  That is why `full` is the default and a sampled segment is only ever provisional (§5.5): an operator
  who opts in trades a labelled, temporary risk in their own answers for a faster start, and nothing
  sampled reaches sealed state, peers or a verified receipt.
- **Full verification costs decode.** With `full`, a swarm saves block-body and receipt bandwidth from
  peers only where receipts come cheaper than bodies; the decode cost is the same as indexing. S0's 3×
  gate is measured with `full`, so the RFC stops if that saving is not there.
- **iroh's maturity and churn.** Its APIs have changed between minor versions. Pinning and a thin
  adapter in `src/swarm/` keep the blast radius to one module.
- **Few peers.** A swarm of one is RPC with extra steps. The feature is worth its weight only where
  several operators index the same nests; S0 does not prove that demand, and finding real users stays
  the priority.

## 11. Alternatives

- **libp2p (gossipsub + bitswap).** Mature and permissive, but bitswap verifies whole blocks, not
  BLAKE3 ranges, and the stack is larger. iroh-blobs' verified range streaming is the property this
  RFC wants; libp2p stays the fallback if iroh's maturity fails S1.
- **Graphcast.** Waku transport, Graph indexer identities and a Graph-specific message model. It ties
  peers to a network we do not run and to identities we do not want.
- **Publish to object storage and let peers read it.** Works today with the S3 registry and RFC-0082
  roots; it needs a bucket someone pays for. Kept as the simple path, and the swarm's admission checks
  apply to it unchanged.
- **IPFS.** CIDs over SHA-256 dag-pb need the re-encoding `src/cid.rs` does, and range verification
  depends on chunking choices we do not control.

## 12. Open questions

1. `iroh`, `iroh-blobs` and `iroh-gossip` as dependencies: licences (believed MIT OR Apache-2.0
   [VERIFY]) and tree size, Chief's decision under `deny.toml`.
2. Whether `sample` should exist at all once S0 measures `full`, or be dropped if the provisional
   path's complexity outweighs a faster first query (§5.5, §10).
3. Whether announcements should include per-table anchor levels or one level for the nest.
4. Whether a node may fetch a nest it does not mount, purely to re-serve it (a mirror). Proposed: no in
   v1; it is the step that turns a transport between operators into a network.

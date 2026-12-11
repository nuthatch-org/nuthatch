# RFC-0082: Deterministic, content-addressed segments - same manifest, same bytes

- Status: **Draft (2026-12-11).** Written 2026-12-11; the 2026 feature freeze lifted on 2026-09-08 (status log). Not
  accepted; new binary capability is Chief's decision and is recorded in the status log
  (`docs/agent-brief/build-order-status.md`) when made. S0 (§9) can stop this RFC.
- Author: Pete (cargopete)
- Date: 2026-12-11
- Depends on: RFC-0012 (the NID, a nest's content address), RFC-0009 (the registry snapshot a
  factory segment records), RFC-0061 (256-bit values stay decimal text), RFC-0065 S2 (the `seal`
  crate, extracted so a browser tab seals to the same content address a native nest does),
  RFC-0077 (the embeddable engine and its `wasm32` build).
- Blocks: RFC-0083 (an anchored segment is only worth anchoring if its bytes are reproducible),
  RFC-0084 (a swarm can only verify what it can name).
- Nature: a written guarantee about bytes the default binary already writes, plus a CI harness, a
  `nuthatch repro` command and a BLAKE3 root, all behind an off-by-default cargo feature,
  `verifiable` (§6). One new dependency, `blake3`, which is a `deny.toml` decision (§10 item 1).

## 1. Abstract

A sealed segment is already content-addressed: `seal::content_hash` names it by the SHA-256 of its
Parquet bytes, and RFC-0065 S2 moved the writer into its own crate so a tab seals to the same name a
native nest does. What nothing states is the converse: that two machines given the same inputs
**must** write the same bytes. Today that holds by accident of one Parquet crate version, one
compression library and one row order, and nothing fails when it stops holding.

This RFC makes it a contract. It defines the **segment manifest** (every input that decides a
segment's bytes), the **writer profile** (every Parquet knob, pinned), a **canonical order** for rows,
and a **BLAKE3 root** beside the existing SHA-256 name so a segment can be streamed and verified in
1 KiB pieces (RFC-0084). It adds `nuthatch repro`, which re-derives a sealed range from source and
compares roots, and a cross-machine CI job that seals one fixture on three targets and fails on any
differing byte. It closes with a versioned baseline, **Verifiable Segment Format 1 (VSF-1)**, written
so that another indexer could implement it without reading our code.

## 2. What exists, read 2026-12-11 at `38a29e3b`

- `seal/src/lib.rs:26`: `WRITER_PROFILE = "zstd-bloom-v1"`. `write_parquet` (`:212`) sets ZSTD level
  3, sorting columns `block_number, log_index` where present, bloom filters on address- and
  hash-shaped columns (`bloom_column`, `:190`) and dictionary off for near-unique hashes
  (`dictionary_off`, `:207`). Everything else is the `parquet` 59 default: row-group size, data page
  size, dictionary page limit, statistics level, writer version, and **`created_by`**, which the crate
  fills with its own name and version. Bumping `parquet` therefore changes every new segment's bytes
  and name even when no row changed. `src/address_partitions.rs:85` already pins `created_by` for its
  own files; the sealer does not.
- `seal/src/lib.rs:29`: `content_hash` is hex SHA-256 of the whole file. It is the file's name on
  disk (`src/seal.rs:86`, `segment_path`) and in `manifest.json` (`src/seal.rs:101`).
- `seal/src/lib.rs:151`: `sort_rows_for_seal` orders rows before writing. Its key is the code's,
  not a document's.
- `seal/src/cut.rs:19`: a `Segment` records `hash`, `from_block`, `to_block`, `rows`, `file` and,
  for a factory nest, `registry_snapshot` (RFC-0009). It records neither the decoder version, the ABI
  set, the writer profile nor the block hashes at the range's ends.
- No `blake3` in `Cargo.lock`. `sha2` is a direct dependency of the root crate, `seal` and `core`.
- The WASM transform layer was removed on 2026-10-08 by Chief (#1999). The strategy memo this RFC
  answers lists a "WASM transform hash" among a manifest's inputs; there is no such input any more
  and this RFC does not reintroduce one. "WASM determinism" here means the `seal` crate compiled to
  `wasm32-unknown-unknown` (RFC-0065, RFC-0077) writing the bytes the native build writes.
- `src/sealed_audit.rs` and `src/chain_verify.rs` compare sealed **rows** with a second source. Neither
  compares bytes, and neither can, because nothing promises the bytes.

## 3. Goals

1. **Same manifest, same bytes.** Two nests that seal the same range under the same segment manifest
   (§5.1) write byte-identical Parquet files, on any supported target, at any time.
2. **A name that streams.** Every segment sealed under the feature carries a BLAKE3 root that lets a
   reader verify any 1 KiB-aligned range of the file without the rest (§5.4).
3. **Re-derivable on demand.** `nuthatch repro <range>` re-fetches, re-decodes and re-seals a range
   and reports per segment: identical, or the first differing byte and the manifest field that
   explains it.
4. **Enforced, not hoped for.** A CI job fails the build if one fixture seals to different bytes on
   x86_64 Linux, aarch64 macOS and `wasm32` under Node.
5. **Written down for others.** VSF-1 (§7) is complete enough that a second implementation reaches the
   same roots from the same blocks.
6. **Zero impact on the default binary** (§6).

## 4. Non-goals

- Re-sealing or renaming existing segments. Sealed segments are immutable; a segment sealed under
  `zstd-bloom-v1` keeps its SHA-256 name forever. A new profile applies to new seals only.
- Determinism of hot-store bytes (redb). The hot store is mutable and reorgs rewrite it; only sealed
  segments are promised.
- Deterministic query execution or proof-carrying answers. Those are later RFCs in the series that
  build on this one; nothing here touches Burrmill.
- A transform hash, a WASM handler runtime or any user code in the seal path (#1999).
- Replacing SHA-256. It stays the on-disk name (§5.4).

## 5. Design

### 5.1 The segment manifest

A segment manifest is a canonical JSON object (RFC 8785 JCS: sorted keys, no insignificant
whitespace, integers as JSON numbers, no floats) that names every input which decides a segment's
bytes. Two seals with equal manifests MUST produce equal bytes; a seal whose bytes differ from another
under an equal manifest is a bug, never a tolerance.

| Field | Meaning |
|---|---|
| `vsf` | Format version, `1` |
| `chain_id` | EIP-155 chain id |
| `nid` | The nest's content address (RFC-0012): contracts, ABIs, events, `semantic.toml` hash |
| `table` | The table the segment holds |
| `from_block`, `to_block` | Inclusive range |
| `from_hash`, `to_hash` | Block hashes at both ends, so a manifest names one chain, not a height |
| `decoder` | `nuthatch-decode` crate version and its decode-table hash (§5.5) |
| `registry_snapshot` | RFC-0009's hash for a factory nest; absent otherwise |
| `profile` | Writer profile id, `vsf-1` (§5.2) |
| `order` | Canonical order id, `vsf-1` (§5.3) |

The **nuthatch version is deliberately not a field.** The binary's version changes on every release;
if it were an input, no two releases could agree and the promise would be empty. What a release may
change is named by `decoder`, `profile` and `order`; a release that changes bytes without changing one
of them fails CI (§8).

The manifest is written beside each segment's entry in `manifest.json` under a new key `vsf`, with the
segment's `blake3` root. Older readers ignore unknown keys (`Segment` fields are serde-default), so the
on-disk layout of a nest sealed without the feature is unchanged and one sealed with it stays readable
by a build without it.

A **nest manifest** is the ordered list, by `(table, from_block)`, of `(segment manifest hash, sha256,
blake3, from_block, to_block, from_hash, to_hash)`, and its root is the BLAKE3 of its JCS bytes. It is
what RFC-0084 announces and what a receipt names.

### 5.2 The writer profile `vsf-1`

`vsf-1` is `zstd-bloom-v1` with every default pinned. Where the current default is kept, it is kept by
value, so a `parquet` bump that moves a default does not move our bytes.

- Writer version: Parquet format 2.6 with data page V1. [VERIFY: the version `parquet` 59 writes by
  default; pin that one, so that existing segments and `vsf-1` segments agree where S0 shows they can.]
- `created_by`: the literal `nuthatch vsf-1`. No crate version, no build id, no host name.
- Key-value metadata: exactly one entry, `vsf.manifest`, holding the segment manifest's JCS bytes.
  The Arrow schema IPC blob the `parquet` crate embeds (`ARROW:schema`) is kept, because readers use it
  for logical types, and is pinned by the fixture in §8.
- Compression: ZSTD level 3, single-threaded, no dictionary, content-size flag set, checksum off.
  The `zstd` crate's bundled libzstd version is part of the profile; a bump is a profile change.
  [VERIFY: whether libzstd 1.5.x minor versions produce identical frames at level 3. If not, the
  profile names the exact version and CI pins it.]
- Row groups: at most 65,536 rows, cut by row count only, never by byte size, since byte-size cuts
  depend on the encoder's estimates.
- Data pages: cut by row count, 8,192 rows, not by byte size, for the same reason.
- Dictionary: on for every column `dictionary_off` does not name; fallback to plain when the dictionary
  page would exceed 1 MiB, a fixed value. Since the fallback decision is a function of the column's
  values in order, it is deterministic given §5.3.
- Statistics: page-level min/max and null counts on, `distinct_count` off. Statistics truncation 64
  bytes.
- Bloom filters: on the `bloom_column` set, NDV estimate = row count of the row group, FPP 0.01, so
  the filter's size is a function of the data only.
- Column index and offset index: written.
- Encryption: none.

The profile lives in one function, `seal::profile::vsf1()`, and `write_parquet` takes a profile. The
default build keeps calling it with `zstd-bloom-v1` and writes today's bytes.

### 5.3 Canonical order

Rows are ordered by `(block_number, tx_index, log_index, trace_address)`, each ascending, with an absent
component sorting first, then by the remaining columns' canonical byte form as a tiebreak so that a
table with duplicate keys still has one order. Column order is the table schema's declaration order
from the registry, not insertion order. Values are written in the forms the registry already
produces: addresses as lowercase hex, 256-bit integers as decimal text (RFC-0061), booleans as
booleans. **No floating-point column may appear in a `vsf-1` segment.** A schema with one is refused
at seal time under the feature, with the column named; the registry produces none today [VERIFY:
offchain snapshots (`src/offchain.rs`) and whether they share this writer with a float column].

`sort_rows_for_seal` becomes the implementation of this order, with a property test that any
permutation of a range's rows seals to the same bytes.

### 5.4 Two names: SHA-256 stays, BLAKE3 is added

A segment keeps its SHA-256 name on disk and in `manifest.json`. Under the feature it also gets a
BLAKE3 root: the BLAKE3 hash of the file, which is by construction the root of a Bao tree over 1 KiB
chunks. That tree is what lets a reader fetch the Parquet footer, then a single row group's byte range,
and verify each piece against the root before parsing it (RFC-0084 §5.3). SHA-256 cannot do that
without a separate Merkle layer we would have to define.

Renaming segments to their BLAKE3 root was considered and refused: it would change every path, every
follower catalogue (`src/seal.rs:549`) and every reference a registry (RFC-0019) holds, for a property
the second name provides without moving anything.

### 5.5 What `decoder` pins

The decode-table hash is the SHA-256 of the registry's canonical form for the nest: every topic0, the
ABI fragment it decodes with, the generic-fallback rule applied, and the column mapping. RFC-0012's NID
names the nest's declared inputs; this names what the code made of them. When ABIs improve, the rule
of `correctness.md` holds: history is not re-decoded, and new seals carry the new hash.

### 5.6 WASM

The `seal` crate already builds for `wasm32-unknown-unknown`. Under `verifiable` that build MUST write
the bytes the native build writes. The known risks, each covered by the §8 fixture: libzstd compiled
by a different C toolchain to wasm, `HashMap` iteration order anywhere on the path (the crate uses
`BTreeSet`; a lint denies `HashMap` in `seal` under the feature), and any use of time or randomness
(none today; the lint denies `std::time` and `getrandom` in `seal`). There are no floats on the path
(§5.3), so NaN canonicalisation does not arise; if one ever does, it is a profile change.

### 5.7 `nuthatch repro`

```
nuthatch repro --nid <nid> --table transfers --blocks 19000000..19099999 [--rpc <url>] [--json]
```

Re-fetches the range from the source the operator names (default: the nest's own `nuthatch.toml`),
decodes it with the decoder version the segment manifest names, seals it with the profile it names,
and compares. Output per segment: `identical`, or `differs` with the first differing byte offset, the
Parquet structure it falls in (footer, row group n, column chunk c, page p) and the manifest field the
two disagree on, if any. It writes nothing into the nest: the re-sealed bytes go to a temporary
directory and are removed. It refuses to run a decoder version the binary does not contain, naming
the release that does. It sits in the ADVANCED help group, under the feature only.

### 5.8 Cross-machine CI

A `yatr` task, `repro-matrix`, seals the Uniswap fixture under `vsf-1` on `x86_64-unknown-linux-gnu`,
`aarch64-apple-darwin` and `wasm32-unknown-unknown` (under Node, as RFC-0065's tests run) and compares
the three nest-manifest roots with a root checked into the tree. Any difference fails the build and
prints `nuthatch repro`'s diagnosis. The checked-in root changes only in a commit that also changes the
profile id, the order id or the decoder version.

## 6. Feature boundary and zero-impact guarantee

Everything in this RFC is behind the cargo feature `verifiable`, off by default and not in `default`:
`seal::profile::vsf1`, the `vsf` and `blake3` keys in `manifest.json`, the `blake3` dependency, the
`repro` subcommand and its help entry. Without the feature:

- **The delightful core is untouched.** `init`, `dev`, `sql`, the API, the MCP server and the
  scaffolded project are what they are today, byte for byte: the sealer writes `zstd-bloom-v1`, names
  by SHA-256 and writes no new manifest key. The <2-minute demo does not see this RFC.
- **The multitenant admin surface is untouched.** No route, column, setting or `mounts.toml` key is
  added to the shared runtime (RFC-0073, RFC-0076) or its admin page. Two mounts of one NID still
  share one dataset; under the feature they share it with one more key per segment.
- A nest sealed with the feature is readable by a build without it.

The one change the default build may take is pinning `created_by` in `zstd-bloom-v1`, if Chief wants
today's names to survive a `parquet` bump. That changes the bytes of new default-build seals once, and
is a separate decision (§10 item 2).

## 7. Verifiable Segment Format 1 (normative baseline)

VSF-1 is the following; MUST and MUST NOT are as in RFC 2119.

1. A VSF-1 segment is a Parquet file written per §5.2 with rows per §5.3. It MUST contain exactly one
   key-value metadata entry beyond `ARROW:schema`: `vsf.manifest`, the JCS segment manifest (§5.1).
2. Its identity is the pair (SHA-256, BLAKE3) of the file's bytes. A reader MUST verify the BLAKE3 root
   of any byte range it uses before parsing it.
3. A nest manifest is the JCS list in §5.1, its root the BLAKE3 of those bytes. Segments in it MUST
   tile each table's range without gap or overlap; `to_hash` of one MUST be the parent of `from_hash`
   of the next, or the RFC-0083 anchor MUST attest the link.
4. Two VSF-1 segments with equal manifests MUST be byte-identical. An implementation that cannot
   reproduce a segment MUST report it as `differs`, never as verified.
5. A segment MUST contain only blocks at or below the chain's finality at seal time, by RFC-0083's
   definition for that chain. VSF-1 has no form for unfinalised data.
6. Versioning: a change to any of §5.2, §5.3 or the manifest's fields is a new VSF version. A VSF-1
   reader MUST refuse a segment whose `vsf` it does not know.

The spec is published at `docs/specs/vsf-1.md` in S3, under the same licence as the core, with the
fixture's expected roots as test vectors.

## 8. Against the non-negotiables

Single binary and no external services: one pure-Rust hashing crate behind a feature. Footprint: BLAKE3
is computed while the file is written, on bytes already in memory; S0 measures it under the ≤2 GB
per-cursor ceiling. No phone-home: `repro` fetches only from the source the operator names.
Determinism: this RFC is that non-negotiable made checkable. Licence: `blake3` is CC0-1.0 OR
Apache-2.0 [VERIFY against `deny.toml`'s allow list]. Immutability: nothing re-seals, renames or
rewrites a sealed segment.

## 9. Order of work

| Slice | What | Gate | Size |
|---|---|---|---|
| S0 | Spike: seal the Uniswap fixture twice on two machines and once in `wasm32` with today's code; list every differing byte and its cause. Can stop the RFC if a difference has no pinnable cause. | A written list of causes, each with the knob that removes it | three days |
| S1 | §5.2 profile and §5.3 order in `seal`, the permutation property test, the lints | One machine, any row permutation, same bytes | one week |
| S2 | §5.1 manifests, §5.4 BLAKE3, `repro` | `repro` reports `identical` across a fixture and names a planted decoder change | one week |
| S3 | §5.8 `repro-matrix` in CI, VSF-1 published with vectors | Three targets agree in CI for 20 consecutive runs | one week |

## 10. Risks

- **libzstd across targets.** The most likely source of a differing byte. If S0 finds that the wasm
  build compresses differently, the fallback is a pure-Rust ZSTD encoder for `vsf-1` only, which costs
  speed, or `Compression::UNCOMPRESSED` pages with whole-file ZSTD outside Parquet, which costs readers.
- **The `parquet` crate's internals.** A bump may change page layout without changing any knob we pin.
  CI catches it; the cost is that a `parquet` bump becomes a profile change.
- **A promise others rely on.** Once VSF-1 is published, changing it is a version, and old versions are
  read forever.

## 11. Alternatives

- **Hash the rows, not the bytes.** A logical hash over canonical rows survives any writer change and
  needs no profile. Refused as the primary identity because it cannot verify a byte range in flight,
  which is the whole use in RFC-0084; offered as a secondary check in `repro`'s diagnosis.
- **Arrow IPC instead of Parquet for sealed data.** Simpler bytes, worse for every reader we have.

## 12. Open questions

1. `blake3` as a new dependency: Chief's decision under `deny.toml`.
2. Whether the default build should pin `created_by` now (§6), independent of this RFC.
3. Whether `from_hash`/`to_hash` should come from the RFC-0083 anchor when it exists, making the
   manifest itself anchored.
4. Whether offchain snapshots (RFC-0048) are in VSF-1's scope or excluded as non-chain data.

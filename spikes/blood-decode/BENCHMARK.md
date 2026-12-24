# Pure-compute log decode: Rust vs Blood vs Rattle

A spike, not a product change. Nothing here is linked into nuthatch: no default dependency, no
`Cargo.toml` change at the root, no network or TLS code in Blood.

## Verdict

- All kernels produce the same bytes as Nuthatch's decoder on 120,000 real logs and 28 edge cases.
- Blood is **not** faster than Rust on the same source. The straight port first looked about 4x
  faster than Rust. That was how the Rust loop was spelled: a `match` with range patterns over
  `zip(chunks_exact)` did not auto-vectorize. Rust written the way the Blood file is written
  (`if` chain, indexed loop), built for the same CPU level, is faster than Blood.
- The large win over Nuthatch's decoder comes from the flat record layout and from vectorized hex,
  both available in Rust. It is not a reason to adopt Blood or Rattle for decode.

## Results

n=10 per decoder, interleaved with a rotating order, pinned to one core with `taskset -c 2`.
Each run decodes the 120,000 log corpus 10 times (1,200,000 decodes). Time is the decode loop
only, timed inside each program. Peak RSS is the whole process, including the corpus (86 MB) and
the output buffer. Raw receipts: `results/raw.json`, `results/summary.json`.

| decoder | median s | min | max | p95 | logs/s | input MB/s | peak RSS MiB | allocs/log |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| rust-nuthatch | 5.096 | 4.279 | 7.381 | 7.012 | 235,488 | 168 | 244 | 48.75 |
| rust-flat | 0.773 | 0.747 | 1.449 | 1.268 | 1,551,395 | 1,107 | 123 | 0.00 |
| rust-flat-v3 | 0.683 | 0.648 | 1.033 | 0.986 | 1,756,871 | 1,253 | 123 | n/m |
| rust-flat-lut-v3 | 0.269 | 0.249 | 0.459 | 0.412 | 4,461,897 | 3,182 | 123 | n/m |
| rust-literal-v3 | 0.133 | 0.115 | 0.224 | 0.210 | 9,014,250 | 6,429 | 123 | n/m |
| rust-autovec | 0.297 | 0.289 | 0.440 | 0.439 | 4,042,519 | 2,883 | 123 | n/m |
| rust-autovec-v3 | 0.103 | 0.101 | 0.179 | 0.170 | 11,660,685 | 8,317 | 123 | n/m |
| rust-autovec-v3-oc | 0.108 | 0.099 | 0.155 | 0.152 | 11,162,075 | 7,961 | 123 | n/m |
| blood | 0.162 | 0.157 | 0.287 | 0.253 | 7,393,346 | 5,273 | 125 | 0.00 |
| blood-branchfree | 0.178 | 0.156 | 0.315 | 0.269 | 6,757,413 | 4,820 | 125 | n/m |
| blood-ffi | 0.176 | 0.162 | 0.263 | 0.258 | 6,829,780 | 4,871 | 129 | n/m |
| rattle | 0.540 | 0.517 | 0.908 | 0.850 | 2,221,959 | 1,585 | 123 | n/m |
| rattle-autovec | 0.197 | 0.186 | 0.320 | 0.315 | 6,101,730 | 4,352 | 123 | n/m |
| rattle-literal | 0.689 | 0.620 | 1.074 | 1.031 | 1,741,733 | 1,242 | 123 | n/m |

The one-minute load during this run was 9 to 16 on 32 threads, so compare medians; the max and
p95 columns show other jobs on the host. Earlier runs of the same binaries gave medians within
about 15% of these.

"input MB/s" is corpus bytes (hex text, including addresses and topics) divided by the time.
`n/m` means not measured. Allocations are counted inside the timed loop.

| name | what it is |
|---|---|
| `rust-nuthatch` | `DecodeRegistry::decode` from `decode/`, unchanged, alloy 1.6.0 as in the root lockfile, `lto = "fat"` as in the `dist` profile. Rows are dropped one at a time. |
| `rust-flat` | `kernel/flat.rs` as first ported: `match` nibble, `zip(chunks_exact)`. Baseline x86-64, which is what nuthatch ships. |
| `rust-flat-v3` | The same source built with `-C target-cpu=x86-64-v3`. |
| `rust-flat-lut-v3` | Table-driven nibble. |
| `rust-literal-v3` | The Blood source transcribed: `if` chain nibble, indexed loop. |
| `rust-autovec` | Branch-free arithmetic nibble, indexed loop, baseline x86-64. |
| `rust-autovec-v3` | The same for x86-64-v3. `-oc` adds overflow checks, which Blood release builds keep. |
| `blood` | `blood/src/kernel.blood`, `blood build --release`. |
| `blood-branchfree` | The same with the branch-free nibble. |
| `blood-ffi` | The Blood kernel as a static library called from the Rust harness. |
| `rattle` | `kernel/flat.rs` compiled unchanged by Rattle, `--unproved -O3`. |
| `rattle-autovec`, `rattle-literal` | The same file with the `autovec` or `literal` feature. |

## Blood versus algorithmic redesign

Three separate effects, each measured by changing one thing:

1. **Data layout** (`rust-nuthatch` to `rust-flat`): Nuthatch builds an owned row per log (table
   name, parameter names, hashes as strings) with about 49 heap allocations. The flat record makes
   none. The two do **not** produce the same output shape, so this gap is what a redesign could
   win at most in the decode step, not a free speed-up.
2. **Vectorizable hex** (`rust-flat` to `rust-autovec`): most of the remaining time is hex
   parsing. Spelling it so LLVM vectorizes it helps even on the baseline x86-64 that nuthatch ships.
3. **CPU target** (`rust-autovec` to `rust-autovec-v3`): Blood appears to target x86-64-v3 by
   default (inferred from AVX2 instructions in its binary), while rustc defaults to baseline
   x86-64. Nuthatch could not require AVX2 without a runtime dispatch or a second release artifact.

What is left for language and compiler is `blood` against `rust-literal-v3`: the same source
logic, the same CPU level, and Rust is faster (about 1.2x in the table above). Rattle does not
vectorize the literal form (`rattle-literal` is no faster than `rattle`), but does reach about
3x with the branch-free form.

## Differential test

`scripts/diff.sh CORPUS` runs every Blood and Rattle binary, then has four Rust kernel builds
compare each of their records with Nuthatch's decoded row, field by field with typed values
(`Value` equality, not rendered JSON), and compare every dump byte for byte. Output of the run
behind the table: `results/diff.txt`.

- Corpus: 120,000 logs, 90,000 OrderFilled and 30,000 Swap, 0 mismatches, 0 rejected.
- Edge cases (`fixtures/edges.txt`): 28 lines, 7 OrderFilled, 5 Swap, 4 unmatched, 12 rejected.
  They cover zero and all-ones words, int256 minimum and maximum, a negative and an out-of-range
  tick, trailing data (accepted, as Nuthatch does), a bad character in trailing data, short, empty
  and odd-length data, upper case hex, missing and doubled `0x`, too few and too many topics, a
  wrong emitter and a bad address length.
- The check can fail: changing `||` to `&&` in Blood's `saturate_i64` made it report a
  difference at record 5.

The kernels copy two alloy behaviours on purpose: dirty high bits are not masked, and data beyond
the last word is ignored.

`cargo test` in `rust/` covers a committed 200 log sample and the edge cases. With
`--features blood-decode` it also links the Blood kernel over the C ABI and checks that a Blood
trap is reported to Rust as an error.

## Corpus provenance

Real `eth_getLogs` results from public RPC endpoints (listed in `fixtures/provenance.json`),
fetched 2026-12-24 by
`scripts/fetch_corpus.py` (block ranges pinned in the script, details in
`fixtures/provenance.json`).

| set | chain | contracts | blocks | logs |
|---|---|---|---|---:|
| OrderFilled | Polygon | Polymarket exchange `0xe111...996b`, neg-risk exchange `0xe222...0f59` | 90,177,536 to 90,178,695 | 90,000 |
| Swap | Ethereum | Uniswap V3 USDC/WETH 0.05% `0x88e6...5640` | 22,000,000 to 22,021,999 | 30,000 |

File: 85,590,000 bytes, SHA-256
`4e5608b023ef355b1bd12a29e46230d5919a748696eb03531049b0c8726044c4`.
The logs are unique as chain events by position; 118,503 of the 120,000 lines are textually
distinct (the line holds no block or log index). The full file is not committed.

## Toolchains and host

- rustc 1.95.0 (59807616e 2026-04-14).
- Blood 0.0.22 (`#22a8a91f`, store vintage `#97d9c993`), installed by the official
  `tools/install/install.sh` (SHA-256 `1ea6e84a...68ffc6cd`, read before running) into
  `~/.blood/toolchains/v0.0.22`. Release archive SHA-256 `f2189452...47e20b7b`.
- Rattle: source commit `3237c1496`, compiler binary SHA-256 `f33002fb...747e0`, bootstrapped
  earlier on this machine. Its standard library was built with Bazel from the same checkout.
- Host: Intel i9-13980HX (pinned to a performance core thread), 62 GB, Linux 6.12.94, governor
  `powersave`, shared with other jobs. The one-minute load for each run is in `results/raw.json`.

## What isn't proven

- **No indexing speed-up is shown.** This is decode alone, from hex strings already in memory.
  Fetching, JSON parsing, storage and sealing are not measured, and are likely to dominate
  (inferred, not measured).
- The flat kernels handle two events with static fields only. No dynamic types, no tuples, no
  anonymous events, no ABI-driven dispatch. Nuthatch handles all of these.
- Byte-identity is shown for these two events on this corpus and these edge cases, not in general.
  No fuzzing was run.
- The Rattle build is `--unproved`: no theorem covers it.
- Blood is pre-alpha. One version, one machine, one CPU family. No explicit SIMD was tried in any
  language, so this is not the ceiling for any of them.
- Why rustc did not vectorize the `match` form was not investigated beyond the measurements.
- A re-fetch to confirm the corpus SHA-256 from scratch did not complete: the public endpoints
  refused requests with HTTP errors after the first fetch. The script pins block ranges, but
  its reproducibility is not verified.
- The host was shared and on the `powersave` governor. Compare medians within one run of
  `bench.py`, not across runs.

## Reproduce

Needs rustc, Blood 0.0.22 and a bootstrapped Rattle checkout (`RATTLE_DIR`).

```sh
cd spikes/blood-decode
# needs POLYGON_RPC_URL and ETH_RPC_URL
python3 -I scripts/fetch_corpus.py /path/to/corpus
export OUT=$PWD/out
scripts/build.sh
scripts/diff.sh /path/to/corpus/corpus.txt
python3 -I scripts/bench.py "$OUT" /path/to/corpus/corpus.txt fixtures/registry.txt results
scripts/demo.sh /path/to/corpus/corpus.txt
(cd rust && cargo test --release --locked --features blood-decode)
```

`demo.mp4` and `demo.gif` are a recording of `scripts/demo.sh`.

## FFI

`blood build decode --emit staticlib --emit-header` works in 0.0.22 and the result links into
Rust with no extra libraries. It needs `ffi: Ffi { symbols: [...] }` in `package.blood`. The hook
lives in this spike's harness crate behind `--features blood-decode`, not in nuthatch itself, so
the default build, `plain.wasm` and CI are unchanged.

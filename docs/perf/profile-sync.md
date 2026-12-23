# Profile of a cold block-range sync (#3429)

Where a cold `nuthatch dev` sync spends CPU and heap, measured before any tuning under #3423, #3426 and
#3427.

## Setup

| | |
|---|---|
| Code | `1149795f` (main) plus the `dhat-heap` feature and `profiling` profile added with this page |
| Machine | Apple M5 Pro, 18 cores, 48 GB, macOS 26.5.1; other work running (load average 6 to 9) |
| Toolchain | rustc 1.95.0, samply 0.13.1 (4000 Hz), dhat 0.3.3 |
| Build | `--profile profiling`: `release` (thin LTO) with `debug = true`, `strip = false` |
| Range | mainnet blocks 26690001 to 26692000, 277,663 logs, every one decoded |
| Contracts | USDC, WETH, Uniswap v3 USDC/WETH 0.05% (`bench/profile-sync/nest/`) |
| Source | `replay.py` on localhost, so network latency is not in any figure |

The recording is not committed. `record.py` prints its digests; this one was
`blocks.json.gz` `4d6b563f7eeb0a36c284891d2ccc619ecfd60e1b824fad91b2364d0e377f8d73` and `logs.json.gz`
`77674413ed33b2c20b95f68ae355d71178f273769cf48efc81f0422fbb2012bf` (sha256 of the JSON). It was taken
from `https://ethereum-rpc.publicnode.com` through `RECORD_RPC_URL`, no GraphOps or Alchemy key being
available where it ran. That endpoint would not serve a 10,000-block recording, so the range is 2000.

## Commands

```sh
export GRAPHOPS_RPC_URL=...   # or ALCHEMY_RPC_URL
python3 -I bench/profile-sync/record.py target/profile-sync/data

# run.py builds with --profile profiling itself; each was run twice (cpu1, cpu2, heap1, heap2)
python3 -I bench/profile-sync/run.py cpu  --out target/profile-sync/cpu1
python3 -I bench/profile-sync/run.py heap --out target/profile-sync/heap1   # adds --features dhat-heap
python3 -I bench/profile-sync/report.py cpu  target/profile-sync/cpu1 target/profile-sync/rep1
python3 -I bench/profile-sync/report.py heap target/profile-sync/heap1 target/profile-sync/hrep1 \
    target/profile-sync/heap1/nuthatch
python3 -I bench/profile-sync/run.py time --bin target/profile-sync/cpu1/nuthatch --runs 10 \
    --out target/profile-sync/time
```

`report.py cpu` needs `inferno-flamegraph`, `report.py heap` needs `rustfilt`. The symbolising of system
libraries and of dhat frames is macOS-only.

## Wall time and memory

`profiling` build, n=10 after one discarded launch. Wall time runs from process start to "caught up to
tip".

| | wall, median (min to max) | CPU | peak RSS |
|---|---|---|---|
| Cold | 12.29 s (9.64 to 16.41) | 5.59 s | 287 MiB |
| Cold, without 1 outlier | 12.17 s (9.64 to 14.94) | 5.57 s | 288 MiB |
| Warm restart | 0.36 s (0.35 to 0.41) | 0.31 s | 169 MiB |

Under dhat the same cold sync took 1026 s and 1053 s with 3.6 GB peak RSS, nearly all of it dhat's own.

## CPU: top three functions

Percent of on-CPU samples (parked threads excluded): 4.49 s in run 1, 5.16 s in run 2. Both runs give the
same three by self time, in a different order.

| Symbol | Self, run 1 / 2 | Inclusive, run 1 / 2 | What it is |
|---|---|---|---|
| `_xzm_free` (libsystem_malloc) | 7.03 / 6.46 | 8.75 / 8.18 | `free`. Callers are spread: getLogs parsing and `serde_json::Map::insert` (`core/src/rpc.rs`), `process_window` (`core/src/cursor.rs`). All of libsystem_malloc together is 19.4 / 18.5% |
| `__fcntl` (libsystem_kernel) | 4.24 / 7.00 | the same | `F_FULLFSYNC` from redb commits: `Store::commit` (`core/src/redb_store.rs`), `tx_index::replace` (`src/tx_index.rs:52`), segment publish (`src/seal.rs`) |
| `_platform_memmove` (libsystem_platform) | 6.03 / 6.20 | the same | Copies, widely spread. The largest single caller is `rows_to_batch` (`seal/src/lib.rs:101`), at about a tenth of it |

The system symbols have no source line. The hottest functions that do:

| Symbol | file:line | Self, run 1 / 2 |
|---|---|---|
| `redb::tree_store::btree_base::RawBranchBuilder::write_nth_key` | redb-2.6.3 `src/tree_store/btree_base.rs:1513` | 3.67 / 3.30 |
| `core::str::validations::run_utf8_validation` | `core/src/str/validations.rs:133`, about half of it redb reading `&str` | 3.54 / 3.28 |
| `Map::try_fold` (hex decoding) | `core/src/iter/adapters/map.rs:115`, under `parse_b256`, `decode/src/registry.rs:1611` | 3.46 / 3.22 |

Inclusive, by pipeline stage (stages do not sum to 100):

| Stage | Function | Run 1 / 2 |
|---|---|---|
| Seal | `seal_range_inner`, `core/src/seal.rs:124` | 24.0 / 22.6 |
| RPC fetch and parse | `nuthatch_core::rpc::` | 14.4 / 13.2 |
| Hot store window commit | `commit_window_with`, `core/src/redb_store.rs:903` | 10.7 / 15.5 |
| Transaction index | `tx_index::replace`, `src/tx_index.rs:38` | 10.5 / 10.2 |
| Decode | `decode_window`, `core/src/window.rs:299` | 10.0 / 9.1 |
| Hot store prune | `prune_and_set_meta`, `core/src/redb_store.rs:1650` | 6.8 / 6.0 |

## Heap: top three allocation sites

A site is the innermost frame in this repository. Totals: 15.27 GB in 73.0 M allocations, 110.8 MB live at
the global peak. "Live at peak" is what the site held at that moment, not its own maximum. The two runs
agree to 0.01%.

By bytes, all three being redb pages:

| Site | Bytes | Allocations | Live at peak |
|---|---|---|---|
| `Store::prune_and_set_meta`, `core/src/redb_store.rs:1670` (`t.remove`) | 1.88 GB (12.3%) | 684,066 | 8 KB |
| `Store::commit_window_with`, `core/src/redb_store.rs:919` (`t.insert`) | 1.63 GB (10.7%) | 572,963 | 17.9 MB |
| `tx_index::replace`, `src/tx_index.rs:46` (`t.retain_in`) | 1.56 GB (10.2%) | 563,398 | 0.19 MB |

By count, which is what #3423 and #3426 can remove:

| Site | Allocations | Bytes | Live at peak |
|---|---|---|---|
| `RpcClient::send_classified`, `core/src/rpc.rs:1776` (`from_slice` into `Value`) | 9.09 M (12.4%) | 1.25 GB | 0 |
| `seal_range_inner`, `core/src/seal.rs:135` (`from_str` of stored rows into `Value`) | 8.34 M (11.4%) | 0.85 GB | 38.8 MB |
| `RpcClient::call_one`, `core/src/rpc.rs:1822` (`.cloned()` of `result`) | 7.92 M (10.8%) | 0.81 GB | 0 |

Next: `parse_b256`, `decode/src/registry.rs:1612`, 3.81 M (5.2%), a `Vec` for each 32-byte topic. By
stage, RPC is 28.1% of allocations, seal 21.3% and decode 15.4%. `seal_range_inner` is also the largest
holder at the peak (28.2 MB at its biggest single stack).

## Attack order

1. **#3426, RPC parsing.** Take `result` out of the response instead of cloning it (`rpc.rs:1822`, 10.8%
   of all allocations, a few lines). Then deserialize logs and headers into typed structs rather than
   `Value` (`rpc.rs:1776`, 12.4%).
2. **#3423, then decode.** Put the zero-alloc test on `Registry::decode` first, then replace `hex::decode`
   in `parse_b256` and `parse_address` with `hex::decode_to_slice`.
3. **#3426, pipeline.** Seal parses every stored row back into a `Value` map and then copies it into
   columns; the seal stage, Parquet writing included, is about 23% of CPU and 21% of allocations. A typed or borrowed row form is the largest single
   gain on offer. Some of the SipHash time (`sip.rs`, about 3%) is these maps.
4. **#3427, allocator, LTO, PGO: last**, so PGO trains on the code that will ship. The allocator share
   above is macOS's. Linux glibc builds already use jemalloc, so measure there before choosing.

Not covered by those three, and worth an issue of its own: the hot store. Window commit, transaction index
and prune are about 30% of CPU and 35% of allocated bytes, with separate write transactions each paying a
durable commit. `F_FULLFSYNC` is far dearer than Linux `fdatasync`, so confirm on Linux first.

#3426's skip for unmatched logs cannot be judged from this range, where every log matches. `replay.py`
has a `nomatch` corpus for it (`run.py --corpus nomatch`), which was not run here.

## Receipts

In `bench/profile-sync/receipts/`: `flamegraph.svg` (run 1), `cpu-top-run{1,2}.json`,
`dhat-summary-run{1,2}.json` (with stacks) and `time-real.json`.

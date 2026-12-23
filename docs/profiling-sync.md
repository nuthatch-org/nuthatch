# Profiling a block-range sync (#3429)

Where CPU time and heap allocations go in a backfill of real mainnet data. One run per path, so read
the percentages as a ranking, not as figures to gate on: entries a point or two apart are not
separable.

## What was run

- `nuthatch bench backfill` over [`docs/bench/nests/usdc-120`](bench/nests/usdc-120) (USDC
  `Transfer`, with block timestamps), blocks 26,680,000 to 26,682,999: 272,904 events.
- **hot**: `--window-adaptive`, decode to redb, as `dev` does by default.
- **seal**: `--seal-direct --concurrency 4`, decode to Parquet.
- Commit `b005ec5b`, provider `eth-pokt.nodies.app`, Apple M5 Pro (18 cores, 48 GB), macOS 26.5.1,
  2026-12-23. Release profile with line tables.

```sh
cargo install inferno
RPC=https://eth-pokt.nodies.app scripts/profile-sync.sh cpu
RPC=https://eth-pokt.nodies.app scripts/profile-sync.sh heap
```

CPU is `/usr/bin/sample`, folded by inferno. Heap is [dhat](https://docs.rs/dhat), which is **not** a
dependency: the script applies [`dhat.patch`](bench/3429-profile/dhat.patch) to a throwaway copy of
`HEAD`. The tables below come from `scripts/profile-summary.py`.

| | hot | seal |
| --- | --- | --- |
| wall clock ([report](bench/3429-sync-hot.json), [report](bench/3429-sync-seal.json)) | 65 s | 145 s |
| on-CPU time, approximate | 2 s | 2 s |
| heap allocated in total | 6.79 GB, 38.7 M blocks | 7.80 GB, 56.1 M blocks |
| heap at its peak | 109 MB | 90 MB |

**Against a public endpoint the sync is almost all waiting for the network.** Nothing below changes
that wall clock much; it matters for a local node or a replay, where the RPC stops being the limit.
The two wall clocks are one run each against a shared endpoint and do not compare the paths.

## CPU: top 3 hot functions

Flamegraphs: [hot](bench/3429-profile/cpu-hot.svg), [seal](bench/3429-profile/cpu-seal.svg). Full
figures: [hot](bench/3429-profile/cpu-hot.json), [seal](bench/3429-profile/cpu-seal.json).

Each sample is charged to the innermost `nuthatch` function, so a share includes what that function
calls in libraries.

| | hot | share | seal | share |
| --- | --- | --- | --- | --- |
| 1 | `redb_store::Store::commit_window_with` (redb B-tree inserts) | 13.7% | `RpcClient::send_classified` (`serde_json` parse of the response) | 14.6% |
| 2 | `RpcClient::send_classified` (`serde_json` parse of the response) | 13.0% | `registry::build_row` (decode; keccak is the largest child) | 11.4% |
| 3 | `bench::one_run` (each decoded row to a JSON string) | 12.2% | `seal::seal_range_inner` (parses those strings back, sorts, hashes) | 11.2% |

`nuthatch_seal::rows_to_batch` follows closely on the seal path at 10.8%. By leaf function alone both
paths are led by `memmove` (about 9%) and the allocator.

## Heap: top 3 allocation sites

By bytes allocated over the run. Full figures, including by block count and at the peak:
[hot](bench/3429-profile/heap-hot.json), [seal](bench/3429-profile/heap-seal.json).

| hot | what | share |
| --- | --- | --- |
| `core/src/redb_store.rs:919` | redb `insert` in the window commit; also 85% of the peak | 24.5% |
| `core/src/rpc.rs:1776` | the response parsed into a `serde_json::Value` tree | 15.4% |
| `decode/src/registry.rs:698` | `DecodedRow::to_json` building a map per row | 10.3% |

| seal | what | share |
| --- | --- | --- |
| `core/src/rpc.rs:1776` | the response parsed into a `serde_json::Value` tree | 15.1% |
| `seal_range_inner` (`core/src/seal.rs`) | each staged row's JSON parsed again; also 47% of the peak | 12.4% |
| `decode/src/registry.rs:698` | `DecodedRow::to_json` building a map per row | 10.1% |

## What this points at

Neither is fixed here.

1. **`core/src/rpc.rs:1822` clones the whole result** out of the response it has just parsed, then
   drops the original. It is 17% of allocated blocks on the hot path and 13% on the seal path, and
   the same clone and drop show in the seal CPU profile. Taking the value by move removes both.
2. **The seal path round-trips every row through JSON**: map, string (`src/indexer.rs:4197`), map
   again in `seal_range_inner`, then Arrow.

## Limits

- One contract and one event type. A wide-ABI or factory nest will rank differently.
- `bench backfill` has its own hot-store loop. It shares the decode, RPC and store code with `dev`,
  but `dev`'s tip following, views and serving are not in this profile.
- macOS and the system allocator. Linux builds use jemalloc, so allocator time will differ; the
  allocation counts should not.
- On macOS `bench backfill` measures its RSS by spawning `ps` every 120 ms. That was 42% of the hot
  run's samples and 67% of the seal run's, and is left out of every figure here. It
  also sits inside `peak RSS` and wall clock on macOS. Linux reads `/proc` instead.

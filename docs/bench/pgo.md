# Profile-guided release builds (#3427)

`scripts/pgo-build.sh` (or `yatr run pgo-build`) makes a PGO build of the `dist` profile. It is
opt-in: the release workflow does not use it.

```bash
rustup component add llvm-tools-preview   # for llvm-profdata
scripts/pgo-build.sh                      # cargo flags pass through, e.g. --features graph
# binary: target/pgo/build/<host>/dist/nuthatch
```

It builds an instrumented binary, trains it offline against `fixture-rpc footprint` (both backfill
paths, `bench query`, one `GROUP BY` through `sql`), merges the counters and builds again.

## Measured

2026-12-23, `1149795f`, Apple M5 Pro (18 cores, 48 GB), macOS 26.5.1, rustc 1.95.0. `dist` against
`dist` with PGO. Median of 6 alternating rounds (each backfill figure is itself a median of 3 runs),
with the range of the 6. The machine was not quiet (load average about 5).

| Measure | `dist` | `dist` + PGO | Change |
| --- | --- | --- | --- |
| backfill ev/s, seal-direct, concurrency 4 | 92,519 (92,074-95,608) | 99,124 (85,664-106,233) | +7.1% |
| backfill ev/s, hot store | 13,003 (12,628-13,324) | 13,264 (12,805-13,747) | +2.0% |
| backfill ev/s, seal-direct, 16 logs/block † | 101,282 (98,278-102,213) | 108,933 (91,607-114,444) | +7.6% |
| entity point-read p50, µs | 0.54 (0.54-0.54) | 0.50 (0.46-0.54) | -7.4% |
| `/sql` `count(*)` p50, ms | 126.1 (123.0-130.6) | 123.2 (119.9-141.1) | -2.3% |
| `/sql` group-by p50, ms † | 128.7 (128.0-131.0) | 125.8 (122.5-146.7) | -2.2% |
| `/sql` self-join p50, ms † | 131.2 (129.8-135.1) | 129.6 (121.8-143.4) | -1.2% |
| `/sql` window p50, ms † | 134.6 (132.5-151.6) | 131.7 (129.4-164.4) | -2.1% |
| binary size, bytes | 108,369,984 | 88,507,072 | -18% |

† Not part of the training run.

## Reading it

- **The size is the clear result.** The speed gains are small, and every PGO range overlaps or
  nearly overlaps the baseline's. Treat the SQL figures as no change.
- The chain is synthetic: one contract, one `Transfer` event, served from the same machine. The †
  rows vary density and SQL shape, not ABI or event variety.
- Only Rust is profiled. C dependencies (mimalloc, zstd, ring) are built as before.
- Linux, which most operators run, was not measured. Nor was RSS under PGO, which the footprint
  budget would have to see before PGO shipped.

## Not in the release workflow

Shipping it is a separate decision. It would cost a second fat-LTO build per matrix leg (the arm64
Linux link already needs swap), the cross-compiled `x86_64-apple-darwin` leg cannot run its own
training binary on an Intel host, and the footprint gates build the thin `release` profile, so
nothing in CI measures the binary that would ship. To settle it: repeat the table on the Linux
runners, add the RSS figures, and train on recorded mainnet traffic with a wider ABI.

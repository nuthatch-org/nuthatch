# Contributing to log decoding

Start with the [three-number decode receipt (#3464)](https://github.com/nuthatch-org/nuthatch/issues/3464)
or browse [open good first issues for decode or Blood](https://github.com/nuthatch-org/nuthatch/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22+%28decode+OR+Blood%29).

## Follow a log

1. [`decode/src/abi.rs`](../decode/src/abi.rs) parses the contract's JSON ABI.
   For a concrete event, follow `decodes_real_usdc_transfer` in the registry tests.
2. In [`decode/src/registry.rs`](../decode/src/registry.rs), `DecodeRegistry::decode`
   selects an event by topic zero and emitter address. An unmatched log returns `Ok(None)`.
3. `build_row` parses the topics and data using [`decode/src/fast_hex.rs`](../decode/src/fast_hex.rs).
   `decode_fixed` handles 32-byte topics and 20-byte addresses. `decode_vec` handles
   variable-length data. Back in `build_row`, `decode_log_parts` unpacks indexed fields
   from the topics and non-indexed fields from the data to build a `DecodedRow`.

## Check the output and refresh a receipt

From the repository root on Linux, run the [decode workload](../perfgate/src/workload.rs)
and compare the printed SHA-256 with `output_sha256` in [decode.json](../bench/receipts/decode.json).

```sh
cargo run --release --locked --manifest-path perfgate/Cargo.toml -- run decode
```

This hashes the serialized rows from 5,000 ERC-20 Transfer logs. For an optimization,
stop and investigate any hash change before refreshing the baseline.

To count instructions with Valgrind's Callgrind, start with a clean receipts directory.
Use aarch64 Ubuntu 24.04 with the versions in the receipt to reproduce CI.

```sh
cargo run --release --locked --manifest-path perfgate/Cargo.toml -- record target/perf-receipts
git diff -- bench/receipts/
```

`record` writes **both decode and seal** to `target/perf-receipts/` and overwrites
both JSON files in `bench/receipts/`. Review the diff and commit only intended changes.
On another architecture, take `decode.json` from CI's `perf-receipts` artifact for
the [baseline](../bench/receipts/README.md). Local instruction counts won't match.

## Trying a Blood kernel

Keep the C FFI implementation opt-in and the Rust decoder available as the default
and reference. Run both on identical inputs in a differential test. Compare serialized
rows bit for bit and check that malformed hex, truncated data and unmatched events
produce the same errors or skipped logs. The Transfer workload alone misses those cases.

Compare release builds with and without the kernel on the same host and workload.
Report binary bytes, peak RSS and logs per second. Callgrind counts instructions,
so measure throughput separately. Keep the kernel only if output stays identical
and the binary shrinks, peak RSS falls or decoding gets faster.

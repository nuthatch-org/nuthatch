# Contributing to decode and Blood kernels

Start with [the three-number decode receipt (#3464)](https://github.com/nuthatch-org/nuthatch/issues/3464),
a good first issue. [The optional Blood kernel (#3463)](https://github.com/nuthatch-org/nuthatch/issues/3463)
uses those measurements. See also [open decode good first issues](https://github.com/nuthatch-org/nuthatch/issues?q=is%3Aopen+is%3Aissue+label%3A%22good+first+issue%22+decode).

## Follow one log

1. [abi.rs](../decode/src/abi.rs) parses the contract's ABI JSON. Change this for input quirks
   such as a missing `anonymous` field.
2. In [registry.rs](../decode/src/registry.rs), `DecodeRegistry::decode` matches the first topic
   and emitting address to an event. `build_row` passes the topics (indexed arguments after
   topic zero) and data (non-indexed arguments) to Alloy's `decode_log_parts`, then builds a
   `DecodedRow`.
3. For the hex conversion inside that path, see [fast_hex.rs](../decode/src/fast_hex.rs).
   `decode_fixed` handles 32-byte topics and 20-byte addresses. `decode_vec` handles log data.

## Check the output and refresh the receipt

From the repository root on Linux, run the [decode case](../perfgate/src/workload.rs) without
Valgrind. It prints the SHA-256 of the output for 5,000 ERC-20 Transfer logs. Compare it with
`output_sha256` in [decode.json](../bench/receipts/decode.json).

```sh
cargo run --release --locked --manifest-path perfgate/Cargo.toml -- run decode
```

For instruction counts, use aarch64 Ubuntu 24.04 with Valgrind (Callgrind) and the pinned Rust
toolchain. Run the gate first. It fails on any output change or an instruction increase over 2%.

```sh
cargo run --release --locked --manifest-path perfgate/Cargo.toml -- check target/perf-receipts
```

To refresh an intentional change, start with a clean receipt directory in Git and run:

```sh
cargo run --release --locked --manifest-path perfgate/Cargo.toml -- record target/perf-receipts
git diff -- bench/receipts/
```

`record` writes **both decode and seal** to `target/perf-receipts/` and `bench/receipts/`.
On other architectures, take `decode.json` from CI's `perf-receipts` artifact and copy it to
`bench/receipts/decode.json`. Commit only intended [receipt changes](../bench/receipts/README.md)
and explain the count difference in the PR.

## Test a Blood kernel

Keep the C FFI opt-in. The default build must still work with Rust alone. Feed both paths the
same valid and malformed inputs, including mixed-case hex, wrong widths and invalid digits.
Require bit-for-bit identical bytes and rows, and the same rejection behavior. A changed output
hash disqualifies an optimization.

Compare release builds with and without the kernel on the same host and workload. Report binary
size, peak RSS and logs per second. Keep the kernel only if it reduces size or peak RSS or
increases throughput with unchanged output. Callgrind counts instructions, so measure these
three numbers separately.

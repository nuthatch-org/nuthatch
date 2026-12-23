# Performance receipts

One JSON file per case in `perfgate/`: the instructions callgrind counted, the calls it saw into the C
allocator, and the sha256 of what the code produced. CI's `instruction-count perf gate` job fails when
instructions rise by more than 3%, allocations rise at all, or an output changes at all. A fall passes,
with a notice to refresh the receipt (for instructions, past the same 3%).

| Case | Counted |
| --- | --- |
| `decode` | 5,000 ERC-20 `Transfer` logs through `DecodeRegistry::decode` |
| `seal` | those rows, reversed, through `seal_rows` to Parquet bytes |

This is a gate on CPU work in those two paths. It says nothing about I/O, memory or wall time, which
the footprint, point-read and tip-lag jobs cover.

`docs/comparison-time-to-first-query/harness/run-envio.sh` writes `ttfq-envio.json` here in the same
shape, with `instructions` and `allocations` null: it records wall time, and its checksum covers the
event counts. The gate does not read it. The script refuses to overwrite a receipt whose counts differ.

## Refreshing a receipt

When the change in cost or output is intended, take the `perf-receipts` artifact from the CI run and
commit its files here. On an aarch64 Ubuntu 24.04 machine with valgrind, this does the same:

```sh
cargo run --release --locked --manifest-path perfgate/Cargo.toml -- record target/perf-receipts
```

Counts from another architecture are refused. A toolchain, valgrind or runner image bump can move
them without any code change; refresh in the same PR and say why.

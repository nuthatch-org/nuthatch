# Performance receipts

One JSON file per case in `perfgate/`: the instructions callgrind counted, and the sha256 of what the
code produced. CI's `instruction-count perf gate` job fails when a count rises by more than 2% or an
output changes at all. A fall of more than 2% passes with a notice to refresh the receipt.

| Case | Counted |
| --- | --- |
| `decode` | 5,000 ERC-20 `Transfer` logs through `DecodeRegistry::decode` |
| `nomatch` | 5,000 logs, 50 of them ours, the rest an unknown event or another contract's `Transfer` |
| `seal` | those rows, reversed, through `seal_rows` to Parquet bytes |

This is a gate on CPU work in those two paths. It says nothing about I/O, memory or wall time, which
the footprint, point-read and tip-lag jobs cover.

## Refreshing a receipt

When the change in cost or output is intended, take the `perf-receipts` artifact from the CI run and
commit its files here. On an aarch64 Ubuntu 24.04 machine with valgrind, this does the same:

```sh
cargo run --release --locked --manifest-path perfgate/Cargo.toml -- record target/perf-receipts
```

Counts from another architecture are refused. A toolchain, valgrind or runner image bump can move
them without any code change; refresh in the same PR and say why.

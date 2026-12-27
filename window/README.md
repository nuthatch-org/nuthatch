# Fetch window boundaries

The indexer uses this crate to decide where the next fetch starts and which
blocks must wait for a final refetch before sealing. Cargo and Rattle compile
the same arithmetic in `src/tail.rs` through separate crate roots.

From the repository root, run

```sh
cargo test --locked --manifest-path window/Cargo.toml
RATTLE_ROOT=/absolute/path/to/rattle/rattle ./window/parity.sh
```

The second command needs a bootstrapped Rattle checkout with `build/rattle`
and `library/` under `RATTLE_ROOT`. Tested with revision
`3237c1496bb7566637d2bacf51c67d8c984d4e56` on Linux x86-64.
The script builds the Rattle library and driver together with `--unproved`.
It checks executable outputs only. It does not check a theorem.

The Rust driver checks the Cargo library against the original two-block
formulas. The Rattle driver emits the same columns (cursor, range floor,
fetch start, hold before and after the final pass). The script compares
every row for 81 boundary pairs and three pairs per seeded xorshift draw.

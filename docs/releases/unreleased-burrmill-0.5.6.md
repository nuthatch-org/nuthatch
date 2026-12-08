<!-- Draft fragment for the next release's notes (fold into docs/releases/vX.Y.Z.md when that release is cut, then delete this file). -->

## SQL engine (Burrmill 0.5.3 to 0.5.6)

- **Receipts made on older engine releases stop verifying.** Burrmill's rule is that a receipt verifies only on the release that made it, and its engine string changes every release. A receipt made on Burrmill 0.5.3 or earlier does not verify on 0.5.6 (Burrmill 0.5.4 notes: "Receipts made on 0.5.3 do not verify on 0.5.4"; 0.5.5 and 0.5.6 each change the engine string again). Re-run the statement on this release to get a receipt that verifies here. Statements, inputs and answers are unchanged by the engine string. Signed `nuthatch evidence make` bundles do not record the engine version and are not affected.
- **More of DuckDB's behaviour.** Casts, window frames and named windows, CTEs, INTERVAL ordering and several list functions now follow DuckDB 2.0.1; a statement that answered wrongly before may now be refused with DuckDB's own error. Wrong answers in DuckDB's sqllogictest suite fall from 376 (0.5.3) to 229 (0.5.6).
- **Deterministic mode refuses more.** A `LIMIT` over a `UNION` whose branch holds a cast that can fail, or exact integer or DECIMAL arithmetic, is refused at every thread count. Deterministic mode is not claimed to be repeatable for every statement.
- **Faster top-N per key.** A correlated top-N list subquery for a constant or filtered outer key ranks only that key's rows.
- The Burrmill pin moves from v0.5.3 to v0.5.6. No nuthatch version, storage format, NID or sealed segment changes.

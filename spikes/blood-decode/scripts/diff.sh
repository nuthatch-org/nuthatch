#!/usr/bin/env bash
# Differential test: Nuthatch decoder vs Rust flat vs Blood vs Rattle, on a corpus and on edge cases.
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
OUT=${OUT:-$here/out}
CORPUS=${1:?usage: diff.sh CORPUS}
REG=$here/fixtures/registry.txt
"$OUT/harness" edges "$OUT/edges.txt" "$REG"
for c in "$OUT/edges.txt" "$CORPUS"; do
  echo "== $(basename "$c"): $(wc -l <"$c") logs, sha256 $(sha256sum "$c" | cut -c1-64)"
  dumps=()
  for p in dec-blood dec-blood-bf dec-rattle dec-rattle-autovec dec-rattle-literal; do
    "$OUT/$p" "$c" "$REG" 1 "$OUT/$p.bin" >/dev/null
    dumps+=("$p.bin")
  done
  for h in harness harness-autovec-v3 harness-lut-v3 harness-literal-v3; do
    echo "-- $h: Nuthatch decoder vs this Rust kernel build, plus every dump"
    (cd "$OUT" && "./$h" diff "$c" "$REG" "${dumps[@]}")
  done
done

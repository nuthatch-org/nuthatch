#!/usr/bin/env bash
# #3429: profile a real block-range backfill on both storage paths. macOS only (uses `sample`).
#
#   RPC=<url> scripts/profile-sync.sh cpu     # CPU flamegraphs
#   RPC=<url> scripts/profile-sync.sh heap    # dhat heap profiles
#
# Env: RPC (required), FROM, TO, OUT (target/profile), INFERNO (a dir holding the inferno binaries,
# `cargo install inferno`; default: PATH).
set -euo pipefail

mode="${1:-}"
[[ "$mode" == cpu || "$mode" == heap ]] || { echo "usage: $0 cpu|heap" >&2; exit 2; }
: "${RPC:?set RPC to a mainnet endpoint}"
FROM="${FROM:-26680000}"
TO="${TO:-26682999}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${OUT:-$ROOT/target/profile}"
NEST="$ROOT/docs/bench/nests/usdc-120"
mkdir -p "$OUT"
# The URL may carry a key: keep it out of argv.
export NUTHATCH_RPC="$RPC"

flags_for() {
  case "$1" in
    hot) echo "--window-adaptive" ;;            # `nuthatch dev`'s default: decode -> redb
    seal) echo "--seal-direct --concurrency 4" ;; # decode -> Parquet
  esac
}

# Only ever called in a subshell: `exec` makes `$!` nuthatch itself, which is what `sample` needs.
bench() { # <binary> <path> <report>
  # shellcheck disable=SC2046
  exec "$1" bench backfill --dir "$NEST" --from "$FROM" --to "$TO" --runs 1 \
    $(flags_for "$2") --out "$3"
}

if [[ "$mode" == cpu ]]; then
  CARGO_PROFILE_RELEASE_STRIP=false CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
    cargo build --manifest-path "$ROOT/Cargo.toml" --release --locked --bin nuthatch
  bin="$ROOT/target/release/nuthatch"
  inferno="${INFERNO:+$INFERNO/}"
  for path in hot seal; do
    bench "$bin" "$path" "$OUT/sync-$path.json" &
    pid=$!
    sample "$pid" 3600 1 -mayDie -file "$OUT/$path.sample.txt" >/dev/null
    wait "$pid"
    "${inferno}inferno-collapse-sample" "$OUT/$path.sample.txt" >"$OUT/$path.folded"
    "$ROOT/scripts/profile-summary.py" cpu "$OUT/$path.folded" --on-cpu "$OUT/$path.oncpu.folded" \
      >"$OUT/cpu-$path.json"
    "${inferno}inferno-flamegraph" --title "nuthatch backfill ($path), on-CPU samples" \
      --minwidth 0.5 "$OUT/$path.oncpu.folded" >"$OUT/cpu-$path.svg"
  done
else
  # dhat is not a dependency of nuthatch: it is patched into a throwaway copy of HEAD.
  copy="$(mktemp -d)"
  trap 'rm -rf "$copy"' EXIT
  git -C "$ROOT" archive HEAD | tar -x -C "$copy"
  patch -d "$copy" -p1 <"$ROOT/docs/bench/3429-profile/dhat.patch"
  CARGO_TARGET_DIR="$ROOT/target/dhat" \
    cargo build --manifest-path "$copy/Cargo.toml" --release --bin nuthatch
  for path in hot seal; do
    mkdir -p "$OUT/dhat-$path"
    # dhat writes dhat-heap.json into the working directory.
    (cd "$OUT/dhat-$path" && bench "$ROOT/target/dhat/release/nuthatch" "$path" report.json)
    "$ROOT/scripts/profile-summary.py" heap "$OUT/dhat-$path/dhat-heap.json" >"$OUT/heap-$path.json"
  done
fi
echo "wrote $OUT"

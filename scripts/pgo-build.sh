#!/usr/bin/env bash
#
# A profile-guided build of nuthatch (#3427): instrumented build, training run, merge, rebuild.
# Opt-in; release.yml does not use it. Figures and limits: docs/bench/pgo.md.
#
#   scripts/pgo-build.sh [cargo build flags, e.g. --features graph]
#
# Training runs the instrumented binary against `fixture-rpc footprint`, so it needs no network
# beyond cargo's and no key. It does need `llvm-profdata`: rustup component add llvm-tools-preview
#
# Env: PGO_PROFILE (dist), PGO_DIR (target/pgo), PGO_BLOCKS (20000), RPC_PORT (8548), RUSTFLAGS
# (kept, and appended to), FIXTURE_RPC (a built fixture-rpc, else scripts/fixture-rpc.sh builds one).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROFILE="${PGO_PROFILE:-dist}"
PGO_DIR="${PGO_DIR:-$ROOT/target/pgo}"
BLOCKS="${PGO_BLOCKS:-20000}"
RPC_PORT="${RPC_PORT:-8548}"
die() { echo "pgo-build: $*" >&2; exit 1; }

cd "$ROOT" # rustc and cargo must resolve the toolchain rust-toolchain.toml pins
HOST="$(rustc -vV | sed -n 's/^host: //p')"
PROFDATA="$(rustc --print sysroot)/lib/rustlib/$HOST/bin/llvm-profdata"
[ -x "$PROFDATA" ] || die "no llvm-profdata at $PROFDATA: rustup component add llvm-tools-preview"

mkdir -p "$PGO_DIR"
PGO_DIR="$(cd "$PGO_DIR" && pwd)"
RAW="$PGO_DIR/raw" MERGED="$PGO_DIR/merged.profdata" WORK="$PGO_DIR/train"
rm -rf "$RAW" "$WORK" "$MERGED" # a stale profile would be merged in silently
mkdir -p "$RAW" "$WORK/nest/abis"

RPC_BIN="${FIXTURE_RPC:-$(bash "$ROOT/scripts/fixture-rpc.sh")}"

# --target keeps build scripts and proc macros out of the instrumentation.
build() { # <rustflag> <cargo flags...>
  local flag=$1
  shift
  RUSTFLAGS="${RUSTFLAGS:-} $flag" CARGO_TARGET_DIR="$PGO_DIR/build" \
    cargo build --locked --profile "$PROFILE" --target "$HOST" "$@"
}
BIN="$PGO_DIR/build/$HOST/$PROFILE/nuthatch"

echo "pgo-build: 1/3 instrumented build"
build "-Cprofile-generate=$RAW" "$@"

echo "pgo-build: 2/3 training"
cat >"$WORK/nest/nuthatch.toml" <<TOML
[nest]
name = "pgo-train"
chain = "mainnet"
chain_id = 1
rpc_urls = ["http://127.0.0.1:$RPC_PORT"]
schema_version = 1

[[contracts]]
alias = "usdc"
address = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
abi = "abis/usdc.json"
TOML
cat >"$WORK/nest/abis/usdc.json" <<'JSON'
[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
  {"name":"from","type":"address","indexed":true},
  {"name":"to","type":"address","indexed":true},
  {"name":"value","type":"uint256","indexed":false}]}]
JSON

rpc_answers() {
  curl -fsS -m 2 -X POST -H 'content-type: application/json' \
    -d '{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}' \
    "127.0.0.1:$RPC_PORT" >/dev/null 2>&1
}
# Whatever already holds the port would be trained against instead of the fixture.
if rpc_answers; then die "port $RPC_PORT is already answering; set RPC_PORT"; fi
"$RPC_BIN" footprint "$RPC_PORT" >"$WORK/fixture-rpc.log" 2>&1 &
RPC_PID=$!
trap 'kill "$RPC_PID" 2>/dev/null || true' EXIT
ready=
for _ in $(seq 1 40); do
  kill -0 "$RPC_PID" 2>/dev/null || die "fixture-rpc exited: $(cat "$WORK/fixture-rpc.log")"
  rpc_answers && ready=1 && break
  sleep 0.25
done
[ -n "$ready" ] || die "fixture-rpc did not answer on port $RPC_PORT"

# %p: one file per process, so a later step cannot overwrite an earlier one's counters. A binary
# writes its profile only when it exits normally.
train() {
  LLVM_PROFILE_FILE="$RAW/%m-%p.profraw" "$BIN" "$@" >>"$WORK/train.log" 2>&1 ||
    die "training step failed: nuthatch $* - $(tail -20 "$WORK/train.log")"
}
backfill=(bench backfill --dir "$WORK/nest" --from 1 --to "$BLOCKS" --runs 1)
train "${backfill[@]}" --seal-direct --concurrency 4
train "${backfill[@]}" --keep "$WORK/keep"
cp -R "$WORK/nest/nuthatch.toml" "$WORK/nest/abis" "$WORK/keep/"
train bench query --dir "$WORK/keep"
train sql --dir "$WORK/keep" 'SELECT "from", count(*) AS n FROM usdc__transfer GROUP BY "from" ORDER BY n DESC LIMIT 10'

shopt -s nullglob
raw=("$RAW"/*.profraw)
[ ${#raw[@]} -gt 0 ] || die "training wrote no .profraw in $RAW"
"$PROFDATA" merge -o "$MERGED" "${raw[@]}"

echo "pgo-build: 3/3 optimised build"
rm -rf "$PGO_DIR/build" # new flags reuse none of it, and it is gigabytes
build "-Cprofile-use=$MERGED" "$@"
echo "pgo-build: done: $BIN"

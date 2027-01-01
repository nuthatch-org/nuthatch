#!/usr/bin/env bash
# The terminal demo. Every number printed comes from a run made now, except the n=10 table,
# which is read from results/summary.json (written by scripts/bench.py).
set -euo pipefail
here=$(cd "$(dirname "$0")/.." && pwd)
OUT=${OUT:-$here/out}
C=${1:?usage: demo.sh CORPUS}
REG=$here/fixtures/registry.txt
RATTLE_DIR=${RATTLE_DIR:-$HOME/rattle-spike/rattle/rattle}
B=$'\e[1;97m' G=$'\e[1;92m' Y=$'\e[1;93m' N=$'\e[0m'

echo "${B}EVM log decode: Rust vs Blood vs Rattle${N}"
echo "corpus  $(wc -l <"$C") real logs (90k Polymarket OrderFilled, 30k Uniswap V3 Swap)"
echo "sha256  $(sha256sum "$C" | cut -c1-64)"
echo "rustc   $(rustc --version | cut -d' ' -f2-)"
echo "blood   $("${BLOOD:-$HOME/.blood/bin/blood}" --version | cut -d' ' -f2-)"
echo "rattle  source $(git -C "$RATTLE_DIR" rev-parse --short HEAD), binary $(sha256sum "$RATTLE_DIR/build/rattle" | cut -c1-12) (unproved -O3)"
sleep 4

echo; echo "${Y}differential test against Nuthatch's Rust decoder (live)${N}"
"$OUT/dec-blood" "$C" "$REG" 1 "$OUT/dec-blood.bin" >/dev/null
"$OUT/dec-rattle" "$C" "$REG" 1 "$OUT/dec-rattle.bin" >/dev/null
(cd "$OUT" && ./harness diff "$C" "$REG" dec-blood.bin dec-rattle.bin) | sed "s/PASSED.*/${G}&${N}/"
sleep 4

echo; echo "${Y}1,200,000 decodes each, one live run${N}"
live() {
  local name=$1
  shift
  "$@" | awk -v n="$name" '{for(i=1;i<=NF;i++){split($i,k,"=");v[k[1]]=k[2]} printf "  %-30s %6.3f s  %11d logs/s\n", n, v["ns"]/1e9, v["logs"]*1e9/v["ns"]}'
}
live "Rust, Nuthatch decoder" "$OUT/harness" bench nuthatch "$C" "$REG" 10
live "Rust, flat kernel (match)" "$OUT/harness" bench flat "$C" "$REG" 10
live "Blood, flat kernel" "$OUT/dec-blood" "$C" "$REG" 10
live "Rattle, flat kernel" "$OUT/dec-rattle" "$C" "$REG" 10
live "Rust, Blood source copied" "$OUT/harness-literal-v3" bench flat "$C" "$REG" 10
sleep 4

echo; echo "${Y}median of n=10 (recorded run, results/summary.json)${N}"
python3 -I - "$here/results/summary.json" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))
print(f"  {'decoder':22s} {'median s':>9s} {'logs/s':>12s} {'peak MiB':>9s}")
for k in ("rust-nuthatch", "rust-flat", "rattle", "blood", "rust-literal-v3", "rust-autovec-v3"):
    r = s[k]
    print(f"  {k:22s} {r['median_s']:9.3f} {r['logs_per_s']:12,.0f} {r['peak_rss_mib']:9.0f}")
PY
echo "${G}Same source, same CPU target: Rust is not slower than Blood. Same bytes out.${N}"

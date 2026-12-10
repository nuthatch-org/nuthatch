#!/usr/bin/env bash
# Index a token's recent Transfers from public RPCs, then answer questions with SQL.
#   query.sh prepare <token|SYMBOL> [days=7]   index the window, print schema + views + the default answer (top accumulators by net_position)
#   query.sh sql "<SELECT ...>"                run SQL you wrote against the prepared nest (prints a table)
#   query.sh stop                              stop the nest
#   query.sh <token|SYMBOL> [days]             same as prepare
#   query.sh prepare polymarket <market-slug|condition-id> [hours=24]   Polymarket (Polygon): biggest buyers before the price jump
#   query.sh buyers polymarket [hours-before] [outcome=<name>]          re-rank the prepared Polymarket market
#   query.sh alert polymarket <market> --min-usd N [--since BLOCK]      new bets over N by fresh wallets since the cursor
# Chain: Ethereum mainnet (tokens), Polygon (polymarket). Tokens: keyless public RPCs. Polymarket: bring NUTHATCH_POLYGON_RPC or ALCHEMY_API_KEY. State lives in $NUTHATCH_SKILL_DIR (default ~/.nuthatch-skill).
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
here=$(cd "$(dirname "$0")" && pwd)
base=${NUTHATCH_SKILL_DIR:-$HOME/.nuthatch-skill}; nest=$base/nest; port=${NUTHATCH_PORT:-18701}
cmd=${1:-}; [ -n "$cmd" ] || { sed -n 2,10p "$0"; exit 1; }
case "$cmd" in
  sql)  shift; [ -d "$nest" ] || { echo "no nest yet: run query.sh prepare <token> first"; exit 1; }
        cd "$nest"; exec nuthatch sql --url "http://127.0.0.1:$port" "$1" ;;
  stop) [ -d "$nest" ] && (cd "$nest" && nuthatch stop 2>&1 || true); exit 0 ;;
  buyers|alert) [ "${2:-}" = polymarket ] || { echo "usage: query.sh $cmd polymarket ..."; exit 1; }
        shift 2; exec bash "$here/polymarket/pm.sh" "$cmd" "$@" ;;
  prepare) shift; [ "${1:-}" = polymarket ] && { shift; exec bash "$here/polymarket/pm.sh" prepare "$@"; } ;;
esac
tok=${1:?token address or symbol}; days=${2:-7}
case "$(echo "$tok" | tr a-z A-Z)" in   # a few well-known mainnet tokens; anything else: pass the 0x address
  PEPE) tok=0x6982508145454Ce325dDbE47a25d4ec3d2311933;;
  SHIB) tok=0x95aD61b0a150d79219dCF64E1E6Cc01f0B64C4cE;;
  WETH) tok=0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2;;
  USDC) tok=0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48;;
  USDT) tok=0xdAC17F958D2ee523a2206206994597C13D831ec7;;
  LINK) tok=0x514910771AF9Ca656af840dff83E8264EcF986CA;;
  UNI)  tok=0x1f9840a85d5aF5bf1D1762F925BDADdC4201F984;;
esac
[[ "$tok" =~ ^0x[0-9a-fA-F]{40}$ ]] || { echo "unknown token '$tok': pass a 0x address"; exit 1; }
blocks=$((days*7200)); now(){ perl -MTime::HiRes=time -e 'printf "%d\n", time*1000'; }; T0=$(now)
[ -d "$nest" ] && (cd "$nest" && nuthatch stop >/dev/null 2>&1 || true)
# Only ever delete what this script creates: the nest subdir and its own logs, never $base itself.
case "${base%/}" in ""|/|"${HOME%/}") echo "refusing: NUTHATCH_SKILL_DIR='$base' is empty, / or \$HOME"; exit 1;; esac
rm -rf "$nest"; rm -f "$base"/init.log "$base"/schema.log "$base"/dev.out; mkdir -p "$nest"; cd "$nest"
echo "indexing $tok, last $days days ($blocks blocks), public RPCs"
nuthatch init "$tok" --chain mainnet > "$base/init.log" 2>&1 || { tail -5 "$base/init.log"; exit 1; }
echo 'events = ["Transfer"]' >> nuthatch.toml
alias=$(awk -F'"' '/^alias/{print $2; exit}' nuthatch.toml); table="${alias}__transfer"
for f in "$here"/views.tmpl/*.sql.tmpl; do sed "s/@TABLE@/$table/g" "$f" > "views/$(basename "${f%.tmpl}")"; done
nuthatch schema > "$base/schema.log" 2>&1 || true
nuthatch dev --detach --seal-direct --concurrency 8 --backfill "$blocks" --listen 127.0.0.1:$port > "$base/dev.out" 2>&1 || { tail -5 "$base/dev.out"; exit 1; }
rpc=${NUTHATCH_RPC:-https://mainnet.gateway.tenderly.co}
tip=$(curl -s -X POST -H 'content-type: application/json' --data '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}' "$rpc" | jq -r .result); tip=$((tip))
# decimals() (selector 0x313ce567) from the same RPC; fall back to 18 if the call fails or looks wrong.
dec=$(curl -s -X POST -H 'content-type: application/json' --data "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"eth_call\",\"params\":[{\"to\":\"$tok\",\"data\":\"0x313ce567\"},\"latest\"]}" "$rpc" | jq -r '.result // empty' 2>/dev/null || true)
if [[ "$dec" =~ ^0x0*([0-9a-fA-F]{1,2})$ ]] && [ $((16#${BASH_REMATCH[1]})) -le 36 ]; then dec=$((16#${BASH_REMATCH[1]})); else dec=18; fi
scale=1$(printf '%0*d' "$dec" 0); [ "$dec" -eq 0 ] && scale=1
s=$(now)
while :; do   # caught up = provenance.as_of within 100 blocks of the tip seen at start
  a=$(curl -sf -G "http://127.0.0.1:$port/sql" --data-urlencode "q=select count(*) n from \"$table\"" 2>/dev/null || true)
  if [ -n "$a" ] && [ "$(jq '.provenance.as_of // 0' <<<"$a")" -ge $((tip-100)) ]; then break; fi
  [ $(( $(now) - s )) -gt 240000 ] && { echo "backfill cap (240s) hit; try fewer days"; nuthatch stop >/dev/null 2>&1; exit 2; }
  sleep 0.25
done
echo "indexed $(jq '.rows[0].n' <<<"$a") Transfer rows in $(( ($(now)-T0)/1000 )) s"
cat <<EOT

TABLE   "$table"  columns: block_number, block_timestamp (unix s), "from", "to" (double-quote these), value_dec, value_overflow
VIEWS   net_position(addr, net_raw)   received minus sent in the window = "accumulated" (not a balance)
NOTES   *_raw are exact decimal text: ORDER BY CAST(net_raw AS DECIMAL(38,0)). Divide by 10^decimals (this token: $dec) for tokens.
        "accumulated" = received minus sent; routers/pools/exchanges appear too. Window is $days days, not full history.
        Write ONE read-only SELECT, run: $here/query.sh sql "<SELECT ...>"

DEFAULT ANSWER: top 10 accumulators (net_position) in the window
EOT
"$here/query.sh" sql "SELECT addr, CAST(CAST(net_raw AS DECIMAL(38,0))/$scale AS BIGINT) AS net_tokens FROM net_position ORDER BY CAST(net_raw AS DECIMAL(38,0)) DESC LIMIT 10" || true
echo "PASTE-TO-ANSWER $(( ($(now)-T0)/1000 )) s"

#!/usr/bin/env bash
# Index a token's recent Transfers from public RPCs, then answer questions with SQL.
#   query.sh prepare <token|SYMBOL|0xContract> [days=7] [chain=mainnet] [events=Transfer]
#                                              index the window, print schema (+ views and the default answer for Transfer)
#                                              chain: mainnet | arbitrum-one;  events: comma list of event names, e.g. TokensDelegated,TokensUndelegated
#   query.sh sql "<SELECT ...>"                run SQL you wrote against the prepared nest (prints a table)
#   query.sh stop                              stop the nest
#   query.sh <token|SYMBOL> [days]             same as prepare
#   query.sh prepare polymarket <market-slug|condition-id> [hours=24]   Polymarket (Polygon): biggest buyers before the price jump
#   query.sh buyers polymarket [hours-before] [outcome=<name>]          re-rank the prepared Polymarket market
#   query.sh alert polymarket <market> --min-usd N [--since BLOCK]      new bets over N by fresh wallets since the cursor
# Chains: Ethereum mainnet, Arbitrum One (tokens; keyless public RPCs), Polygon (polymarket: bring NUTHATCH_POLYGON_RPC or ALCHEMY_API_KEY). State lives in $NUTHATCH_SKILL_DIR (default ~/.nuthatch-skill).
set -euo pipefail
command -v nuthatch >/dev/null || export PATH="$PATH:$HOME/.local/bin"   # keep a nuthatch already on PATH first
here=$(cd "$(dirname "$0")" && pwd)
base=${NUTHATCH_SKILL_DIR:-$HOME/.nuthatch-skill}; nest=$base/nest; port=${NUTHATCH_PORT:-18701}
cmd=${1:-}; [ -n "$cmd" ] || { sed -n 2,12p "$0"; exit 1; }
case "$cmd" in
  sql)  shift; [ -d "$nest" ] || { echo "no nest yet: run query.sh prepare <token> first"; exit 1; }
        [ -f "$base/coverage" ] || { echo "no completed window: run query.sh prepare <token> first; partial rows are not an answer"; exit 2; }
        cat "$base/coverage"; cd "$nest"; exec nuthatch sql --url "http://127.0.0.1:$port" "$1" ;;
  stop) [ -d "$nest" ] && (cd "$nest" && nuthatch stop 2>&1 || true); exit 0 ;;
  buyers|alert) [ "${2:-}" = polymarket ] || { echo "usage: query.sh $cmd polymarket ..."; exit 1; }
        shift 2; exec bash "$here/polymarket/pm.sh" "$cmd" "$@" ;;
  prepare) shift; [ "${1:-}" = polymarket ] && { shift; exec bash "$here/polymarket/pm.sh" prepare "$@"; } ;;
esac
rm -f "$base/coverage"
tok=${1:?token address or symbol}; days=${2:-7}; chain=${3:-mainnet}; evs=${4:-Transfer}
[[ "$days" =~ ^[0-9]+$ ]] || { echo "days must be a whole number"; exit 1; }
[[ "$evs" =~ ^[A-Za-z0-9_,]+$ ]] || { echo "events: comma-separated event names, e.g. Transfer or TokensDelegated,TokensUndelegated"; exit 1; }
[ "$chain" = "arbitrum" ] && chain=arbitrum-one   # alias
snake_of(){ echo "$1" | sed -E 's/([a-z0-9])([A-Z])/\1_\2/g' | tr "[:upper:]" "[:lower:]"; }
if [ -n "${NUTHATCH_QUERY_PARSE_ONLY:-}" ]; then   # offline test hook: print the normalized chain and the per-event table suffixes
  echo "chain=$chain"; for e in ${evs//,/ }; do echo "table=x__$(snake_of "$e")"; done; exit 0
fi
case "$(echo "$tok" | tr "[:lower:]" "[:upper:]")" in   # a few well-known tokens (mainnet, plus GRT/ARB/USDC/WETH on arbitrum-one); anything else: pass the 0x address
  PEPE) tok=0x6982508145454Ce325dDbE47a25d4ec3d2311933;;
  SHIB) tok=0x95aD61b0a150d79219dCF64E1E6Cc01f0B64C4cE;;
  WETH) if [ "$chain" = "arbitrum-one" ]; then tok=0x82aF49447D8a07e3bd95BD0d56f35241523fBab1; else tok=0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2; fi;;
  USDC) if [ "$chain" = "arbitrum-one" ]; then tok=0xaf88d065e77c8cC2239327C5EDb3A432268e5831; else tok=0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48; fi;;
  USDT) tok=0xdAC17F958D2ee523a2206206994597C13D831ec7;;
  LINK) tok=0x514910771AF9Ca656af840dff83E8264EcF986CA;;
  UNI)  tok=0x1f9840a85d5aF5bf1D1762F925BDADdC4201F984;;
  ARB)  [ "$chain" = "arbitrum-one" ] && tok=0x912CE59144191C1204E64559FE8253a0e49E6548;;
  GRT)  if [ "$chain" = "arbitrum-one" ]; then tok=0x9623063377AD1B27544C965cCd7342f7EA7e88C7; else tok=0xc944E90C64B2c07662A292be6244BDf05Cda44a7; fi;;
esac
[[ "$tok" =~ ^0x[0-9a-fA-F]{40}$ ]] || { echo "unknown token '$tok': pass a 0x address"; exit 1; }
# High-volume mainnet tokens (USDC/USDT/WETH, ~600k Transfers a day) cannot finish 7 days on keyless public RPCs (measured: 1 day 151 s, 3 days 167 s, 7 days hits the 240 s cap): max 3 days unless NUTHATCH_RPC is set
if [ "$chain" = "mainnet" ] && [ -z "${NUTHATCH_RPC:-}" ] && [ "$days" -gt 3 ]; then
  case "$(echo "$tok" | tr "[:upper:]" "[:lower:]")" in 0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48|0xdac17f958d2ee523a2206206994597c13d831ec7|0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2)
    echo "high-volume token: on keyless public RPCs the window is max 3 days (7 days hits the 240 s cap). Retry with 3 or fewer, or set NUTHATCH_RPC to your own endpoint."; exit 1;; esac
fi
now(){ perl -MTime::HiRes=time -e 'printf "%d\n", time()*1000'; }   # portable ms clock (BSD date has no %3N)
case "$chain" in
  mainnet)      bpd=7200;   tol=100;  tips="https://ethereum-rpc.publicnode.com https://mainnet.gateway.tenderly.co https://eth.drpc.org";;
  # Arbitrum: ~3.7 blocks/s; keyless publicnode/drpc refuse week-old logs; the nest follows the finalized tag, ~1.8k blocks behind the tip
  arbitrum-one) bpd=322500; tol=4000; tips="https://arbitrum.gateway.tenderly.co";;
  *) echo "unsupported chain '$chain' (mainnet | arbitrum-one)"; exit 1;;
esac
blocks=$((days*bpd)); T0=$(now)
[ -d "$nest" ] && (cd "$nest" && nuthatch stop >/dev/null 2>&1 || true)
# Only ever delete what this script creates: the nest subdir and its own logs, never $base itself.
case "${base%/}" in ""|/|"${HOME%/}") echo "refusing: NUTHATCH_SKILL_DIR='$base' is empty, / or \$HOME"; exit 1;; esac
rm -rf "$nest"; rm -f "$base"/init.log "$base"/schema.log "$base"/dev.out "$base"/window_start; mkdir -p "$nest"; cd "$nest"
echo "indexing $tok on $chain, last $days days (~$blocks blocks), events $evs, public RPCs"
initrpc=(); [ "$chain" = "arbitrum-one" ] && initrpc=(--rpc "${tips%% *}")
nuthatch init "$tok" --chain "$chain" ${initrpc[@]+"${initrpc[@]}"} > "$base/init.log" 2>&1 || { tail -5 "$base/init.log"; exit 1; }
evlist=$(echo "$evs" | awk -F, '{for(i=1;i<=NF;i++) printf "%s\"%s\"", (i>1?", ":""), $i}')
echo "events = [$evlist]" >> nuthatch.toml
alias=$(awk -F'"' '/^alias/{print $2; exit}' nuthatch.toml); first_ev=${evs%%,*}
snake=$(snake_of "$first_ev")
table="${alias}__${snake}"
if [ "$first_ev" = "Transfer" ]; then   # make "Transfer" bind to the standard ERC-20 event (LINK's ABI only has the ERC-677 overload)
  abif=$(awk -F'"' '/^abi *=/{print $2; exit}' nuthatch.toml)
  fix=$("$here/erc20_transfer.sh" "${abif:-abis/none.json}" || true)
  case "$fix" in ok|injected) [ "$fix" = injected ] && echo "note: the resolved ABI had no ERC-20 Transfer(address,address,uint256); injected the standard entry";;
    *) echo "WARNING: ${fix:-could not check the ABI}. The Transfer table may not hold ERC-20 transfers; do not trust the default answer.";; esac
fi
nuthatch schema > "$base/schema.log" 2>&1 || true
if [ "$first_ev" = "Transfer" ]; then
  tev=$(jq -r --arg t "$table" '[.tables[]|select(.table==$t)|.event][0] // empty' schema.json 2>/dev/null || true)
  [ "$tev" = "Transfer(address,address,uint256)" ] || echo "WARNING: table $table is bound to '${tev:-nothing}', not the ERC-20 Transfer(address,address,uint256): it will miss almost all transfers; do not trust the default answer."
fi
# the buyers / net_position views assume Transfer columns: only install them for Transfer
if [ "$first_ev" = "Transfer" ]; then
  # the value column is named by the token's ABI (value, amount, wad, ...): the non-indexed uint256 of this table
  amt=$(jq -r --arg t "$table" '[.tables[]|select(.table==$t)|.columns[]|select(.sol_type=="uint256" and .indexed==false)][0].name // empty' schema.json 2>/dev/null || true)
  [[ "$amt" =~ ^[a-z_][a-z0-9_]*$ ]] || amt=value
  for f in "$here"/views.tmpl/*.sql.tmpl; do sed "s/@TABLE@/$table/g; s/@AMT@/$amt/g" "$f" > "views/$(basename "${f%.tmpl}")"; done
fi
# chain tip, asked BEFORE the backfill starts (a busy public RPC can rate-limit); a few RPCs, a few tries
tip=""
for _ in 1 2 3; do
  for rpc in ${NUTHATCH_RPC:-} $tips; do
    r=$(curl -s -m 5 -X POST -H 'content-type: application/json' --data '{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}' "$rpc" | jq -r '.result // empty' 2>/dev/null || true)
    case "$r" in 0x[0-9a-fA-F]*) tip=$((r)); break 2;; esac
  done
  sleep 1
done
[ -n "$tip" ] || { echo "could not read the chain tip from public RPCs; try again in a minute"; exit 2; }
nuthatch dev --detach --seal-direct --concurrency 8 --backfill "$blocks" --listen "127.0.0.1:$port" > "$base/dev.out" 2>&1 || { tail -5 "$base/dev.out"; exit 1; }
# first block this window indexes (the starter subgraph's startBlock): the backfill start, not older than the contract's start_block
wstart=$((tip-blocks)); cstart=$(awk -F'= *' '/^start_block/{print $2; exit}' nuthatch.toml)
[ -n "$cstart" ] && [ "$cstart" -gt "$wstart" ] && wstart=$cstart
echo "$wstart" > "$base/window_start"
s=$(now)
while :; do   # caught up = provenance.as_of within $tol blocks of the tip seen at start
  a=$(curl -sf -G "http://127.0.0.1:$port/sql" --data-urlencode "q=select count(*) n from \"$table\"" 2>/dev/null || true)
  if [ -n "$a" ] && [ "$(jq '.provenance.as_of // 0' <<<"$a")" -ge $((tip-tol)) ]; then break; fi
  [ $(( $(now) - s )) -gt 240000 ] && { echo "backfill cap (240s) hit; requested $days days is incomplete. Do not answer from partial rows."; printf "Retry from a fresh nest: bash %q prepare %q 1 %q %q\n" "$here/query.sh" "$tok" "$chain" "$evs"; echo "The retry covers approximately one day only, not the original window."; nuthatch stop >/dev/null 2>&1 || true; exit 2; }
  sleep 0.25
done
# decimals() (selector 0x313ce567) from the same RPC; fall back to 18 if the call fails or looks wrong.
dec=""
for rpc in ${NUTHATCH_RPC:-} $tips; do
  dec=$(curl -s -m 5 -X POST -H 'content-type: application/json' --data "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"eth_call\",\"params\":[{\"to\":\"$tok\",\"data\":\"0x313ce567\"},\"latest\"]}" "$rpc" | jq -r '.result // empty' 2>/dev/null || true)
  [ -n "$dec" ] && break
done
if [[ "$dec" =~ ^0x0*([0-9a-fA-F]{1,2})$ ]] && [ $((16#${BASH_REMATCH[1]})) -le 36 ]; then dec=$((16#${BASH_REMATCH[1]})); else dec=18; fi
scale=1$(printf '%0*d' "$dec" 0); [ "$dec" -eq 0 ] && scale=1
counts=""
for e in ${evs//,/ }; do   # one count per event, not only the first
  t="${alias}__$(snake_of "$e")"
  if [ "$t" = "$table" ]; then n=$(jq '.rows[0].n' <<<"$a")
  else n=$(curl -sf -G "http://127.0.0.1:$port/sql" --data-urlencode "q=select count(*) n from \"$t\"" 2>/dev/null | jq '.rows[0].n' 2>/dev/null || true); fi
  counts="$counts${counts:+, }${n:-?} $e"
done
echo "COVERAGE: requested $days days (~$blocks blocks); start block $wstart; indexed through $(jq -r '.provenance.as_of' <<<"$a"); reference tip $tip (tolerance $tol blocks). Approximate window, not full history." > "$base/coverage"
cat "$base/coverage"
echo "indexed $counts rows in $(( ($(now)-T0)/1000 )) s"
if [ "$first_ev" != "Transfer" ]; then
  cat <<EOT

TABLES  one per event, named "${alias}__<event in snake_case>" (first: "$table"); schema text is in $base/schema.log
NOTES   Look up the column names first: SELECT * FROM "$table" LIMIT 1.  *_dec / *_raw style amounts are exact decimal text:
        ORDER BY CAST(col AS DECIMAL(38,0)). No default views for this event. Write ONE read-only SELECT, run: $here/query.sh sql "<SELECT ...>"
EOT
  echo "PASTE-TO-ANSWER $(( ($(now)-T0)/1000 )) s"; exit 0
fi
cat <<EOT

TABLE   "$table"  columns: block_number, block_timestamp (unix s), "from", "to" (double-quote these), ${amt}_dec, ${amt}_overflow
VIEWS   buyers(buyer, transfers_in, received_raw, first_ts, last_ts)  recipients, mints excluded
        net_position(addr, net_raw)                                    received minus sent in the window (not a balance)
NOTES   *_raw are exact decimal text: ORDER BY CAST(received_raw AS DECIMAL(38,0)). Divide by 10^decimals (this token: $dec) for tokens.
        "buyer" = recipient of Transfers; routers/pools/exchanges appear too. Window is approximately $days days, not full history.
        Write ONE read-only SELECT, run: $here/query.sh sql "<SELECT ...>"

DEFAULT ANSWER: top 10 accumulators (net_position) in the window
EOT
"$here/query.sh" sql "SELECT addr, CAST(CAST(net_raw AS DECIMAL(38,0))/$scale AS BIGINT) AS net_tokens FROM net_position ORDER BY CAST(net_raw AS DECIMAL(38,0)) DESC LIMIT 10" || true
echo "PASTE-TO-ANSWER $(( ($(now)-T0)/1000 )) s"

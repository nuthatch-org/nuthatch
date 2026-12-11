#!/usr/bin/env bash
# Polymarket preset for query.sh: index one market's OrderFilled events on Polygon, then rank the
# biggest buyers of the winning outcome before its price jump, or check for new big bets.
#   pm.sh prepare <market-slug|condition-id> [hours=24]    index the last <hours> of trading (to close, or now), print the answer
#   pm.sh buyers [hours-before] [outcome=<name>] [ages=10]  re-rank: buyers in the N hours before the jump (default: whole window)
#   pm.sh alert <market-slug|condition-id> min_usd=N [since=BLOCK] [to=BLOCK] [fresh_days=7] [lookback_h=24] [all=1]
# Called by query.sh (`query.sh prepare polymarket ...`, `query.sh buyers polymarket ...`,
# `query.sh alert polymarket ...`); alert also takes the `--min-usd N` / `--since BLOCK` spelling.
# Data: Polygon logs from an RPC you bring: NUTHATCH_POLYGON_RPC, or ALCHEMY_API_KEY (Polygon mainnet on
# Alchemy). There is no built-in default. The only other network call is one lookup of the market's public token ids on Polymarket's Gamma API.
# shellcheck disable=SC2153  # SLUG, TOKENS, FILLS, ... come from the env file prepare writes
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
here=$(cd "$(dirname "$0")" && pwd)
base=${NUTHATCH_SKILL_DIR:-$HOME/.nuthatch-skill}; nest=$base/nest; port=${NUTHATCH_PORT:-18701}
envf=$base/polymarket.env; ages=$base/wallet-ages.cache
rpc=${NUTHATCH_POLYGON_RPC:-}
gamma=https://gamma-api.polymarket.com
CTF=0xe111180000d2663c0091e4f400237545b87b996b      # CTF Exchange
NEGRISK=0xe2222d279d744050d28e00520010520000310f59  # Neg Risk CTF Exchange
V3=0xe3333700ca9d93003f00f0f71f8515005f6c00aa       # ExchangeV3 (markets created on Protocol V2)
V3_FROM=1795392000                                  # 2026-11-23T00:00:00Z, V2 phase-in start
now(){ date +%s; }
# Portable time conversion (jq, not GNU date -d, so this runs on macOS too).
iso(){ jq -nr --argjson t "$1" '$t | todate'; }
epoch(){ jq -nr --arg s "$1" '$s | sub("\\.[0-9]+"; "") | sub(" "; "T") | sub("(\\+00(:00)*|Z)$"; "Z") | fromdateiso8601'; }

rpcq(){ # rpcq <method> <params-json> <jq filter on .result>; retries with backoff (public RPCs rate-limit)
  local i out r
  for i in $(seq 1 "${NUTHATCH_PM_RETRIES:-7}"); do
    # the keyed URL goes to curl on stdin (-K -), never argv, so it stays out of `ps`
    out=$(printf 'url = "%s"\n' "$rpc" | curl -s -m 30 -K - -X POST -H 'content-type: application/json' \
      --data "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"$1\",\"params\":$2}" || true)
    r=$(jq -r ".result | $3 // empty" <<<"$out" 2>/dev/null || true)
    [ -n "$r" ] && { printf '%s\n' "$r"; return 0; }
    sleep "$i"
  done
  echo "RPC $1 failed (URL not shown)" >&2; return 1
}
hex(){ printf '0x%x' "$1"; }
bts(){ printf '%d' "$(rpcq eth_getBlockByNumber "[\"$(hex "$1")\",false]" .timestamp)"; }
block_at(){ # first block with timestamp >= $1 (binary search, ~25 calls)
  local lo=1 hi=$tip mid
  while [ "$lo" -lt "$hi" ]; do
    mid=$(( (lo + hi) / 2 ))
    if [ "$(bts "$mid")" -lt "$1" ]; then lo=$((mid + 1)); else hi=$mid; fi
  done
  echo "$lo"
}
wallet_age(){ # "<addr> <contract|eoa> <first block> <UTC time>" from chain state, cached (immutable)
  # Returns 1 (and caches nothing) if any RPC call fails or returns something malformed.
  local a=$1 hit lo hi mid kind b t v
  touch "$ages"; hit=$(grep -m1 "^$a " "$ages" || true)
  [ -n "$hit" ] && { echo "$hit"; return 0; }
  lo=1; hi=$tip
  v=$(rpcq eth_getCode "[\"$a\",\"latest\"]" .) || return 1
  [[ "$v" =~ ^0x[0-9a-fA-F]*$ ]] || return 1
  if [ "$v" != 0x ]; then kind=contract   # Polymarket proxy / Safe: deploy block
    while [ "$lo" -lt "$hi" ]; do mid=$(( (lo + hi) / 2 ))
      v=$(rpcq eth_getCode "[\"$a\",\"$(hex "$mid")\"]" .) || return 1
      [[ "$v" =~ ^0x[0-9a-fA-F]*$ ]] || return 1
      if [ "$v" != 0x ]; then hi=$mid; else lo=$((mid + 1)); fi; done
  else kind=eoa                           # EOA: first outgoing tx
    v=$(rpcq eth_getTransactionCount "[\"$a\",\"latest\"]" .) || return 1
    [[ "$v" =~ ^0x[0-9a-fA-F]+$ ]] || return 1
    if [ $((v)) -le 0 ]; then echo "$a eoa - -" | tee -a "$ages"; return 0; fi   # genuinely never sent a tx
    while [ "$lo" -lt "$hi" ]; do mid=$(( (lo + hi) / 2 ))
      v=$(rpcq eth_getTransactionCount "[\"$a\",\"$(hex "$mid")\"]" .) || return 1
      [[ "$v" =~ ^0x[0-9a-fA-F]+$ ]] || return 1
      if [ $((v)) -gt 0 ]; then hi=$mid; else lo=$((mid + 1)); fi; done
  fi
  b=$lo; t=$(rpcq eth_getBlockByNumber "[\"$(hex "$b")\",false]" .timestamp) || return 1
  [[ "$t" =~ ^(0x[0-9a-fA-F]+|[0-9]+)$ ]] || return 1
  t=$(iso $((t))) || return 1
  echo "$a $kind $b $t" | tee -a "$ages"
}
q(){ (cd "$nest" && nuthatch sql --url "http://127.0.0.1:$port" "$@"); }
qj(){ q --json "$1"; }

resolve(){ # market slug or condition id -> $base/polymarket.market.json
  local qs m
  if [[ "$1" =~ ^0x[0-9a-fA-F]{64}$ ]]; then qs="condition_ids=$1"
  elif [[ "$1" =~ ^[a-z0-9-]+$ ]]; then qs="slug=$1"
  else echo "market must be a Polymarket slug (from the URL) or a 0x condition id"; exit 1; fi
  m=$(curl -sf -m 30 "$gamma/markets?$qs" | jq -c '.[0] // empty' || true)
  [ -n "$m" ] || m=$(curl -sf -m 30 "$gamma/markets?$qs&closed=true" | jq -c '.[0] // empty' || true)
  [ -n "$m" ] || { echo "market '$1' not found on Polymarket's Gamma API"; exit 1; }
  printf '%s\n' "$m"
}

cmd=${1:-}; shift || true
if [ -n "$cmd" ] && [ -z "$rpc" ]; then
  if [ -n "${ALCHEMY_API_KEY:-}" ]; then rpc="https://polygon-mainnet.g.alchemy.com/v2/$ALCHEMY_API_KEY"
  else echo "set NUTHATCH_POLYGON_RPC to a Polygon RPC URL (or set ALCHEMY_API_KEY)" >&2; exit 1; fi
fi
case "$cmd" in
prepare)
  market=${1:?market slug or condition id}; hours=${2:-24}
  [[ "$hours" =~ ^[0-9]+$ ]] && [ "$hours" -ge 1 ] && [ "$hours" -le 72 ] || { echo "hours must be 1..72"; exit 1; }
  T0=$(now); mkdir -p "$base"
  m=$(resolve "$market"); printf '%s\n' "$m" > "$base/polymarket.market.json"
  slug=$(jq -r .slug <<<"$m"); question=$(jq -r .question <<<"$m"); cond=$(jq -r .conditionId <<<"$m")
  tokens=$(jq -r '.clobTokenIds | fromjson | join(",")' <<<"$m"); outcomes=$(jq -r '.outcomes | fromjson | join(",")' <<<"$m")
  win=$(jq -r '(.outcomePrices | fromjson | map(tonumber)) as $p | if (.closed and ($p | max) >= 0.99) then ($p | index($p | max)) else "" end' <<<"$m")
  created=$(epoch "$(jq -r '.createdAt // .startDate' <<<"$m")")
  closed=$(jq -r 'if .closed then (.closedTime // .umaEndDate // empty) else empty end' <<<"$m")
  if [ -n "$closed" ]; then end_ts=$(epoch "$closed"); else end_ts=$(now); fi
  from_ts=$(( end_ts - hours * 3600 )); [ "$from_ts" -lt "$created" ] && from_ts=$created
  # The exchange that settles this market's fills; V2-era markets may trade on ExchangeV3 too.
  if [ "$(jq -r .negRisk <<<"$m")" = true ]; then ex=("$NEGRISK"); al=(negrisk); else ex=("$CTF"); al=(ctf); fi
  [ "$created" -ge "$V3_FROM" ] && { ex+=("$V3"); al+=(v3); }
  echo "market  $question"
  echo "        slug=$slug  outcomes=$outcomes  ${win:+resolved=$(cut -d, -f$((win + 1)) <<<"$outcomes")}"
  echo "window  $(iso "$from_ts") .. $(iso "$end_ts") (${hours}h cap; exchanges: ${al[*]})"
  tip=$(( $(rpcq eth_blockNumber '[]' .) ))
  from_block=$(block_at "$from_ts"); to_block=$(block_at "$end_ts")
  est=$(( (to_block - from_block) / 230 + 30 ))
  echo "blocks  $from_block..$to_block on Polygon; Polymarket fills are ~50 per block, so expect ~${est}s on a public RPC"
  [ -d "$nest" ] && (cd "$nest" && nuthatch stop >/dev/null 2>&1 || true)
  # Only ever delete what this script creates: the nest subdir and its own logs, never $base itself.
  case "${base%/}" in ""|/|"${HOME%/}") echo "refusing: NUTHATCH_SKILL_DIR='$base' is empty, / or \$HOME"; exit 1;; esac
  rm -rf "$nest"; rm -f "$base"/init.log "$base"/dev.out "$base"/polymarket.cursor; mkdir -p "$nest"; cd "$nest"
  abis=$(printf "$here/orderfilled.json,%.0s" "${ex[@]}"); starts=$(printf "$from_block,%.0s" "${ex[@]}")
  nuthatch init "${ex[@]}" --chain polygon --abi "${abis%,}" --alias "$(IFS=,; echo "${al[*]}")" \
    --start-block "${starts%,}" > "$base/init.log" 2>&1 || { tail -5 "$base/init.log"; exit 1; }
  grep -q '^block_timestamps' nuthatch.toml || { awk '{print} /^\[nest\]/{print "block_timestamps = true"}' nuthatch.toml > nuthatch.toml.new && mv nuthatch.toml.new nuthatch.toml; }
  cols='maker, side, "tokenId", "makerAmountFilled_dec", "takerAmountFilled_dec", block_number, block_timestamp'
  fills=""; for a in "${al[@]}"; do fills="${fills:+$fills UNION ALL }SELECT $cols FROM ${a}__order_filled"; done
  [ "${#al[@]}" -gt 1 ] && fills="($fills) f" || fills="${al[0]}__order_filled"
  exq=$(printf "'%s'," "${ex[@]}"); exq=${exq%,}
  # --seal-direct is required here: SQL over millions of unsealed hot-store rows is far slower.
  export NUTHATCH_RPC="$rpc"   # env, not --rpc: a keyed URL in argv shows up in `ps`
  nuthatch dev --detach --seal-direct --concurrency 4 --listen "127.0.0.1:$port" > "$base/dev.out" 2>&1 \
    || { tail -5 "$base/dev.out"; exit 1; }
  cap=${NUTHATCH_PM_CAP:-$(( est * 3 + 120 ))}; s=$(now)
  while :; do   # done when as_of (hot) or sealed_through (--seal-direct) has passed the window's last block
    a=$(curl -sf -G "http://127.0.0.1:$port/sql" --data-urlencode "q=select 1 as x" 2>/dev/null || true)
    [ -n "$a" ] && [ "$(jq '[.provenance.as_of, .provenance.sealed_through] | map(. // 0) | max' <<<"$a")" -ge "$to_block" ] && break
    [ $(( $(now) - s )) -gt "$cap" ] && { echo "backfill cap (${cap}s) hit; try fewer hours"; nuthatch stop >/dev/null 2>&1; exit 2; }
    sleep 2
  done
  [ -n "$closed" ] && nuthatch stop >/dev/null 2>&1   # resolved market: nothing new to follow
  n=$(qj "SELECT count(*) AS n FROM $fills WHERE block_number BETWEEN $from_block AND $to_block" | jq -r '.n')
  echo "indexed $n OrderFilled rows in $(( $(now) - T0 )) s"
  # Which outcome to rank: the winner if resolved, else the first outcome (buyers outcome=<name> picks another).
  if [ -z "$win" ]; then win=0; fi
  wtok=$(cut -d, -f$((win + 1)) <<<"$tokens")
  # News moment, inferred from price: first minute the outcome's VWAP is >= 0.90 after a minute < 0.60
  # and stays >= 0.85 for the next 10 minutes (a one-minute blip is not a jump);
  # then the move starts at the first block, in the 5 min before the first >= 0.90 fill, whose top fill
  # price is >= 0.025 above the median block-top price of the 5-15 min before.
  px='CASE WHEN side = 0 THEN CAST("makerAmountFilled_dec" AS DOUBLE) / CAST("takerAmountFilled_dec" AS DOUBLE) ELSE CAST("takerAmountFilled_dec" AS DOUBLE) / CAST("makerAmountFilled_dec" AS DOUBLE) END'
  vw="SUM(CASE WHEN side = 0 THEN CAST(\"makerAmountFilled_dec\" AS DOUBLE) ELSE CAST(\"takerAmountFilled_dec\" AS DOUBLE) END) / SUM(CASE WHEN side = 0 THEN CAST(\"takerAmountFilled_dec\" AS DOUBLE) ELSE CAST(\"makerAmountFilled_dec\" AS DOUBLE) END)"
  hi_min=$(qj "SELECT CAST(block_timestamp / 60 AS BIGINT) AS m, $vw AS p FROM $fills WHERE \"tokenId\" = '$wtok' AND block_timestamp BETWEEN $from_ts AND $end_ts GROUP BY 1 ORDER BY 1" \
    | jq -rs '. as $a | first(range(0; $a | length) as $i | select($a[$i].p >= 0.9
        and ([$a[:$i][] | select(.p < 0.6)] | length) > 0
        and ([$a[$i:][] | select(.m < $a[$i].m + 10 and .p < 0.85)] | length) == 0) | $a[$i].m) // empty')
  cutoff=$end_ts; how="no jump found (no sustained move from < 0.60 to >= 0.90): ranking the whole window"
  if [ -n "$hi_min" ]; then
    t_hi=$(qj "SELECT MIN(block_timestamp) AS t FROM $fills WHERE \"tokenId\" = '$wtok' AND block_timestamp >= $((hi_min * 60)) AND $px >= 0.9" | jq -r .t)
    cutoff=$(qj "SELECT block_timestamp AS t, MAX($px) AS p FROM $fills WHERE \"tokenId\" = '$wtok' AND block_timestamp BETWEEN $((t_hi - 900)) AND $t_hi GROUP BY 1 ORDER BY 1" \
      | jq -rs --argjson th "$t_hi" '([.[] | select(.t < $th - 300) | .p] | sort) as $b
          | (if ($b | length) > 0 then $b[($b | length) / 2 | floor] else 1 end) as $base
          | ([.[] | select(.t >= $th - 300 and .p >= $base + 0.025) | .t] | min) // $th')
    how="price jump starts $(iso "$cutoff") (inferred from fills, not from a news report)"
  fi
  cat > "$envf" <<EOT
SLUG='$slug'
COND='$cond'
TOKENS='$tokens'
OUTCOMES='$(tr -d "'" <<<"$outcomes")'
WIN=$win
FROM_TS=$from_ts
END_TS=$end_ts
FROM_BLOCK=$from_block
TO_BLOCK=$to_block
CUTOFF_TS=$cutoff
FILLS='$fills'
EXCH="$exq"
EOT
  echo "jump    $how"
  bash "$0" buyers
  echo "PASTE-TO-ANSWER $(( $(now) - T0 )) s"
  ;;

buyers)
  [ -f "$envf" ] || { echo "no Polymarket nest yet: run query.sh prepare polymarket <market> first"; exit 1; }
  # shellcheck disable=SC1090
  . "$envf"
  hb=""; nages=${NUTHATCH_PM_AGES:-10}; oc=""
  for a in "$@"; do case "$a" in
    ages=*) nages=${a#ages=};; outcome=*) oc=${a#outcome=};; cutoff=*) CUTOFF_TS=${a#cutoff=};;
    *) if [[ "$a" =~ ^[0-9]+$ ]]; then hb=$a; else echo "unknown arg '$a'"; exit 1; fi;; esac; done
  idx=$WIN
  if [ -n "$oc" ]; then idx=$(tr , '\n' <<<"$OUTCOMES" | grep -nix -m1 "$oc" | cut -d: -f1 || true)
    [ -n "$idx" ] || { echo "outcome '$oc' not in: $OUTCOMES"; exit 1; }; idx=$((idx - 1)); fi
  tok=$(cut -d, -f$((idx + 1)) <<<"$TOKENS"); name=$(cut -d, -f$((idx + 1)) <<<"$OUTCOMES")
  from=$FROM_TS; [ -n "$hb" ] && [ $((CUTOFF_TS - hb * 3600)) -gt "$from" ] && from=$((CUTOFF_TS - hb * 3600))
  sqlq=$(sed -e "s|@FILLS@|$FILLS|" -e "s|@TOKEN@|$tok|" -e "s|@EXCHANGES@|$EXCH|" -e "s|@FROM_TS@|$from|" \
    -e "s|@CUTOFF_TS@|$CUTOFF_TS|" -e "s|@LIMIT@|15|" "$here/buyers.sql.tmpl" | grep -v '^--')
  tot=$(qj "SELECT COUNT(DISTINCT maker) AS w, ROUND(SUM(CAST(\"makerAmountFilled_dec\" AS DOUBLE)) / 1e6, 0) AS usd, COUNT(*) AS n FROM $FILLS WHERE side = 0 AND \"tokenId\" = '$tok' AND maker NOT IN ($EXCH) AND block_timestamp >= $from AND block_timestamp < $CUTOFF_TS")
  cat <<EOT

ANSWER: biggest buyers of "$name" from $(iso "$from") until the price jump at $(iso "$CUTOFF_TS")
        $(jq -r '"\(.w) wallets bought \(.usd) pUSD of it in \(.n) buy fills"' <<<"$tot")
EOT
  q "$sqlq"
  if [ "$nages" -gt 0 ]; then
    echo; echo "WALLET CREATED (chain state: contract deploy block, or an EOA's first tx; top $nages)"
    tip=$(( $(rpcq eth_blockNumber '[]' .) ))
    qj "${sqlq/LIMIT 15/LIMIT $nages}" | jq -r .maker | while read -r w; do wallet_age "$w" || echo "$w age unknown (RPC lookup failed; not cached)"; done
  fi
  cat <<EOT

TABLE   $FILLS  columns: maker, taker, side (0 BUY, 1 SELL), "tokenId", "makerAmountFilled_dec", "takerAmountFilled_dec", fee, block_number, block_timestamp
        outcome token ids ($OUTCOMES): $TOKENS. Exchanges (exclude as maker): $EXCH
NOTES   BUY: makerAmountFilled = pUSD paid, takerAmountFilled = shares (both 6 dp). Implied profit assumes held to \$1 and ignores fees.
        Wallets are Polymarket proxy wallets, not people. "Created" is when the wallet appeared on chain; first_buy is limited to the indexed window.
        The jump time is inferred from trade prices, not from a news report. Say "bought before the jump"; never call a wallet an insider.
        Use flat SELECTs with FILTER (WHERE ...); run: query.sh sql "<SELECT ...>"
EOT
  ;;

alert)
  market=${1:?market slug or condition id}; shift
  thr=""; since=""; to=""; fresh_days=7; lookback_h=24; all=0
  while [ $# -gt 0 ]; do case "$1" in
    --min-usd) thr=${2:?}; shift;; --since) since=${2:?}; shift;;
    min_usd=*) thr=${1#*=};; since=*) since=${1#*=};; to=*) to=${1#*=};;
    fresh_days=*) fresh_days=${1#*=};; lookback_h=*) lookback_h=${1#*=};; all=*) all=${1#*=};;
    *) echo "unknown arg '$1'"; exit 1;; esac; shift; done
  [[ "$thr" =~ ^[0-9]+$ ]] || { echo "min_usd=N (whole pUSD) is required"; exit 1; }
  for v in "$since" "$to" "$fresh_days" "$lookback_h"; do [[ "$v" =~ ^[0-9]*$ ]] || { echo "bad number '$v'"; exit 1; }; done
  [ -f "$envf" ] || { echo "no Polymarket nest yet: run query.sh prepare polymarket $market first"; exit 1; }
  # shellcheck disable=SC1090
  . "$envf"
  [ "$market" = "$SLUG" ] || [ "$market" = "$COND" ] || { echo "prepared market is $SLUG; run query.sh prepare polymarket $market first"; exit 1; }
  toks=${TOKENS//,/\',\'}
  t=$(qj "SELECT MAX(block_number) AS b, MAX(block_timestamp) AS ts FROM $FILLS")
  tipb=$(jq -r .b <<<"$t"); [ -n "$to" ] || to=$tipb
  [ -n "$since" ] || since=$(cat "$base/polymarket.cursor" 2>/dev/null || true)
  if [ -z "$since" ]; then echo "first run: cursor set to block $to (no alerts until new fills land)"; echo "$to" > "$base/polymarket.cursor"; echo "CURSOR $to"; exit 0; fi
  [ "$to" -le "$since" ] && { echo "no new blocks since $since"; echo "CURSOR $since"; exit 0; }
  to_ts=$(qj "SELECT MAX(block_timestamp) AS ts FROM $FILLS WHERE block_number <= $to" | jq -r .ts)
  lb=$(( to_ts - lookback_h * 3600 ))
  usd='CAST("makerAmountFilled_dec" AS DOUBLE)'
  # A wallet alerts once, in the check where its buys over the lookback first reach the threshold:
  # one big fill or many small ones (slow multi-fill buyers) both count.
  rows=$(qj "SELECT maker, \"tokenId\",
      ROUND(SUM($usd) FILTER (WHERE block_number > $since) / 1e6, 0) AS usd_new,
      ROUND(SUM($usd) / 1e6, 0) AS usd_window,
      ROUND(SUM($usd) / SUM(CAST(\"takerAmountFilled_dec\" AS DOUBLE)), 4) AS avg_price,
      COUNT(*) AS fills, MIN(block_timestamp) AS first_ts
    FROM $FILLS
    WHERE side = 0 AND \"tokenId\" IN ('$toks') AND maker NOT IN ($EXCH)
      AND block_number <= $to AND block_timestamp >= $lb
    GROUP BY maker, \"tokenId\"
    HAVING SUM($usd) >= $thr * 1e6 AND COALESCE(SUM($usd) FILTER (WHERE block_number <= $since), 0) < $thr * 1e6
    ORDER BY usd_window DESC")
  echo "checked blocks $((since + 1))..$to: $(grep -c . <<<"$rows" || true) wallet(s) reached >= \$$thr in the last ${lookback_h}h"
  tip=$(( $(rpcq eth_blockNumber '[]' .) ))
  while read -r r; do
    [ -n "$r" ] || continue
    w=$(jq -r .maker <<<"$r"); ts=$(jq -r .first_ts <<<"$r"); tk=$(jq -r .tokenId <<<"$r")
    name=$(paste -d' ' <(tr , '\n' <<<"$TOKENS") <(tr , '\n' <<<"$OUTCOMES") | awk -v t="$tk" '$1 == t {print $2}')
    # A failed lookup is never treated as "old": flag the wallet as unknown and always report it.
    if age=$(wallet_age "$w"); then read -r _ kind _ ctime <<<"$age"; else kind=unknown; ctime="age unknown"; fi
    fresh=no; age_h="?"
    [ "$kind" = unknown ] && fresh=unknown
    if [ "$kind" != unknown ] && [ "$ctime" != - ]; then age_h=$(( (ts - $(epoch "$ctime")) / 3600 )); [ "$age_h" -lt $((fresh_days * 24)) ] && fresh=yes; fi
    [ "$all" = 1 ] || [ "$fresh" != no ] || continue
    jq -r --arg o "$name" --arg f "$fresh" --arg lb "$lookback_h" --arg c "$ctime ($kind, ${age_h}h before first buy)" \
      '"ALERT fresh=\($f) wallet=\(.maker) outcome=\($o) usd_this_check=\(.usd_new) usd_last_\($lb)h=\(.usd_window) avg_price=\(.avg_price) fills=\(.fills) first_buy=\(.first_ts | todate) created=\($c)"' <<<"$r"
  done <<<"$rows"
  echo "$to" > "$base/polymarket.cursor"; echo "CURSOR $to"
  ;;
*) sed -n 2,9p "$0"; exit 1 ;;
esac

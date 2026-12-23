#!/usr/bin/env bash
# usage: run-envio.sh <project dir> <log>
# Writes bench/receipts/ttfq-envio.json (or $RECEIPT) once envio is ready.
set -uo pipefail
dir=$1; log=$2
receipt=${RECEIPT:-$(cd "$(dirname "$0")/../../.." && pwd)/bench/receipts/ttfq-envio.json}
export DOCKER_HOST=unix://$HOME/.colima/default/docker.sock
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN { printf "%.2f", b - a }'; }
gql() { curl -s -m 5 -H 'content-type: application/json' -H 'x-hasura-admin-secret: testing' --data "{\"query\":\"$1\"}" http://localhost:8080/v1/graphql; }
cd "$dir"
rm -rf .envio/cache
t1=$(now)
pnpm dev > "$log" 2>&1 &
pid=$!
first=""; ready=""
while :; do
  kill -0 $pid 2>/dev/null || { echo "envio dev exited"; break; }
  if [ -z "$first" ]; then
    r=$(gql '{ WETH_Transfer(limit: 1) { id } }' 2>/dev/null)
    if echo "$r" | grep -q '"id"'; then first=$(since "$t1"); echo "first query $first s"; fi
  fi
  m=$(gql '{ _meta { chainId progressBlock isReady } }' 2>/dev/null)
  echo "$m" >> "$log.meta"
  if echo "$m" | grep -q '"isReady" *: *true'; then ready=$(since "$t1"); break; fi
  sleep 0.2
done
echo "ready ${ready:-never} s"
out=$(gql '{ _meta { chainId progressBlock isReady eventsProcessed } t: WETH_Transfer_aggregate { aggregate { count } } a: WETH_Approval_aggregate { aggregate { count } } d: WETH_Deposit_aggregate { aggregate { count } } w: WETH_Withdrawal_aggregate { aggregate { count } } }'); echo "$out"
version=$(npx envio --version 2>/dev/null | tail -1)
kill $pid; sleep 2
npx envio stop > /dev/null 2>&1

# The checksum covers the four event counts: the config pins the block range, so they must not move.
counts=$(echo "$out" | jq -ceS '.data | [.t, .a, .d, .w] | map(.aggregate.count) | select(all(type == "number"))')
if [ -z "$first" ] || [ -z "$ready" ] || [ -z "$counts" ]; then
  echo "no receipt: the run did not finish" >&2; exit 1
fi
sha=$(printf %s "$counts" | shasum -a 256 | cut -d' ' -f1)
if [ -f "$receipt" ] && [ "$(jq -r .output_sha256 "$receipt")" != "$sha" ]; then
  echo "output changed: counts $counts do not match $receipt" >&2; exit 1
fi
jq -n --arg sha "$sha" --arg target "$(uname -m)-$(uname -s)" --arg version "$version" \
  --argjson first "$first" --argjson ready "$ready" \
  '{case: "ttfq-envio", instructions: null, allocations: null, output_sha256: $sha,
    target: $target, envio: $version, first_query_s: $first, ready_s: $ready}' > "$receipt"

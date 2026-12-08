#!/usr/bin/env bash
# From an empty directory: `init`, then `dev`, and time the first SQL answer that holds a row.
set -euo pipefail
: "${NUTHATCH_RPC:?}"
BIN=${BIN:-nuthatch} NEST=${NEST:-nest-first} PORT=${PORT:-8471}
T0=$(date +%s.%N)
since() { awk -v a="$T0" -v b="$(date +%s.%N)" 'BEGIN{printf "%.1f", b-a}'; }
"$BIN" init 0x9C8fF314C9Bc7F6e59A9d9225Fb22946427eDC03 --chain mainnet --start-block 12985438 --alias nouns_token --dir "$NEST" >/dev/null 2>&1
echo "init_seconds $(since)"
"$BIN" dev --dir "$NEST" --listen 127.0.0.1:$PORT --seal-direct --concurrency 4 --poll-interval 5m >/dev/null 2>&1 &
PID=$!
trap 'kill $PID; wait $PID || true' EXIT
for _ in $(seq 600); do
  if curl -sf -m5 -G 127.0.0.1:$PORT/sql --data-urlencode 'q=select delegate from nouns_token__delegate_votes_changed limit 1' | grep -q '"delegate":"0x'; then
    echo "first_row_seconds $(since)"; exit 0
  fi
  sleep 0.2
done
echo "no row"; exit 1

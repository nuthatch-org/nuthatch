#!/usr/bin/env bash
# Backfill the nest to block B and record time, peak RSS (VmHWM), RPC requests and disk.
# Needs NUTHATCH_RPC (an Ethereum mainnet GraphOps or Alchemy URL) in the environment.
set -euo pipefail
: "${NUTHATCH_RPC:?}" "${B:?target block}"
BIN=${BIN:-nuthatch} NEST=${NEST:-.} OUT=${OUT:-raw} PORT=${PORT:-8471} CAP=${CAP:-3600}
mkdir -p "$OUT"
redact() { sed -uE 's#(https?://[^/ "]*(graphops|alchemy)[^/ "]*)[^ "]*#\1/<redacted>#g'; }
T0=$(date +%s.%N)
nohup "$BIN" dev --dir "$NEST" --listen 127.0.0.1:$PORT --seal-direct --concurrency 4 --poll-interval 5m \
  > >(redact > "$OUT/dev.log") 2>&1 &
PID=$!
echo $PID > "$OUT/dev.pid"
since() { awk -v a="$T0" -v b="$(date +%s.%N)" 'BEGIN{printf "%.1f", b-a}'; }
peak=0
while kill -0 $PID 2>/dev/null; do
  hwm=$(awk '/VmHWM/{print $2}' /proc/$PID/status 2>/dev/null || echo 0); [ "${hwm:-0}" -gt $peak ] && peak=$hwm
  ready=$(curl -s -m5 127.0.0.1:$PORT/ready || true)
  curl -s -m5 127.0.0.1:$PORT/metrics > "$OUT/metrics.prom" || true
  last=$(awk '/^nuthatch_(last|indexed)_block[ {]/{print $NF; exit}' "$OUT/metrics.prom")
  echo "t=$(since) last_block=${last:-?} vmhwm_kb=$peak ready=$ready" >> "$OUT/progress.log"
  if [ -n "$last" ] && [ "${last%.*}" -ge "$B" ]; then echo "backfill_to_B_seconds $(since)"; break; fi
  [ "$(awk -v s="$(since)" -v c="$CAP" 'BEGIN{print (s>c)}')" = 1 ] && { echo "CAP HIT at $CAP s"; break; }
  sleep 5
done
echo "peak_rss_kb $peak"
grep -E '^nuthatch_rpc' "$OUT/metrics.prom" || true
du -sm "$NEST" | awk '{print "nest_disk_mb", $1}'

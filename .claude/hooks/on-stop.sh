#!/usr/bin/env bash
# .claude/hooks/on-stop.sh - Stop hook: Claude may not finish until scripts/check.sh passes.
# Runs in local sessions (ThinkPad/Mac workers) and in cloud sessions alike.
#   exit 0: checks passed, or gave up after 3 failed tries (so a check that cannot pass never loops forever)
#   exit 2: checks failed; the tail of the log goes to stderr and Claude is sent back to fix it
# The try counter is per session (session_id from the hook input), in /tmp/nuthatch-check.<session>.tries.
# Set NUTHATCH_SKIP_STOP_CHECK=1 to turn the gate off for a session.
set -uo pipefail
[ "${NUTHATCH_SKIP_STOP_CHECK:-0}" = 1 ] && exit 0
cd "${CLAUDE_PROJECT_DIR:-.}" || exit 0
[ -f scripts/check.sh ] || exit 0

input=$(cat 2>/dev/null || true)
sid=$(printf '%s' "$input" | sed -n 's/.*"session_id"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -1)
[ -n "$sid" ] || sid="nosession"
sid=$(printf '%s' "$sid" | tr -c 'A-Za-z0-9_-' '_')
tries_file="/tmp/nuthatch-check.${sid}.tries"
log="/tmp/nuthatch-check.${sid}.log"
MAX=3

if bash scripts/check.sh > "$log" 2>&1; then
  rm -f "$tries_file"
  exit 0
fi

tries=$(cat "$tries_file" 2>/dev/null || echo 0)
case "$tries" in ''|*[!0-9]*) tries=0;; esac
tries=$((tries + 1))
echo "$tries" > "$tries_file"

if [ "$tries" -ge "$MAX" ]; then
  rm -f "$tries_file"
  echo "scripts/check.sh still fails after $MAX tries; letting the session stop. Say plainly in your summary that the checks fail and why." >&2
  tail -n 40 "$log" >&2
  exit 0
fi

{
  echo "scripts/check.sh failed (try $tries of $MAX). Fix what it reports before finishing; do not weaken, skip or delete tests to get green."
  tail -n 60 "$log"
} >&2
exit 2

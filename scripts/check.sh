#!/usr/bin/env bash
# scripts/check.sh - the core CI checks ("fmt · clippy · test", default leg), for the Claude Code Stop hook
# and for anyone who wants the same commands CI runs.
#
# Commands mirror .github/workflows/ci.yml via yatr.toml:
#   fmt    yatr fmt-check : cargo fmt --check
#   clippy yatr lint      : cargo clippy --all-targets -- -D warnings
#   test   yatr test      : cargo nextest run --locked   (+ yatr doctest: cargo test --doc --locked)
# Left to CI: the head-count-deleted leg, optional-feature legs, wasm, service-backed and measurement jobs.
# Every check runs even if an earlier one fails; the script ends with a list of what failed.
#
# Env: CHECK_SKIP_TESTS=1 runs only fmt and clippy (fast path).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 1
export PATH="$HOME/.cargo/bin:$PATH"

failed=()
run() {
  local name="$1"; shift
  echo "== $name: $*"
  if "$@"; then echo "-- $name: ok"; else echo "-- $name: FAILED"; failed+=("$name"); fi
}

run fmt cargo fmt --check
run clippy cargo clippy --all-targets -- -D warnings
if [ "${CHECK_SKIP_TESTS:-0}" = 1 ]; then
  echo "== tests skipped (CHECK_SKIP_TESTS=1)"
elif command -v cargo-nextest >/dev/null 2>&1; then
  run test cargo nextest run --locked
  run doctest cargo test --doc --locked
else
  run test cargo test --locked
fi

if [ ${#failed[@]} -gt 0 ]; then
  echo "check.sh: FAILED: ${failed[*]}"
  exit 1
fi
echo "check.sh: all checks passed"

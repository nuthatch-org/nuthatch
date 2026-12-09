#!/usr/bin/env bash
# Install the released nuthatch binary into ~/.local/bin (no root, no compiler). Idempotent.
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH"
for t in curl jq; do command -v "$t" >/dev/null || { echo "missing: $t (needs curl and jq)"; exit 1; }; done
# also upgrade an older nuthatch that lacks `dev --detach` (query.sh needs it)
if ! command -v nuthatch >/dev/null || ! nuthatch dev --help 2>/dev/null | grep -q -- --detach; then
  curl -fsSL https://nuthatch-indexer.com/install.sh | sh
fi
command -v nuthatch >/dev/null || { echo "nuthatch not found after install"; exit 1; }
nuthatch --version

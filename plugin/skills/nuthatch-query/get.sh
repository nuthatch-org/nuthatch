#!/bin/sh
# One-line install of the nuthatch-query skill for Claude Code (user-level, every project):
#   curl -fsSL https://raw.githubusercontent.com/nuthatch-org/nuthatch/main/skills/nuthatch-query/get.sh | sh
# Copies this folder into ~/.claude/skills/nuthatch-query, then installs the nuthatch binary if it is missing.
# Read it first: https://github.com/nuthatch-org/nuthatch/tree/main/skills/nuthatch-query
set -eu
ref="${NUTHATCH_SKILL_REF:-main}"
dest="${CLAUDE_SKILLS_DIR:-$HOME/.claude/skills}/nuthatch-query"
raw="https://raw.githubusercontent.com/nuthatch-org/nuthatch/${ref}/skills/nuthatch-query"
mkdir -p "$dest/views.tmpl" "$dest/polymarket"
for f in SKILL.md query.sh erc20_transfer.sh install.sh views.tmpl/20-buyers.sql.tmpl views.tmpl/30-net_position.sql.tmpl polymarket/pm.sh polymarket/buyers.sql.tmpl polymarket/orderfilled.json; do
  curl -fsSL "$raw/$f" -o "$dest/$f"
done
for f in subgraph.mjs README.md; do   # optional files: skip quietly if this ref lacks them
  curl -fsSL "$raw/$f" -o "$dest/$f" 2>/dev/null || rm -f "$dest/$f"
done
chmod +x "$dest/query.sh" "$dest/erc20_transfer.sh" "$dest/install.sh" "$dest/polymarket/pm.sh"
bash "$dest/install.sh"
echo "nuthatch-query skill installed in $dest. In Claude Code, ask e.g.: who took in the most pepe this week?"

# Changelog

## Unreleased

- A SQL answer given while indexing is more than 50 blocks behind says so: `/sql` and `/q/{name}` add
  `indexing` (`lag_blocks`, `through_block`), and `nuthatch sql` and the MCP `sql` tool warn. Rows and
  exit codes are unchanged.
- Foreground single-nest `nuthatch dev` now checks for omitted logs against the newest eight
  blocks' `logsBloom`, with up to two re-asks. Use `--bloom-check 0` to disable the check or
  `--bloom-check [N]` to cover all windows. Detached `dev` still requires the flag (#3370).
- `nuthatch init` and `nuthatch add` ask the next RPC endpoint after 2 seconds instead of 20 when one
  leaves a request unanswered, which `rpc.mevblocker.io` does often enough to have made most mainnet
  `init` runs take about 22 seconds. A pool too slow for that still gets the 20.
- A first run ends at a query. `nuthatch dev --detach --wait-rows` prints a `query:` line for a table that
  has rows, and `nuthatch` and `nuthatch --help` end with the README's four commands from an empty
  directory to rows.
- While `dev --detach --wait-rows` waits on a contract with no event in its window, it says so once on
  stderr and how to read further back. Exit codes are unchanged, and in `--json` output only the `next`
  text for exit 11 changes.

See [release notes](releases/) for published versions.

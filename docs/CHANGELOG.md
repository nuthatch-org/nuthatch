# Changelog

## Unreleased

- A nest with more than 65 tables can place a time again: `/at`, `/sql?at_time=` and the MCP `at` tool and
  `sql` `at_time` answered HTTP 500 (`more than 64 queries or set operations`). Reading a sealed row by id,
  `/entity/{id}`, failed the same way once more than 65 tables had sealed segments.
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

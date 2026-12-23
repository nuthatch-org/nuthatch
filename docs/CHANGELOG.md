# Changelog

## Unreleased

- An opt-in `dhat-heap` cargo feature writes a heap profile on a clean exit, and `bench/profile-sync/`
  profiles a fixed mainnet range with it and with `samply` ([results](perf/profile-sync.md)). Default
  and release builds are unchanged (#3429).
- Run through `npx -y nuthatch-indexer`, the commands quoted in errors, `--json`'s `next`, and the
  `init` and `dev` notes are now spelt that way too, not as a bare `nuthatch` that is not on `PATH`
  (#3392).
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

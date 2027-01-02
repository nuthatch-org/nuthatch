# Changelog

## Unreleased

- An endpoint that cuts an `eth_getLogs` answer short at a round cap, with HTTP 200 and no error, no
  longer leaves a silent hole: a multi-block answer holding an exact multiple of 1,000 logs is asked
  again in halves, and a throttled half is retried alone. A cap that is not a multiple of 1,000, or
  below one block's logs, is still not seen. A nest already backfilled through such an endpoint is not
  repaired: check its sealed blocks with `nuthatch audit chain`, and re-index if it is short.
- `scripts/pgo-build.sh` makes an opt-in profile-guided `dist` build, trained offline. Release binaries
  are unchanged; figures are in `docs/bench/pgo.md` (#3427).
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

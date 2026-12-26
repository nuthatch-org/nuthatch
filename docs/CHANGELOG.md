# Changelog

## Unreleased

- `POST /rpc`, off unless `NUTHATCH_NODE_RPC=1`: a JSON-RPC endpoint a wallet app can add as its node.
  `eth_getLogs` is answered from the nest when the nest can prove the answer complete; everything else
  is forwarded to the nest's RPC (#3277).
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

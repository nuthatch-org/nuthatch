# Changelog

## Unreleased

- `nuthatch sql` beside a running `dev` no longer exits 4 after a file in the nest directory is added or
  changed, such as a view, `semantic.toml` or a redirected `rows.txt`. `GET /` gains an opaque
  `store_id`, and another nest on the port is still refused. Editing `nuthatch.toml` (for example a
  contract address or the chain) while `dev` is running does not change what is served: `sql` is
  answered by the running instance, with exit 0 and no warning, until `dev` restarts. A `dev` started
  before upgrading reports no `store_id`, so restart it for `sql` to recognise its store.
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

# nouns-votes

A nest for the Nouns token (`0x9C8fF314C9Bc7F6e59A9d9225Fb22946427eDC03`, mainnet, from block
12985438) and a measurement of three ways to read delegated votes: RPC, a public subgraph, and
nuthatch.

**Short version.** Nuthatch's values matched `getPriorVotes` for all 3,916 delegates at one pinned
block. So did the public subgraph. Up to 100 addresses a plain RPC read or multicall is faster
than a cold nuthatch query. The case for a nest here is large sets, repeat reads and owning the
data, not that the other routes fail.

## The reported problem did not reproduce

[nounsDAO/nouns-monorepo#865](https://github.com/nounsDAO/nouns-monorepo/issues/865) reported
`getCurrentVotes` taking up to 90 s. It was closed the same day (23 Oct 2024): the reporter retested
at 1.3 s and a maintainer measured 308 ms for one address and 128 ms for seven by multicall. Here one
call took about 109 ms.

The issue also says the Nouns subgraph had no equivalent. Its query asked `accounts`, which holds
tokens held. The `delegates` entity has `delegatedVotesRaw`, and it answers today:

```graphql
{ delegates(block: {number: 26562766}, where: {id_in: ["0x86030dbbce1c771ff6622c20455cd3619aa93c05"]}) { id delegatedVotesRaw } }
```

## Run it

You need an Ethereum mainnet RPC URL that serves old logs (this run used GraphOps).
`nuthatch.toml` holds no endpoint; it comes from the environment.

```sh
export NUTHATCH_RPC="$YOUR_MAINNET_RPC_URL"
cd examples/nouns-votes
nuthatch dev --dir . --seal-direct --concurrency 4
```

From another shell:

```sh
nuthatch sql --dir . "SELECT * FROM delegate_votes ORDER BY votes DESC LIMIT 10"
nuthatch sql --dir . "SELECT delegate, votes FROM delegate_vote_ranges WHERE delegate IN ('0x86030dbbce1c771ff6622c20455cd3619aa93c05') AND from_block <= 26562766 AND (to_block IS NULL OR to_block > 26562766)"
```

An address with no row has 0 votes. `delegate_votes` is the latest value; `delegate_vote_ranges`
answers "at or before block B" with the filter above.

## What was measured

5 December 2026, started 08:39:08 UTC. The pin is
**head 26562830, B = 26562766** (`raw/pin.txt`). Host: one Linux x86_64 ThinkPad (32 threads,
62 GB) on a home connection. RPC: GraphOps, a key shared with other running nests.

Binary: release asset `nuthatch-x86_64-unknown-linux-gnu.tar.gz` of v5.25.3, sha256
`675e822dc2a9e5cc5be0094f7985e1a8199d132c3d32baf5c2efb60cf2bee4e7` (matches the published
`.sha256`), `nuthatch --version` = `nuthatch 5.25.3`, burrmill 0.5.3 (from the tag's `Cargo.lock`).

### Setup

| step | measured | source |
|---|---|---|
| download the release asset | 0.7 s | `raw/setup.txt` |
| `init` (ABI from Sourcify) | 1.3 s | `raw/first-query.out` |
| empty directory to first SQL row (includes `init`) | 2.0 s | `scripts/first-query.sh` |
| full history to B | 147.3 s | `scripts/backfill.sh`, `raw/backfill.out` |

Config: 12 non-blank lines of `nuthatch.toml`, written by `init`; two view files added by hand. The
committed toml is `init`'s with the name set by `--dir` and `rpc_urls` emptied.

Services: nuthatch is one process. The RPC routes need none of your own. Running the subgraph
yourself would need graph-node, Postgres and IPFS (from graph-node's requirements; not set up or
timed here).

### Backfill

| | |
|---|---|
| blocks (12985438 to B) | 13,577,329 |
| events to B | 46,185 (17,819 `DelegateVotesChanged`, 6,379 `DelegateChanged`, 11,033 `Transfer`, 2,089 `NounCreated`, 7,042 `Approval`, 1,823 `ApprovalForAll`, the six tables counted) |
| wall time | 147.3 s |
| peak RSS | 166,460 kB (`VmHWM`; `/usr/bin/time` is not installed on the host) |
| disk | 73 MB for the whole nest (`nest_disk_mb 73` in `raw/backfill.out`); 42,011,803 bytes of sealed segments (`nuthatch_sealed_segments_bytes` in `raw/metrics-at-B.prom`) |
| RPC requests | 1,438: 1,427 `eth_getLogs`, 7 `eth_getBlockByNumber`, 3 `eth_blockNumber`, 1 `eth_chainId` |
| endpoint failures counted | 84, with 0 retries counted and no WARN or ERROR line in the log; cause not established |

The 7 header calls suggest this provider returns `blockTimestamp` on logs. One that does not would
cost a header per block with events. Provider credits were not read.

### Queries, milliseconds, median of 3 runs

Addresses are the seven from the issue comment, then every other delegate seen in
`DelegateVotesChanged` or `DelegateChanged`, sorted. All 3 runs are in `raw/query-runs.json`.

| addresses | `getCurrentVotes` at head, one call each, in series | `getPriorVotes` at B, multicall (500 per call) | public subgraph at B | nuthatch at B, cold | nuthatch, identical repeat |
|---:|---:|---:|---:|---:|---:|
| 1 | 109 | 112 | 289 | 233 | 13 |
| 7 | 564 | 108 | 293 | 301 | 11 |
| 100 | 7,078 | 138 | 280 | 284 | 10 |
| 500 | 35,455 | 341 | 644 | 237 * | 14 * |
| 3,916 (all) | not run | 2,573 | 3,620 | 247 * | 14 * |

\* Not an address list. A `/sql` statement is capped at 16,384 bytes, so 500 addresses (22,641
bytes) are refused with `query too long` (`raw/sql-length-limit.json`; 360 fit). These rows are one
statement returning every delegate at B, filtered by the client. A `GET /sql` with all 3,916 in the
URL was refused with HTTP 414.

- RPC and subgraph times cross the internet, on a new connection per measurement; the client caches
  nothing, the providers' caches are out of our hands. Nuthatch is on loopback. A remote nest would
  add a round trip.
- "Cold" is the first query after a process restart, with the nest's files dropped from the page
  cache by `posix_fadvise`. Restart to ready took 0.8 to 1.8 s and is not in the figure.
- The repeat may be served from a result cache; this run did not separate that out.
- The subgraph is Goldsky's keyless community endpoint,
  `https://api.goldsky.com/api/public/project_clnbcoajmebxn33wdbt98f439/subgraphs/nouns-mainnet/1.0.0/gn`,
  listed at <https://docs.goldsky.com/reference/community-subgraphs/nouns>.

### Correctness

3,916 delegates discovered, 415 with votes at B, 2,063 votes in total.

| compared with `getPriorVotes(address, B)` | mismatches |
|---|---:|
| nuthatch | 0 of 3,916 |
| subgraph | 0 of 3,916 |

`scripts/measure.py` also asserts equality for every set in every run (`raw/correctness.json`).
The address set comes from nuthatch's own events, so a delegate it missed entirely would not be in
it. The total of 2,063 was not compared with `totalSupply`.

## Where nuthatch loses

- Small and medium sets: at 1 address a plain `eth_call` (109 ms) beats a cold query (233 ms); at 7
  and 100 the multicall (108 and 138 ms) is about two to three times faster than cold.
- The subgraph needs no setup, no disk and no process, and was exactly right.
- You run it: a process, a disk, an RPC that serves old logs, upgrades and monitoring.
- Freshness: with the 5 minute poll interval used here (the default) answers can be about 25 blocks
  old (from the interval, not measured). A shorter interval costs more requests. The subgraph's
  freshness was not measured.
- No GraphQL in this setup: SQL over HTTP, the CLI or MCP.
- The 16 KB statement cap above.

## Not verified

Tip-following over hours, reorgs, provider credits, RAM while serving queries, concurrency or load,
parallel per-address RPC calls, a second machine or provider, and graph-node's own backfill.

## Repeat the measurement

Linux. Set `NUTHATCH_RPC`, and `B` to head minus 64.

```sh
B=26562766 BIN=nuthatch NEST=. OUT=raw CAP=3600 ./scripts/backfill.sh
kill "$(cat raw/dev.pid)"
B=26562766 BIN="$(command -v nuthatch)" NEST=. OUT=raw python3 -I scripts/measure.py
BIN=nuthatch NEST=/tmp/nouns-first ./scripts/first-query.sh
```

The committed `backfill.sh` drops a first-row probe that was in the version run: it asked the wrong
port and printed nothing. `first-query.sh` produced that figure instead.

## License

MIT OR Apache-2.0, as nuthatch.

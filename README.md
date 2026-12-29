# nuthatch

> **Any onchain data you need, ultrafast local indexing and ready to query by you and your agents 🧡**

[![ci](https://github.com/nuthatch-org/nuthatch/actions/workflows/ci.yml/badge.svg)](https://github.com/nuthatch-org/nuthatch/actions/workflows/ci.yml)
[![nuthatch-org/nuthatch MCP server](https://glama.ai/mcp/servers/nuthatch-org/nuthatch/badges/score.svg)](https://glama.ai/mcp/servers/nuthatch-org/nuthatch)
· Website: [nuthatch-indexer.com](https://nuthatch-indexer.com)

One Rust binary turns EVM contract events and account history into data on your own machine: query it with
SQL, HTTP or MCP, no Postgres, no subgraph to write.

## Three recipes to copy and paste

For macOS or Linux with Node 18 or newer (`git` too for the whale query, `jq` for the CSV). No API key:
all three use public RPCs, which are rate-limited and fine for a try-out
([bring your own](#bring-your-own-rpc-for-real-backfills) for real work). Start in an empty directory.

### a. Polymarket `OrderFilled`: whales and cash flow

Live trades on the current Polymarket exchange on Polygon:

```sh
mkdir market-nest && cd market-nest
npx -y nuthatch-indexer init 0xe3333700ca9d93003f00f0f71f8515005f6c00aa --chain polygon --alias market
npx -y nuthatch-indexer dev --detach --wait-rows --backfill 300
npx -y nuthatch-indexer sql 'SELECT block_number, side, makerAmountFilled, takerAmountFilled FROM market__order_filled LIMIT 5'
```

```text
 block_number | side | makerAmountFilled | takerAmountFilled
--------------+------+-------------------+-------------------
 99476940     | 0    | 2850000           | 5000000
 99476940     | 1    | 6000000           | 2580000
 99476940     | 0    | 4730000           | 11000000
 99476940     | 0    | 2850000           | 5000000
 99476940     | 0    | 2150000           | 5000000
(5 rows)
```

The first row is a buy (`side` 0) of 5 shares for 2.85 pUSD, both amounts with six decimals: a price of 0.57.

From an empty cache, download included, six runs of that block took 16 to 60 seconds, 35 at the median (one
busy Linux machine, 22 December 2026, nuthatch 5.25.6).

Then the whales. The ready-made [Polymarket nest](https://github.com/nuthatch-org/polymarket-nest) joins
the V2 and V3 exchanges into one `fills` view with `price`, `BUY`/`SELL` and amounts in pUSD:

```sh
npx -y nuthatch-indexer stop
cd ..
npx -y nuthatch-indexer init --from https://github.com/nuthatch-org/polymarket-nest
npx -y nuthatch-indexer dev --dir polymarket-nest --detach --wait-rows --backfill 300
npx -y nuthatch-indexer sql --dir polymarket-nest "SELECT maker AS wallet, count(*) AS fills, round(sum(usdc)) AS volume_pusd, round(coalesce(sum(usdc) FILTER (WHERE side = 'SELL'), 0) - coalesce(sum(usdc) FILTER (WHERE side = 'BUY'), 0)) AS net_cash_pusd FROM fills GROUP BY maker ORDER BY sum(usdc) DESC LIMIT 10"
npx -y nuthatch-indexer stop --dir polymarket-nest
```

`net_cash_pusd` is sales minus purchases inside the indexed window, **not PnL**: it leaves out open
positions, splits, merges, redemptions and fees. Sample Parquet files to download first:
[subgraphs.nuthatch-indexer.com/pm/](https://subgraphs.nuthatch-indexer.com/pm/).

### b. Uniswap on Base: LP fees

Fees earned by the liquidity providers of the Uniswap v3 WETH/USDC 0.05% pool over about the last hour:

```sh
mkdir base-lp && cd base-lp
npx -y nuthatch-indexer init 0xd0b53D9277642d899DF5C87A3966A349A798F224 --chain base --alias pool
npx -y nuthatch-indexer dev --detach --wait-rows --backfill 1800 --poll-interval 5s --rpc https://base.gateway.tenderly.co --rpc https://base-rpc.publicnode.com
for i in $(seq 60); do curl -s 127.0.0.1:8288/ready | grep -Eq '"lag_blocks":[0-9]{1,2},' && break; sleep 2; done
npx -y nuthatch-indexer sql 'SELECT count(*) AS swaps, sum(CASE WHEN amount0_dec > 0 THEN CAST(amount0_dec AS DOUBLE) ELSE 0 END) / 1e18 * 0.0005 * 0.75 AS lp_fee_weth, sum(CASE WHEN amount1_dec > 0 THEN CAST(amount1_dec AS DOUBLE) ELSE 0 END) / 1e6 * 0.0005 * 0.75 AS lp_fee_usdc, min(block_number) AS first_block, max(block_number) AS last_block FROM pool__swap'
npx -y nuthatch-indexer stop
cd ..
```

It is an estimate for the whole pool, not for one position: each swap's input, times the 0.05% fee, times
the three quarters left to LPs (the pool's `slot0` had the protocol taking one quarter on 24 December
2026; `pool__set_fee_protocol` records changes). For another v3 pool, change the address, the decimals
and the fee.

`--rpc` names the two endpoints to use, because one of the bundled Base ones was serving a stale head on
24 December 2026. The `for` line waits until the whole hour is indexed: `--wait-rows` returns at the first row.

### c. Wallet history to CSV, for tax

An account's token transfers and transactions, served Etherscan-shaped from your machine. Gnosis works
keyless. Put your address in `addresses` and in the two URLs below:

```sh
mkdir wallet-tax && cd wallet-tax
cat > nuthatch.toml <<'EOF'
[nest]
name = "wallet"
chain = "gnosis"
chain_id = 100
schema_version = 2
rpc_urls = ["https://rpc.gnosischain.com", "https://rpc.gnosis.gateway.fm"]

[address_history]
addresses = ["0x99e2af1564039f80dbc61fbb6a3c4627aea8f690"]
start_block = 49700000
EOF
npx -y nuthatch-indexer dev --detach --poll-interval 5s
for i in $(seq 150); do curl -s 127.0.0.1:8288/ready | jq -e '.served_through.transactions >= 49716000' >/dev/null && break; sleep 2; done
curl -s 'http://127.0.0.1:8288/api?chainid=100&module=account&action=tokentx&address=0x99e2af1564039f80dbc61fbb6a3c4627aea8f690&startblock=49700000&endblock=49716000' > tokentx.json
jq -r 'if .status != "1" then error(.result) else (["block","time","hash","from","to","token","value","decimals"], (.result[] | [.blockNumber,.timeStamp,.hash,.from,.to,.tokenSymbol,.value,.tokenDecimal])) | @csv end' tokentx.json > tokentx.csv
curl -s 'http://127.0.0.1:8288/api?chainid=100&module=account&action=txlist&address=0x99e2af1564039f80dbc61fbb6a3c4627aea8f690&startblock=49700000&endblock=49716000' > txlist.json
jq -r 'if .status != "1" then error(.result) else (["block","time","hash","from","to","value_wei","gas_used","gas_price","failed"], (.result[] | [.blockNumber,.timeStamp,.hash,.from,.to,.value,.gasUsed,.gasPrice,.isError])) | @csv end' txlist.json > txlist.csv
npx -y nuthatch-indexer stop
cd ..
```

That is about a day of history. The `for` line waits up to five minutes or so for it; a range that is
still not covered answers `NUTHATCH_INCOMPLETE` and `jq` fails. For a tax year, set `start_block`,
`startblock` and `endblock` to span it, and the same end block in the `for` line. A year is millions of
blocks, more than these public endpoints will serve quickly, so bring your own RPC. These are raw records
with no prices or fiat values, and an incoming transaction that moves no value is not listed. Base and BNB
Chain need your own archive RPC with tracing
([examples/paywalled-chains](examples/paywalled-chains/)); Ethereum needs one with `trace_filter`
([recipe](docs/rotki-wallets-with-claude.md)).

## Let your agent do it

Install the [skills](skills/), then give Claude Code tools that create a nest, index it and query it:

```sh
npx skills add nuthatch-org/nuthatch
claude mcp add nuthatch -- npx -y nuthatch-indexer mcp --authoring --dir "$HOME/agent-nest"
```

Then ask: *"index the Uniswap v3 WETH/USDC pool on Base and tell me the fees in the last hour"*. Every
`init` also writes a `.claude/skills/nuthatch/` skill into the nest, naming its own tables. Other MCP
clients are in [AGENTS.md](AGENTS.md#mcp), and more under [Point an AI at it](#point-an-ai-at-it).

## Live public nests

Proof you can poke before installing anything: [the public nests](https://nuthatch-indexer.com/nests) and
the [showcase](https://nuthatch-indexer.com/showcase), read-only, no key and no sign-up, rate-limited per
address. For example [Sablier on XDC](https://nuthatch-indexer.com/nests/sablier-xdc):

```sh
curl -sG https://nuthatch-indexer.com/nests/sablier-xdc/sql --data-urlencode 'q=SELECT count(*) FROM lockup_v2_0__create_lockup_linear_stream'
claude mcp add --transport http sablier-xdc https://nuthatch-indexer.com/nests/sablier-xdc/mcp
```

How they run: [docs/public-nests.md](docs/public-nests.md).

## Where next

**Your own contract:** stop this nest with `npx -y nuthatch-indexer stop` (every nest uses port 8288 unless
told otherwise), then repeat the block in a new directory with your address and your own `--alias`, the
table prefix. Leave out `--chain` and `init` finds the chain.

- **Table names:** `npx -y nuthatch-indexer sql "SHOW TABLES"` lists them, one per event. From the release
  after 5.25.7, `dev` also prints a query for a table that has rows.
- **Quiet contract:** `--backfill 300` reads the last 300 blocks, about an hour of mainnet. If yours emits
  less often than that, start with a larger number: `--backfill` is ignored once blocks are indexed.

The longer version, with the RPC choice in plain words, is
[your contract's event history as SQL, and over MCP to your agent, in 10 minutes](docs/quickstart-your-contract.md).

**No Node?** `curl -fsSL https://nuthatch-indexer.com/install.sh | sh` installs the binary. Then type
`nuthatch` wherever these commands say `npx -y nuthatch-indexer` ([install to first query](#quickstart-install-to-first-query)).

**Measured** on one contract and range, each tool from an empty directory along its own quickstart
(WETH, 1,000 blocks, 49,354 logs, one keyless RPC; method and caveats in the
[comparison](docs/comparison-time-to-first-query.md), 17 November 2026, nuthatch 5.22.0):

| | nuthatch | Ponder 0.18.9 | Envio 3.15.0 | graph-node 0.45.0 |
|---|---|---|---|---|
| Range indexed | **16.0 s** | 216 s | 216 s | 567 s |
| Code or config typed | none | about 110 lines | 5 lines | 2 lines |
| Time to first query | 1.0 s | 2.9 s | 26 s | 189 s |

**Headless:** `nuthatch dev --detach --wait-rows --backfill 300` returns once the first row is
indexed, and `nuthatch stop` stops it. Exit codes: [docs/cli-errors.md](docs/cli-errors.md).

Got here from an `eth_getLogs` error? Each has a page: [`query returned more than 10000 results`](https://nuthatch-indexer.com/docs/errors/query-returned-more-than-10000-results/),
[`Log response size exceeded`](https://nuthatch-indexer.com/docs/errors/log-response-size-exceeded/),
[`exceed maximum block range`](https://nuthatch-indexer.com/docs/errors/exceed-maximum-block-range/),
[`query timeout exceeded`](https://nuthatch-indexer.com/docs/errors/query-timeout-exceeded/),
[`limit exceeded` on BNB Chain](https://nuthatch-indexer.com/docs/errors/bnb-chain-limit-exceeded/) and
Etherscan's [`Free API access is not supported for this chain`](https://nuthatch-indexer.com/docs/errors/free-api-access-is-not-supported-for-this-chain/).

**For AI coding agents:** [AGENTS.md](AGENTS.md) is install, init, a headless `dev`, query and MCP
setup for every common client, as commands to paste.

**Also:** self-hosted Etherscan-compatible history for the chains that lost their free tier.
Base and BNB Chain, plus Gnosis, on your own RPC (Base and BNB Chain need an archive node with tracing): [examples/paywalled-chains](examples/paywalled-chains/).

## Quickstart: install to first query

The same path with the installed binary, on WETH: 6 to 25 seconds in six cold runs, by the table below.

```sh
curl -fsSL https://nuthatch-indexer.com/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
mkdir weth-nest && cd weth-nest
nuthatch init 0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2 --chain mainnet --alias weth
nuthatch dev --detach --wait-rows --backfill 300
nuthatch sql 'SELECT block_number, src, dst, wad FROM weth__transfer LIMIT 5'
```

**Needs `curl` (and `git`, until `init --from` stops needing it) on the machine; nothing else.**

**How long it takes (measured 15 December 2026, nuthatch 5.25.6, three cold runs each on Debian 13 and
Ubuntu 24.04 in a docker-less rootfs with an empty `HOME` and no caches, one host, one network, not a
fresh VM).** Seconds, min / median / max over the 3 runs on each:

| step | Debian 13 | Ubuntu 24.04 |
|---|---|---|
| install | 2.0 / 2.1 / 2.2 | 2.0 / 2.0 / 2.1 |
| `init` | 2.9 / 22.2 / 22.4 | 21.9 / 22.0 / 22.2 |
| `dev --detach --wait-rows --backfill 300` | 0.78 / 0.79 / 0.81 | 0.78 / 0.80 / 0.80 |
| `sql` | 0.03 / 0.04 / 0.04 | 0.03 / 0.03 / 0.04 |
| **total** | **5.9 / 25.1 / 25.3** | **24.8 / 24.8 / 25.2** |

`init` took 2.5 to 2.9 s in 3 of the 8 runs we made (the 6 tabulated plus 2 earlier fast runs not tabulated; the
one fast tabulated run is Debian's 2.9 s, the 5.9 s total) and about 22 s in the other 5, with the same command.
The likely cause, reproduced on 22 December 2026: `rpc.mevblocker.io`, one of the two bundled mainnet endpoints,
leaves some requests unanswered, and each one held `init` for its 20 s timeout. From the release after 5.25.7,
`init` and `add` ask the next endpoint after 2 s: 8 runs on one Mac that hit such a request took 4.4 to 4.7 s,
against 22.2 to 22.6 s for 3 before the change. The table is not yet re-measured. Your time depends on your link and on
the bundled public RPCs: `init` prints an ETA, and `--wait-rows` gives up after 300 s (exit 11, the nest
keeps running). Six runs on one host, so a floor and a typical case, not a promise.

`dev --detach` runs in the background and returns once the first row is indexed, so the query works in
the same terminal. `sql` asks the running instance on `127.0.0.1:8288`; if `dev` was started with
`--listen 127.0.0.1:8299` (because 8288 is taken), add `--url http://127.0.0.1:8299` to `sql` and `mcp`.
Once caught up, `dev` checks for new blocks every 5 minutes by default, so a query a minute later can show
the same `max(block_number)`; add `--poll-interval 12s` to follow the tip closely (each poll costs RPC calls).
`nuthatch stop` stops it.
If port 8288 is taken, `dev` exits with `127.0.0.1:8288 is already in use`: pass `--listen 127.0.0.1:18288` to `dev` and `--url http://127.0.0.1:18288` to `sql`.

The installer covers macOS Apple Silicon and Intel, and Linux x86_64 and aarch64, and the `export`
adds its directory, which a fresh macOS shell lacks. `init` indexes WETH on mainnet. The block
carries no `#` comments because zsh, the macOS default, does not treat a pasted `#` as one: it
passes the rest of the line on as arguments.

The Linux binary needs glibc 2.35 or newer to run from 4.1.0, which is also what it is built on;
4.0.x ran on 2.34; older systems and Alpine have a static x86_64 build. On other platforms, build
from source with Rust 1.95.0 ([docs/install.md](docs/install.md)).

`mkdir weth-nest` is where the nest goes. `init` writes `nuthatch.toml`, `abis/` and the rest into
the current directory, and an empty one keeps a home directory clear of them. `init` creates a
**nest**: the directory, holding the contract's ABI, its config and, once `dev` runs, its indexed
data. `--backfill 300` starts 300 blocks behind the tip, about an hour of mainnet, so there
are rows to query within seconds on the bundled public endpoints. Without it, `dev` backfills from the
contract's deployment block: for WETH that is 21 million blocks, a long backfill on free public endpoints
and a job for your own RPC (`--rpc`).

How fast that is, measured against Ponder, Envio and a subgraph, is in the
[time-to-first-query comparison](docs/comparison-time-to-first-query.md), with the scripts that rerun it.

### Bring your own RPC for real backfills

The endpoints a new nest is given are for this try-out. On the bundled mainnet pair, `nuthatch doctor`
recommends a `--window` that depends on the contract: for USDC, 160 (Tenderly) and 80 (mevblocker), and a
quieter contract gets a much wider one. Run `nuthatch doctor --address <yours>` for your own number. Both
are rate-limited. A 300-block window of USDC went over Tenderly's 20,000-log cap, so the same `--backfill 300` that
finishes for WETH can stall on a busier contract. On a fast chain such as Base the nest can also stay
behind a tip that moves faster than the shared endpoints answer. When `dev` is more than 50 blocks behind
the tip and has not closed the gap between two of its once-a-minute checks, it logs a `not catching up`
warning that points back here.

Use your own node or a paid endpoint. `--rpc` replaces the bundled pool. Run `nuthatch stop` first if
the nest is still running, then pick one of the two `dev` commands below. On a nest with no data, the
first indexes the last 300 blocks and the second backfills from the deployment block. A nest that already
has data, including the one from the quickstart, resumes where it stopped under either. To backfill that
one from deployment, stop it and remove `nuthatch.redb` and `segments` (this deletes its indexed data)
before the second.

```sh
export NUTHATCH_RPC=https://your-endpoint.example
nuthatch dev --backfill 300
nuthatch dev
```

From 5.24.2 both `init` and `dev` read `NUTHATCH_RPC`, so the URL stays out of argv and ordinary
process-list output (`ps`). Typing `export NUTHATCH_RPC=...` at the prompt still goes into shell
history, like any other command. `--rpc https://your-endpoint.example` does the same job as an
explicit flag, but it also puts the URL on the command line.

`init` never writes the `NUTHATCH_RPC` URL into `nuthatch.toml` (the file is not gitignored, so a keyed
URL there would be published by `git add -A`); `dev` and `start` read the variable each run. A URL
you want kept in the file goes in `rpc_urls` by hand, and `init --rpc` warns when it writes one that
looks keyed. `init` exits non-zero when the endpoint you supplied answers HTTP 401 or 403. More,
including how to probe an endpoint first, is under [Bring your own RPC endpoint](#bring-your-own-rpc-endpoint).

| | Needs a subgraph | Needs handler code | Data comes from | What you run | Query with |
|---|---|---|---|---|---|
| **The Graph** | yes | yes (AssemblyScript) | indexers on the network | nothing, or graph-node + Postgres + IPFS | GraphQL |
| **Ponder** | no | yes (TypeScript) | your RPC endpoint | Node.js, plus Postgres in production | SQL, GraphQL |
| **nuthatch** | no | no: tables come from the ABI | your RPC endpoint | one binary | SQL, HTTP, MCP |

Like Ponder, nuthatch reads the chain over JSON-RPC, so it needs an endpoint, and a provider may
charge for one. The public endpoints it bundles are for trying it out, not for keeping it running.
It complements The Graph rather than replacing it: a subgraph serves an application from a network
of indexers, while a nest puts a contract's history in a database on your own machine.

**Why.** Getting at a contract's history usually means writing a subgraph or handler code, running a
database, or renting someone else's copy. nuthatch generates the tables from the ABI, runs as one
process with nothing else to install, and keeps the data on your machine: at most 2 GB of RAM per
chain, no telemetry unless you opt in, no account. The built-in MCP server lets Claude or any MCP client query it.

---

## What you get

- **No authoring.** `init 0xAddr` resolves the ABI (Sourcify, then Etherscan), generates the schema and
  decoders, and scaffolds the project. You write nothing.
- **No infra.** A single Rust binary. Embedded mode needs no Postgres, no Docker, no IPFS.
- **It's just SQL.** Your contract's events become per-event tables you query with real analytical SQL -
  the live tip *and* sealed history, one surface.
- **It's yours, and it's small.** ≤2 GB RAM for single-chain tip-following, CI-enforced. No telemetry by
  default, no mandatory API token, ever: the one opt-in is a head count at `init` (`nuthatch count`),
  and [its totals are public](https://nuthatch-indexer.com/count). Most people say no or are never asked, so
  they are floors.

---

## Who runs it

- **[Lodestar](https://www.lodestar-dashboard.com)**, an analytics dashboard for The Graph Protocol on
  Arbitrum One, served its panels from self-hosted nests instead of The Graph gateway until the
  deployment was withdrawn on 2026-10-13 ([record](docs/release-gate.md)).
- **[GraphOps](https://graphops.xyz)**, an indexer and core developer on The Graph, is a design
  partner. Its feedback is what led to maintained entities ([RFC-0041](docs/rfcs/0041-authored-incremental-entities.md)).

An earlier example, now finished: **[Arcaidia](https://arcaidia.io)**, a speed layer over Circle's
CCTP built at ETHOnline 2026, read its indexed state from two nests on Ethereum Sepolia and Arc
Testnet: its solver discovered intents there, its settlement agent tracked CCTP there, and its web
console rendered from them. The nests were stopped on 2026-09-29.

More at [nuthatch-indexer.com/stories](https://nuthatch-indexer.com/stories).

There is no hosted platform. We will run a nest for you on the stock binary, with no billing and no
accounts: ask on the [Discord](https://discord.gg/p9Xc45txWa).

---

## Install

```sh
curl -fsSL https://nuthatch-indexer.com/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
```

That downloads the prebuilt binary for your platform from the latest release, verifies its SHA-256,
and installs it to `~/.local/bin` (override with `NUTHATCH_INSTALL_DIR`). **No compiler is
involved.** A stock macOS shell does not have `~/.local/bin` on its `PATH`, which is why the block
exports it; add the same line to `~/.zshrc` (or `~/.bashrc`) to keep it for new terminals. Prebuilt binaries cover macOS on Apple Silicon and Intel and Linux x86_64 and aarch64 (aarch64 from the release after 4.11.0, Intel Mac from the release after 5.16.0) and are attached to every
release with their checksums, if you would rather fetch one by hand. The Intel Mac binary is the
default build only. It is cross-compiled on Apple Silicon, and the weekly live smoke runs it on an
Intel CI runner.

**The Linux binary is dynamically linked and needs one thing**, measured off the published
artifact with `objdump -T` rather than inferred:

- **glibc 2.35 or newer** - the measured ABI floor, and also what the release is *built* on. Up to
  4.0.2 the binary referenced no symbol newer than `GLIBC_2.34`, so 2.34 was what you needed to run
  it and 2.35 only what we compiled it on ([#978](https://github.com/nuthatch-org/nuthatch/issues/978));
  4.1.0 references `hypot` at `GLIBC_2.35`, where libm re-versioned it, so the two numbers now agree.

It links `libc`, `libm` and `libgcc` and no C++ runtime. Releases before 4.1 embedded DuckDB and
also needed libstdc++ from GCC 11.

Debian 12 and Ubuntu 22.04 clear it. RHEL 9 and Amazon Linux 2023 ship glibc 2.34 and ran 4.0.x; from
4.1.0 they need the source build, or `nuthatch-x86_64-unknown-linux-musl.tar.gz`, a static build with
no glibc floor (from the release after 5.16.0; it uses musl's allocator, not jemalloc, so its behaviour
under load is unmeasured).

**Verify who built it.** Every release binary carries a build provenance attestation, which a
checksum cannot give you. It needs the [GitHub CLI](https://cli.github.com) signed in (`gh auth login`):

```sh
gh attestation verify nuthatch-x86_64-unknown-linux-gnu.tar.gz --repo nuthatch-org/nuthatch \
  --signer-workflow nuthatch-org/nuthatch/.github/workflows/release.yml --source-ref refs/tags/v<version>
```

**From source**, which is the only route on a platform we do not publish a binary for:

```sh
rustup toolchain install 1.95.0
cargo +1.95.0 install --git https://github.com/nuthatch-org/nuthatch nuthatch
```

The `+1.95.0` is required: `cargo install --git` ignores the repo's toolchain pin, and a newer
default toolchain fails to compile a dependency.

**Container images** are published per release to `ghcr.io/nuthatch-org/nuthatch` - `:<version>` for
embedded, `:<version>-scaled` for the scaled build. The image ships the *same binary attached to the
release*, so the two cannot drift.

[docs/install.md](docs/install.md) has the detail behind each of these: how the ABI floor is measured,
what the attestation proves and what `--repo` is for, and why the toolchain pin exists.

**Chains.** Ethereum, Arbitrum One, Base, BSC, Polygon, Gnosis, Optimism, Monad and Robinhood Chain are *built in*, with
measured public endpoints and tuned finality settings - **omit `--chain` and nuthatch probes each for
your contract's bytecode and picks the one it lives on.** Point at your own node with `--rpc`.

**Any other EVM chain works too** - World Chain, Base Sepolia, your own devnet. Name the chain and
say where it lives:

```sh
nuthatch init 0xADDR --chain world-chain --rpc https://your-endpoint.example
```

The chain id is read **from the endpoint itself**, so there is nothing to look up or type wrong. On
one of the nine built-in names `--rpc` is not consulted for the chain id, but it **is** the pool: your
endpoints replace the bundled public ones outright. Omit `--rpc` on an unregistered name and the
refusal tells you the remedy.

See [running an unlisted EVM chain](docs/operators.md#running-an-unlisted-evm-chain) for the
finality caveat, which is the part worth reading: a chain whose `finalized` tag runs close to the tip
needs a depth-based policy instead, or you seal immutable Parquet that could never be corrected.

### Bring your own RPC endpoint

**nuthatch assumes a paid RPC endpoint, or your own node, for anything you intend to keep running.**
That is the golden path.

Worth knowing, since we are being precise about it: most figures currently in
[`docs/benchmarks.md`](docs/benchmarks.md) were measured against *public* endpoints, and that is a
known weakness of those numbers rather than a recommendation - a benchmark taken through a
rate-limited endpoint measures the endpoint. On one workload the network was **99.3% of backfill wall
clock** (the same tape live against a public endpoint and replayed from disk, 2026-08-23, in
`docs/benchmarks.md`), which is why the replay rig (RFC-0039) exists and why those figures carry that
caveat on the page itself.

The free public endpoints bundled per chain exist for one job: so `init` → `dev` works with **zero
setup**. Treat them as testing and initial validation. Why they are not fine for real work, said here
rather than discovered at 3am:

- **They are rate-limited and shared**, and throughput varies by the hour.
- **They fail intermittently, and not always loudly.** nuthatch fails over across the pool and
  retries, but a window that every endpoint refuses stalls until one recovers; `/ready` reports
  `stalled` when that happens.
- **Deep backfills will crawl or stop**, and many free endpoints prune old blocks, so a backfill from
  a 2020 deploy block can fail partway.

**Check an endpoint before you trust a backfill to it.** `nuthatch doctor` probes one and reports the
largest `getLogs` window it will actually serve, its batch limit, and whether it has archive history -
measured, not taken from the provider's documentation:

```sh
nuthatch doctor --rpc https://your-endpoint.example --address 0xADDR
```

The last line on stderr is a "Worked? Broke?" pair of prefilled GitHub issue links (version, OS,
architecture, command and duration; no paths, hosts or addresses). Nothing is sent: it only prints.
`--json` omits it, and `NUTHATCH_NO_FEEDBACK=1` turns it off. `nuthatch init` and `nuthatch dev` print
the same line, under the same two rules: `init` at the end (success or failure), `dev --detach` when it
returns, and a foreground `dev` once, when the first rows land (or when it ends, if none did).

**Use your own endpoint for anything you care about** - your own node, or a paid provider:

```sh
export NUTHATCH_RPC=https://your-endpoint.example/arbitrum
nuthatch init 0xADDR --chain arbitrum-one
nuthatch dev
```

`init` and `dev` read `NUTHATCH_RPC` from 5.24.2. `init` leaves that URL out of `nuthatch.toml`, which is not gitignored; set the variable again for `dev`. A URL you put in `rpc_urls` yourself stays in the file.

The explicit flag still works, and puts the URL in `ps` and shell history:

```sh
nuthatch init 0xADDR --chain arbitrum-one --rpc https://your-endpoint.example/arbitrum
nuthatch dev --rpc https://your-endpoint.example/arbitrum
```

`--rpc` is repeatable, and nuthatch round-robins across the pool with per-endpoint health tracking, so
listing two or three endpoints gets you failover as well as throughput. Every endpoint in a pool must be
on the **same chain** - nuthatch verifies this at startup and refuses to run against a mixed pool, since
indexing against the wrong chain corrupts state silently.

---

## Querying your data - the whole point

Every declared event becomes a table named `{alias}__{event}` (e.g. `usdc__transfer`), carrying the
event's fields plus `block_number`, `block_hash`, `block_timestamp`, `tx_hash`, `log_index`,
`address` and a `_seq` ordinal.

> Since 3.11 `block_timestamp` is taken from the log, where current execution clients put
> `blockTimestamp`. A node that leaves it out costs a block-header round trip per block: on OBIB
> case 1, before 3.11, that took the backfill from 74.8 s to 1,689 s, 22.6x
> ([RFC-0029 §4c](docs/rfcs/0029-the-fastest-indexer.md), 2026-07-31). A nest that will never ask a
> time-series question can drop the column with `init --no-timestamps`. It is an **init-time**
> choice: changing it later is a breaking schema change and
> a full re-index, so it is worth a moment's thought and is deliberately not a flag you can flip.
> [Details](docs/operators.md#configuration-surface).

```sh
# one-shot from the terminal (prints an aligned table; --json to pipe to jq)
nuthatch sql 'SELECT src AS sender, count(*) AS n FROM weth__transfer GROUP BY 1 ORDER BY n DESC LIMIT 5'

# or over HTTP, against a running `nuthatch dev`
curl 'localhost:8288/sql?q=SELECT%20count(*)%20FROM%20weth__transfer'
```

- **`nuthatch sql`** queries the local store when `dev` is stopped, and transparently falls back to the
  running instance's API when `dev` holds it - the same command works either way.
- **A degraded nest says so.** If a sealed segment is unreadable, nuthatch serves the rest of the table
  rather than failing your query - but it will not let that pass silently. `/sql` returns `degraded`
  and `degraded_tables` naming the affected tables, `nuthatch sql` prints a warning line, and the MCP
  server carries the same notice. The caveat is a fact about the *nest*, not about the row count you
  happened to get, so it appears whether or not this particular query touched the gap.
- **A failed query tells you how to fix it.** An engine error is classified against the nest's own
  schema and a hint is appended after the engine's raw message: an unknown table names the closest
  real one, a view that failed to *build* says so rather than "does not exist", and a Solidity `bool`
  column, stored as exact text `'true'`/`'false'`, explains why it blows up inside `COALESCE`, `CASE`
  and `bool_and`. Same treatment on `/sql`, the MCP `sql` tool and `nuthatch sql`.
- **Hot + cold in one surface.** Queries span the live unsealed tip (redb) *and* sealed history
  (Parquet), transparently - you never think about the boundary.
- **Big-int friendly.** `uint256` values are exact text; amounts that fit in 38 digits also get a
  `{col}_dec` DECIMAL view. `SUM(value_dec)` is those values: a full-width word is NULL and is not a
  term. `WHERE NOT {col}_overflow` writes the same sum out. Ids, nonces and hashes stay on the raw
  column.
- **Columns, not objects, when you want them.** Send `Accept: application/vnd.apache.arrow.stream`
  (or `format=arrow`) to `/sql`, or the `Accept` header to `/q/{name}`, and the rows come back as an
  Arrow IPC stream that pyarrow, Polars, DuckDB or Arrow JS read directly, with the envelope in the
  `x-nuthatch-answer` header. Same rows as the JSON answer, same caps; worth it for exports, not
  point reads. The flight build (`nuthatch-flight-<target>.tar.gz` on a release, or `--features
  flight`) also serves Arrow Flight SQL (`dev --flight`), proven with ADBC's Flight SQL driver. See
  [operators.md](docs/operators.md) (RFC-0079).
- **What happened, and where did the tokens go.** `nuthatch diff --from X --to Y` (or `--block`,
  `--tx`, `--since-last`) tells a range in fixed sentences with exact amounts: every ownership,
  pause, upgrade and role change, the largest movements per token, new holders, approvals with
  unlimited ones named, and every other table counted. `--flow` draws the token flow as text, JSON,
  DOT or Mermaid. The same document comes from `GET /diff` and the MCP `diff` tool, and every output
  ends with what the nest cannot see (RFC-0071).
- **AI-native.** A Model Context Protocol server is compiled in (`nuthatch mcp`) - point Claude (or any
  MCP client) at your indexer and ask your contract's data in plain English, fully offline.

---

## How fast is it

We ran **someone else's** benchmark rather than writing our own: Sentio's
[OBIB](https://github.com/sentioxyz/open-blockchain-indexer-benchmark).

**Case 1** indexes `Transfer` from LBTC across 22.2M Ethereum blocks.

| | |
|---|---|
| wall clock | **74.8 s** (median of 3) |
| events | **294,278** (matches Sentio's own README exactly) |
| RPC requests | **321** |
| peak RSS | **320 MB** |
| measured | commit `8e94f6c`, 2026-07-30, Alchemy, 11-core laptop: [`docs/bench/obib-case1.json`](docs/bench/obib-case1.json) |

**Case 2** is case 1's contract with per-account balances, and OBIB's implementations get them with one
`balanceOf()` per account. **We make none.** For a plain ERC-20 the balance *is* the transfer history,
so we index the token's whole life instead and derive it - trading 2.5M extra blocks of cheap `getLogs`
for zero `eth_call` round trips.

| | |
|---|---|
| wall clock | **49.2 s** (median of 3) |
| accounts | **7,634** - OBIB's published figure, exactly |
| `eth_call` round trips | **0** |
| RPC requests | **136** |
| peak RSS | **325 MB** |
| measured | commit `5a81a37`, 2026-08-07, Alchemy, 11-core laptop: [`docs/bench/obib-case2.json`](docs/bench/obib-case2.json) |

Reference times for the same case, from OBIB's README: Sentio 7.78 min, Envio 8.54 min, Subsquid
46.85 min.

**Two caveats, stated rather than buried.** First, this is deliberately not like-for-like on *range*:
OBIB windows to 100,001 blocks, we index 2,611,334. On OBIB's own range we take **9.3 s** - but that
run cannot produce the case's output at all, because absolute balances need history from before the
window, which is precisely why the benchmark makes the RPC calls. Second, "derived" is proven rather
than asserted: at the pinned end block, 39 sampled accounts - the ten largest, ten smallest non-zero,
ten zero-balance and ten by address order - **all matched `balanceOf()`**, including every zero-balance
account, which is the case an off-by-one in the ledger would betray. The count is 7,634 and not 7,635
because `0x0` is the mint/burn counterparty rather than a holder.

**Case 6** is the factory-template case: the Uniswap V2 factory over blocks 19,000,000-19,010,000,
discovering pairs from `PairCreated` and indexing `Swap` on every child it finds. No per-child config,
no redeploy, one rule.

| | |
|---|---|
| wall clock | **4.67 s** (median of 5; runs 4.5-5.4 s) |
| events | **35,271** = **35,039** swaps, matching OBIB's expected count exactly, plus the 232 `PairCreated` rows |
| children discovered | **232** |
| RPC requests | **14** |
| peak RSS | **229 MB** (median; 205-251 MB across runs) |
| measured | nuthatch **4.7.0**, the published `aarch64-apple-darwin` release binary, against Tenderly's keyless public gateway (`mainnet.gateway.tenderly.co`), on an 18-core Apple M5 Pro with 48 GB, 2026-10-05 |
| artifact | [`docs/bench/obib-case6-4.7.0-tenderly-2026-10-05.json`](docs/bench/obib-case6-4.7.0-tenderly-2026-10-05.json), with the binary's sha256, the command and every run in [the note beside it](docs/bench/obib-case6-4.7.0-tenderly-2026-10-05.md) |

The figure this table used to show, **49.5 s** with 16 requests and 247 MB, is **withdrawn: 1.0.1 on
a closed Alchemy account**. Nobody, us included, can rerun it. Its report stays in the tree as
[`docs/bench/obib-case6.json`](docs/bench/obib-case6.json) for the record, not as a claim.

For scale, OBIB's own published figures for case 6 differ between its two tables: its results table
gives Envio HyperIndex **1.92 min**, Subsquid 5.34 min and Sentio 14.36 min, while its case-6 page
reports Envio at **30 s** from an earlier round. We quote both, and neither is a like-for-like
ranking: those runs were on other machines, other days and other endpoints, and Envio and Subsquid
serve this from their own pre-indexed networks, where nuthatch runs against plain JSON-RPC.

Cases 1 and 2 were measured in July and August 2026 against the same Alchemy account case 6's old
figure is withdrawn for, so nobody can rerun those two as they were; they stay because their
artifacts carry commit, provider and hardware. The artifacts are
[`docs/bench/obib-case1.json`](docs/bench/obib-case1.json),
[`docs/bench/obib-case2.json`](docs/bench/obib-case2.json),
[`docs/bench/obib-case6-4.7.0-tenderly-2026-10-05.json`](docs/bench/obib-case6-4.7.0-tenderly-2026-10-05.json);
`nuthatch bench backfill` re-runs any of them.
The case-2 nest is committed at [`obib-case2/`](obib-case2/) - keyless, so the endpoint arrives via
`--rpc`, and verified to rebuild from a clean checkout.
The case-6 nest is published at [`nuthatch-org/obib-case6`](https://github.com/nuthatch-org/obib-case6)
so the run can be reproduced rather than believed, and is submitted upstream as
[sentioxyz/open-blockchain-indexer-benchmark#3](https://github.com/sentioxyz/open-blockchain-indexer-benchmark/pull/3).
Case 6 needs no account at all: the release binary, that nest and the public gateway are the whole
setup.

**Wall clock on a shared endpoint is the provider's number as much as ours.** On the withdrawn Alchemy
setup we checked whether provider caching flattered the case-6 figure by re-running an adjacent,
never-fetched range of the same size: **48.2 s** against 49.5 s
([`obib-case6-cold-control.json`](docs/bench/obib-case6-cold-control.json), 2026-08-04), so caching
was not the explanation. The event count was the same in every run, and so was the request count for
a given version: **16** then, **14** on 4.7.0 in all five runs. Those are the honest measure of range
control.

Two things the case 1 number is worth knowing about:

- **It did not finish at all before v0.9.0.** Alchemy returns its oversized-range refusal as HTTP
  **400**, which our status classifier did not enumerate - so a window that needed splitting was
  retried unchanged, forever. Running an outside benchmark found a defect that our own testing had not.
- **Most of the original wall clock was buying `block_timestamp`** - one serial round trip per block,
  for a column that workload never stores: 1,689 s with timestamps against 74.8 s without, on the
  same range and endpoint ([RFC-0029 §4c](docs/rfcs/0029-the-fastest-indexer.md), 2026-07-31).
  Timestamps are now demand-driven and the log window adapts to what an endpoint will actually serve.

Case 6 found a defect too, in the harness rather than the indexer: `bench backfill` fetched a fixed
address list, so a **factory nest was measured without its children** - 232 events in 2.6 s against an
expected 35,039, reported as a success ([#310](https://github.com/nuthatch-org/nuthatch/issues/310)).
Running an outside benchmark has now found two things our own testing did not.

**Analytical queries** run on [Burrmill](https://github.com/nuthatch-org/burrmill), our engine on
DataFusion, over sealed Parquet. Until 4.1 they ran on DuckDB, and the change was not made for speed:
on our largest nest, through `/sql`, Burrmill took about **2.5 times DuckDB's time** per statement
with eight times the memory allowed to each session, measured 2026-10-01 for the
[4.1.0 release notes](docs/releases/v4.1.0.md). What it buys is one language in the binary and exact
arithmetic that refuses rather than wraps. The reasons and the log of the switch are in
[Replacing DuckDB, after all](https://nuthatch-indexer.com/blog/replacing-duckdb-after-all).

---

## How it works (the 30-second version)

```
RPC ingestion  →  deterministic decode  →  redb hot store (the unsealed tip)
                                                            │
                                        past finality  →  content-addressed Parquet segments
                                                            │
                                        Burrmill reads segments read-only   →  SQL (hot ∪ sealed)
```

- **One cursor per chain.** It follows the tip over `eth_getLogs`, decodes each window into the hot
  store, and seals a segment once its blocks are past the chain's finality (a depth of 64 on mainnet;
  a tag or a depth per chain). Reorgs only ever touch the hot store; a sealed segment is never
  rewritten.
- **Deterministic core.** Decode, reorg handling and entity derivation are deterministic and
  re-executable: same inputs, same content-addressed output. No LLM sits in the data path.
- **Single writer, read-only queries.** One ingestion thread writes; `/sql` attaches read-only.
  Analytical SQL has run on [Burrmill](https://github.com/nuthatch-org/burrmill), our engine on
  DataFusion, since 4.1.0; DuckDB was the engine before that and is no longer in the binary.
- **Derived tables are circuits.** The three built-in relations and any entity declared in
  `entities.toml` are maintained by DBSP as blocks arrive; a reorg is a retraction. On Arbitrum,
  `[extract] l1_blocks = true` adds a table of each block's L1 block number (4.6.0).
- **History travels.** `publish` mirrors a nest's sealed segments to a bucket and `seed` starts a nest
  from one instead of backfilling (4.9.0); a public mirror of four Graph Protocol nests is at
  [nuthatch-indexer.com/mirror](https://nuthatch-indexer.com/mirror).
- **A release is gated before it reaches production.** The candidate serves a copy of a production
  nest under its production budget, answers the statements that nest actually receives, and every
  answer is compared with production's ([docs/release-gate.md](docs/release-gate.md)). It exists
  because 4.1.1 passed CI and refused the dashboard's views within minutes of deployment.

---

## Point an AI at it

nuthatch has a Model Context Protocol server compiled in, so a coding agent can query your contract's
data in plain English - offline, no phone-home.

An agent with one shell cannot run `nuthatch dev` in the foreground, which never returns. Detach it
and wait for a first row (it exits non-zero if `dev` died or the port is taken by another process),
then query:

```sh
nuthatch dev --detach --wait-rows --backfill 300
nuthatch sql "SELECT count(*) FROM weth__transfer" --json
```

Then wire the client. `nuthatch mcp --print-config` prints a config for Claude Code, and
`--client` prints the file for one client: `claude`, `cursor`, `codex`, `vscode`, `windsurf` or
`gemini`. [AGENTS.md](AGENTS.md#mcp) has each one written out.

```sh
nuthatch mcp --print-config --client cursor
claude mcp add nuthatch -- nuthatch mcp --url http://127.0.0.1:8288
```

No binary installed? `npx -y nuthatch-indexer` downloads the release for your platform, checks its
SHA-256 and runs it, so `claude mcp add nuthatch -- npx -y nuthatch-indexer mcp --url http://127.0.0.1:8288`
works too ([npm/](npm/README.md)).

A runtime hosting several nests serves nothing at its root: point `--url` at one mount, `http://127.0.0.1:8288/<alias>` (or `/<tenant>/<alias>`). `GET /nests` lists them.

A nest behind a gateway that wants a bearer token: `--token-env NEST_TOKEN` names the variable that
holds it (`NUTHATCH_MCP_TOKEN` is read by default), so the token never goes on the command line.

No nest yet? `nuthatch mcp --authoring --dir <dir>` also offers `init_nest`, `start_indexing` and
`index_status`, so the agent can create the nest and index it without a shell.

Then just ask: *"what are the top USDC holders?"* - the agent writes the SQL and runs it against your
nest. (Making that correct on the first try is the [semantic-layer work](docs/rfcs/0016-governed-semantic-layer-and-agent-grade-mcp.md).)

**Teach your agent to *build* nests too.** Install the builder skill and an agent can drive nuthatch
itself - `init`, config, factories, compliance, multi-nest runtimes, troubleshooting - before you even have a nest:

```sh
npx skills add nuthatch-org/nuthatch              # any agent the skills CLI knows
cp -r skills/nuthatch-builder ~/.claude/skills/   # or, from a clone, by hand
```

In Claude Code, the plugin installs the skills and the MCP server together:

```text
/plugin marketplace add nuthatch-org/nuthatch
/plugin install nuthatch@nuthatch
```

The plugin itself is the self-contained `plugin/` folder (its `skills/` mirrors `skills/`, checked by a test).
Cursor reads the same repository as a plugin (`.cursor-plugin/`), and `rules/nuthatch.mdc` is
a rule to copy into a project's `.cursor/rules/`. Besides the builder, `skills/` holds
`nuthatch-subgraph-port` and `evm-indexing`, a short skill that answers to the task ("index this
contract's events") rather than to the product's name.

Its CLI/config references are generated from the binary and CI-checked for drift, so the skill never
lies about a flag ([RFC-0017](docs/rfcs/0017-builder-skill.md)).

---

## Use it from Grok Bot

Ask onchain questions in plain English ("who accumulated the most PEPE this week?"). The skill indexes recent ERC-20 Transfers (or any event you name) from public RPCs (no API key) into a local SQL store; the bot writes the SQL.

Install:

    npx skills add nuthatch-org/nuthatch --skill nuthatch-query -a claude-code -g

Or paste to Grok Bot: `install the nuthatch-query skill from https://github.com/nuthatch-org/nuthatch/tree/main/skills/nuthatch-query`

By hand: `curl -fsSL https://raw.githubusercontent.com/nuthatch-org/nuthatch/main/skills/nuthatch-query/get.sh | sh`

"Accumulated" = received minus sent inside the window (`net_position`). It is not a balance; pools and exchanges show up too. Ethereum mainnet and Arbitrum One.

## Everything else it can do

- [viem + Next.js template](templates/viem-next/): a Base USDC transfer page backed by a local nest.
- [Scaffold-ETH 2 extension](https://github.com/nuthatch-org/create-eth-nuthatch): `npx create-eth@latest -e nuthatch-org/create-eth-nuthatch` adds a nest, `yarn index` and a `/nest` page to a create-eth app.

The core is "your contract → SQL." Beyond that, nuthatch has a full feature set for teams and operators
who need more - none of it in the way of the happy path:

- **Many contracts, one nest.** Declare several contracts in `nuthatch.toml`; index them together.
- **Contract state, pinned** (RFC-0023). A `[[calls]]` block reads a contract at a fixed block and
  stores the result as a table, optionally with calldata built from the row that triggered it - the
  `contract.balanceOf(event.params.user)` a subgraph would write. Pinning the block is what keeps it
  deterministic: the answer is fixed, so two operators re-running the same nest get the same bytes,
  and the result is content-addressed on `(chain_id, block, contract, calldata)`. Needs `--state-rpc`
  pointed at an archive node.
- **IPFS documents, verified** (RFC-0037). An `[[ipfs]]` block turns a column of content addresses
  into a table of resolved documents. Every body is re-hashed and checked against the CID it claims
  to be, so a gateway serving the wrong bytes yields no row rather than a plausible one. The CID is
  taken from whatever shape the contract stored - a bare CID, an `ipfs://` URI, a gateway URL, or a
  raw 32-byte digest - and **the host is discarded**, because that string came from a log and
  honouring it would let whoever emitted the event choose what your indexer connects to.
- **Factory / dynamic contracts** (RFC-0009). Watch a factory (e.g. a pool factory); children are
  discovered at runtime and indexed into shared `{template}__*` tables - no redeploy per child.
- **Derivation, three speeds.** Decoded events are tables, sealed as they index. Three built-in
  relations - balances, exposure, velocity - are incremental DBSP circuits; a reorg is a
  retraction. Nest-authored `views/*.sql` are named SQL evaluated at query time over hot ∪ sealed,
  not IVM. And a nest can declare its own **authored incremental entities** in `entities.toml`
  ([RFC-0041](docs/rfcs/0041-authored-incremental-entities.md)): a `SELECT` that DBSP maintains as
  blocks arrive, served from `/derived` and queryable by name from `/sql`, with reorgs handled as
  retractions like the built-ins. On a copy of the Lodestar nest that took the `indexer_rewards` panel
  from a p50 of 2.15 s to 87.7 ms ([`docs/bench/3.0.0-alpha-live.md`](docs/bench/3.0.0-alpha-live.md)).
- **Labels and flags** (RFC-0008). Address labels, threshold & velocity flags and
  counterparty-exposure views.
- **Alerts & webhooks** (RFC-0010). HMAC-signed egress with a durable at-least-once outbox; a slow
  endpoint never blocks indexing.
- **Built-in admin UI.** A self-contained page at `/_admin/` - status, tables, view/nest inspector.
  Localhost-open; off-localhost it requires a token per request.
- **Address history** (RFC-0063, 5.1.0). A nest with an `[address_history]` table and no contracts
  watches accounts rather than contracts and serves their history Etherscan-shaped at `/api`
  for clients that speak that interface. It runs locally on its own path, keeps its rows
  in the nest's own store rather than SQL tables, and your RPC sees which addresses you watch.
  [Config reference](skills/nuthatch-builder/config-reference.md#address_history---account-history-rfc-0063).
- **A nest in a browser tab** (RFC-0065, RFC-0066, RFC-0068). [nuthatch-indexer.com/play](https://nuthatch-indexer.com/play)
  queries a published nest, scaffolds and indexes a new one from a contract address with `init`'s own
  code compiled to wasm, and opens postcards: links that pin a published nest's segments by hash, so a
  host can withhold an answer but not change one. This is decode and Burrmill in wasm, not the removed
  WASM handler layer.
- **Many nests, one runtime, one or more chains** (RFC-0012, RFC-0021). Host many nests in one
  process; nests on the same chain share a single cursor and one `getLogs` per window, and a
  runtime can span **multiple chains** with **one isolated cursor per
  chain** - a Base nest and an Arbitrum nest in one runtime. Per-nest isolation, and a footprint budget
  **per active-chain cursor** (≤2 GB). A capability, not a mandate: one chain per runtime stays the simple
  default.
- **Mount and unmount nests without a restart** (RFC-0027). `POST /_admin/nests` mounts one and
  `DELETE /_admin/nests/<name>` unmounts one, live, so a change to the nest set no longer stops every
  co-tenant. A mount is admitted only if it fits the cursor's RAM budget (refused, never warned),
  catches up *before* it joins so it never drags co-tenants back through history, and only then gets
  routes; an unmount is a drain, not a route removal. The set persists in `mounts.toml`, so a restart
  converges on what you last asked for. Suspend, resume, move a name to a new NID without a gap,
  dry-run a mount for its projected footprint, and fetch a NID from a registry at mount time: all in
  [nest lifecycle operations](docs/operators.md#nest-lifecycle-operations).
- **Scaled mode - a fleet across machines** (RFC-0022). When one box can no longer hold your cursors,
  the *same crates* run as three roles: a **control plane** holding what should run, a **writer pool**
  (`nuthatch worker`) whose members take cursor **leases**, and a **query-FE tier** (`nuthatch serve`)
  that serves from shared state and owns nothing. A role flag, never a fork, and opt-in at build time
  (`--features postgres-store`), so the published binary carries no database driver. Ownership is
  enforced by the store: every write carries a fence, and a stalled worker that wakes up finds its
  writes refused. Workers pull the nests they are assigned from a registry by content address, so
  re-tagging a version cannot change what a fleet runs. This is the **self-hosted distributed** path
  for one operator's cooperating nests; per-tenant billing and authz stay out of scope.
- **Nest bundles + registry - bundle one, publish it, load it anywhere.** `nuthatch nest bundle` packs
  a nest's authored inputs into one portable, content-addressed `.bundle`; `nest load <bundle-or-url>`
  verifies and installs it, regenerating the decode registry and asserting it matches, so anyone runs
  your *exact* nest. A **registry** (RFC-0019) is a filesystem path or any S3-compatible bucket
  (`AWS_*` env, `AWS_ENDPOINT` for non-AWS): `nest publish <bundle> --registry … --as name@version`,
  then `nest load name@version --registry …`. The registry is never mandatory; a bundle and
  `load <file|dir>` need none.
- **Mirror a nest to a bucket** ([RFC-0052](docs/rfcs/0052-the-mirrored-nest.md)). `nuthatch publish
  sync --target s3://bucket/prefix` copies a nest's sealed Parquet segments, its catalogue and a
  provenance envelope to any S3-compatible bucket or a directory, and `dev --publish-target` keeps
  the mirror current as segments seal, uploading in streamed parts so ingestion does not wait on the
  bucket. The mirror is keyed by the nest's data identity, not its NID: an edit that moves the NID but not
  the data identity, which is the cosmetic case "Safe upgrades" below describes, keeps publishing to
  the same dataset, and any edit that changes what is decoded forks a new one.
  `publish status` says what is still to upload, `publish verify` checks every object against the
  local segment (`--deep` re-downloads and re-hashes), and `doctor --publish` puts the mirror in a
  health check. A table's last few hundred rows wait to fold into its next segment and are not
  mirrored until they do; on a nest whose chain has gone quiet, `publish finalise` lets them go.
  Reading it needs no nuthatch: DuckDB, Trino or anything that reads Parquet, as
  [Reading a published nest](docs/reading-published-nest.md) describes.
- **Start a nest from a mirror** (4.9.0). `nuthatch seed --from <mirror> --dir <nest>` fills a nest
  that has not indexed from a path, an `s3://` prefix or a public bucket's `https://` address,
  checking every file against the mirror's catalogue, and the next `dev` follows the chain from the
  block after the mirror ends. The hashes show each file is the one the catalogue names, not that
  the catalogue is true to the chain: seed from an operator you would trust to run the nest. Four
  Graph Protocol nests are published at [nuthatch-indexer.com/mirror](https://nuthatch-indexer.com/mirror).
- **Safe upgrades - no resync tax** (RFC-0020, RFC-0033). Upgrading the binary is drop-in: the data
  directory carries forward. Editing a nest depends on what the edit touches. A **cosmetic** edit - a
  comment, a renamed view, a description - leaves its decode alone: a solo directory keeps serving
  its data, and on a runtime the edited nest's new identity **adopts the existing dataset** when its
  data identity and recorded decode identity both match, so nothing re-indexes. A **decode** edit -
  a contract, an event, an ABI - changes what the rows are, so a solo directory refuses to start on
  the old data and the new nest is indexed into a fresh directory; on a runtime,
  `POST /_admin/move/<name>` swaps a name to the new NID once it has caught up, with no gap.
  `--allow-breaking` belongs to `nuthatch migrate`, the one-time move of a pre-2.0 directory.
  Segments are content-addressed and shared across the runtime, so **two nests that decode the same
  contract hold one copy**, not two. What a subgraph pays a full resync for, a cosmetic edit here
  answers with a hash comparison.
- **Derive-first - the `eth_call` you don't need** (RFC-0023). The Graph Foundation's figure is that
  more than 70% of subgraphs call `eth_call`, much of it for reads that are *derivable* from the
  events they already index - they fetch only because they have no way to derive. Nuthatch does:
  `nuthatch recipe add total_supply` drops in a SQL view
  that computes an ERC-20's `totalSupply()` as Σ minted − Σ burned from Transfer events - deterministic,
  free, no archive node. That view runs at query time; it is not a DBSP circuit. It derives what a
  subgraph pays an archive node to fetch. For the handful of
  reads that *aren't* derivable but never change - `decimals`/`symbol`/`name` - `nuthatch metadata fetch`
  calls once and caches forever.
- **Ingestion that survives real providers** (RFC-0028). An oversized `eth_getLogs` is split and
  retried, taking the provider's own suggested range when it offers one; a failure we *cannot* classify
  is split once anyway, so an endpoint whose phrasing we have never seen still works rather than
  stalling. Rate limits, transport blips and credential rejections are told apart - a rejected API key
  is cooled down loudly instead of retried forever. And sealed segments now flush on a boundary derived
  from the **data**, not from wherever a fetch window happened to stop, so two operators indexing the
  same range produce byte-identical segments regardless of their RPC tuning.
- **Metrics.** Prometheus `/metrics` - tip lag, rows decoded/sealed, reorgs, query counts, RSS.

---

## Running it in production

nuthatch is built to be **fronted**, not exposed raw - gateways, auth, and metering are the operator's
layer; nuthatch ships the *guards* (query timeout, row cap, result-byte cap, concurrency limit, a
filesystem-access denylist on `/sql`) and *signals* (`/metrics`) that make fronting it safe. It binds `127.0.0.1` by
default; `--listen` elsewhere and put a gateway in front. See [`docs/operators.md`](docs/operators.md).

- **Footprint:** ≤2 GB RAM per active-chain cursor, one binary, graceful SIGTERM shutdown with
  checkpointed resume. The startup check counts the engine's memory pool, the ingestion reservation
  and a headroom against `NUTHATCH_MAX_RSS` and refuses a configuration that does not fit, naming
  the largest value that would; since 4.10.0 an operator can set the headroom and the reservation
  from measurements (`NUTHATCH_RUNTIME_HEADROOM`, `NUTHATCH_INGESTION_RESERVATION`;
  [capacity and sizing](docs/operators.md#capacity-and-sizing)).
- **Durability:** content-addressed segments are safe to copy while running; back up the nest directory.
- **Before you roll a release:** the [release gate](docs/release-gate.md) runs the candidate against
  a copy of a production nest with the statements it serves and compares every answer with
  production's. The same discipline applies to your own nest: compare answers, not just status.
- **`dev` is the serve command** - it backfills, follows the tip, and serves in one process.
  Copy-paste **systemd** and **Docker** recipes are in [`docs/operators.md`](docs/operators.md#deploy-recipes).
- **Outgrown one machine?** [Scaled mode](docs/operators.md#scaled-mode-a-fleet-across-machines-rfc-0022)
  spreads cursors across a writer pool with an independently-scaled serving tier. Reach for it when a
  single box cannot hold your cursors inside its RAM budget - not before, because several nests on one
  machine is simpler and that simplicity is the point of the embedded path.

**[`docs/operators.md`](docs/operators.md) is the full operating guide**, and worth reading before you
run this for real rather than after. **[`docs/verification.md`](docs/verification.md)** is its
counterpart: an acceptance runbook that *proves* a deployment works, step by falsifiable step, and says
plainly which levels we have verified ourselves and which we have not.

**Still deciding whether to trust it at all?** [`docs/kicking-the-tyres.md`](docs/kicking-the-tyres.md)
is a guide to *falsifying* nuthatch rather than confirming it: the cold walk, correctness against a
public subgraph, what it costs to keep running, a red-team pass on `/sql`, and where we have already
been wrong. We would rather you found the next one than a user did.

The guide covers the questions people actually hit:

| If you're wondering | Go to |
|---|---|
| how do I tune backfill against my RPC's limits? | [configuration surface](docs/operators.md#configuration-surface) - `--window`, `--concurrency`, `--seal-direct` |
| what do I scrape, and what should page me? | [observability](docs/operators.md#observability) - metrics, alerts, health vs readiness |
| what happens when something breaks? | [the failure model](docs/operators.md#the-failure-model) and the [runbook](docs/operators.md#runbook) |
| how do I back this up? | [data lifecycle](docs/operators.md#data-lifecycle) |
| how do I run an unlisted chain? | [running an unlisted EVM chain](docs/operators.md#running-an-unlisted-evm-chain) |
| what isn't finished yet? | [known gaps](docs/operators.md#known-gaps) - stated plainly |

---

## What a stable release means here

A major version is a promise about **stability**, not a claim of completeness.

- **5.x is the stable line.** Within 5.x, `nuthatch.toml`, `mounts.toml` and `entities.toml` keep
  working; a data directory upgrades drop-in, with no re-index; and the HTTP, SQL and MCP surfaces do
  not break. Upgrade only: a downgrade is not promised. Off-by-default cargo features are
  experimental and not covered. The full terms are the
  [stability contract](docs/operators.md#stability-contract).
- **Minors add, patches fix.** A released 5.x only gets patch releases; features wait for the next
  minor, and correctness and security fixes ship at once as patches. The cadence is whatever the
  work needs: 4.1.0 to 4.10.1 shipped between 2026-10-02 and 2026-10-05, each with notes under
  [`docs/releases/`](docs/releases/).
- **Upgrades are a binary swap.** No data migration, no conversion step. Proven on a production box
  across 0.3.0 → 0.6.0 → 0.7.2 and at each major since, and in CI: every build opens a frozen
  v3.13.2 data directory and reads it back exactly (`tests/upgrade_golden.rs`).
- **MSRV 1.95**, measured rather than asserted: it is what CI, `rust-toolchain.toml` and the release
  build all use. A version nobody tests is not a promise.
- **Embedded mode is the production path.** `dev` runs in production today, hosting one nest or many.
  Scaled mode is built and verified across real machines, but younger: until 0.9.3 its writer pool
  did not index at all. If one process per box is enough, that is still the shape to reach for.

**What is deliberately not here:** a billed or metered hosted service, a token, telemetry on by default,
or any deployment story beyond binary + compose. Those are not backlog items; they are out of scope.

## Security

nuthatch binds `127.0.0.1` by default and is built to be **fronted**. Before you expose `/sql` to
anyone you do not trust, read [`SECURITY.md`](SECURITY.md) - and be on a current release:

- **v0.9.3** fixes an **arbitrary file read** on `/sql`. DuckDB accepts a *quoted* function name and
  the guard only matched an unquoted one, so `SELECT * FROM "read_csv"('/etc/passwd')` executed. Every
  earlier release is affected.
- **v0.6.2** fixes an **arbitrary file write** on `/sql` via `;`-stacked `COPY … TO`.

Both have published advisories on the repo's Security tab. The full pre-1.0 adversary pass, including
the findings we closed as *not ours to fix* and why, is in
[`docs/security-audit-2026-07-31.md`](docs/security-audit-2026-07-31.md).

---

## Project

- **Contributing:** [Decode and Blood kernels](docs/contributing-decode.md) covers the Rust decoder,
  performance receipts and how to check an optional kernel.
- **Design** lives in [RFCs](docs/rfcs/) (statuses in the
  [index](docs/rfcs/README.md)); the north star and the CLI/UX direction are
  [RFC-0015](docs/rfcs/0015-the-delightful-core.md). Deferred/leftover work is in
  [`docs/backlog.md`](docs/backlog.md); what each release changed is in [`docs/releases/`](docs/releases/).
- **Governance:** a self-funded public good, maintained by one person; everything is open source. No
  token, no phone-home. See [`GOVERNANCE.md`](GOVERNANCE.md) and the standing design brief
  [`CLAUDE.md`](CLAUDE.md).
- **Community:** the [Nuthatch Discord](https://discord.gg/p9Xc45txWa). Ask there if you would like a
  nest run for you, on the stock binary and with no billing, or need a chain nuthatch does not support
  yet. Every supported chain is EVM today; a non-EVM chain asked for by a named user is considered
  case by case, not promised. Releases and what was indexed this week go out on X as
  [@cargo_pete](https://x.com/cargo_pete).
- **Out of scope:** a metered or billed service, or any deployment story beyond binary + compose.

## License

Licensed under either of [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this
work by you shall be dual licensed as above, without any additional terms or conditions.

---

<p align="center"><i>be your own indexer.</i></p>

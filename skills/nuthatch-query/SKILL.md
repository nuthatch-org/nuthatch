---
name: nuthatch-query
description: when the user asks about onchain data - token holders, buyers, who took in or accumulated a token, transfers, delegations, contract events on Ethereum or Arbitrum One
---

# nuthatch: onchain questions in plain english

nuthatch indexes a contract's recent events (ERC-20 Transfer by default, any event on request) from public RPCs (no API key, no account) into a local SQL store.
You write the SQL, nuthatch runs it. Nothing here calls another LLM.

## Install (once)
`nuthatch` must be on PATH. If `command -v nuthatch` fails, run `bash <skill dir>/install.sh` (official installer, puts it in ~/.local/bin; needs curl and jq).

## Answer a question
1. Pick the token or contract (a 0x address, or PEPE / SHIB / WETH / USDC / USDT / LINK / UNI / GRT), the chain (`mainnet`, the default, or `arbitrum-one`) and a window in days ("this week" = 7, the default; never above 30). Timings below are for mid-volume tokens like PEPE. High-volume tokens (USDC, USDT, probably WETH) are far slower on keyless public RPCs: measured for USDC on mainnet, 1 day = 134 s (592k rows) and 7 days hits the 240 s cap (exit 2, no table). For those use 1 day, or set `NUTHATCH_RPC` to your own endpoint for longer windows.
2. Index it: `bash <skill dir>/query.sh prepare <token|0xContract> <days> [chain] [events]`
   `events` is a comma list of event names (default `Transfer`). It prints the table name(s), caveats and, for Transfer, the views and a default top-10 accumulators table (net_position) (PEPE, 7 days: ~5-10 s on mainnet, 31 days ~99 s; ~20-30 s on Arbitrum for 7 days; USDC: see step 1).
   For a non-Transfer event there are no default views: run `SELECT * FROM "<table>" LIMIT 1` first to see the columns.
   Arbitrum uses a keyless public RPC (Tenderly gateway); if it rate-limits, `prepare` retries and may report the 240 s cap: retry with fewer days.
3. Then answer the user's exact question with ONE read-only SELECT you write yourself, run with
   `bash <skill dir>/query.sh sql "<SELECT ...>"`. Do this even when the default table looks close enough.
4. `bash <skill dir>/query.sh stop` is optional; `prepare` on a new token replaces the old one.

## Worked example: Arbitrum delegations
"who delegated the most grt this week?" is HorizonStaking `TokensDelegated` on Arbitrum One:
`bash <skill dir>/query.sh prepare 0x00669A4CF01450B64E8A2A20E9b1FCB71E61eF03 7 arbitrum-one TokensDelegated,TokensUndelegated`
- table `horizon_staking__tokens_delegated`: `delegator`, `"serviceProvider"` (double-quote it, camelCase), `verifier`, `tokens_dec` (GRT in wei, 18 decimals, decimal text), `shares_dec`, block_number, block_timestamp, tx_hash, log_index. Same columns in `horizon_staking__tokens_undelegated`.
- `SELECT delegator, count(*) AS delegations, CAST(SUM(tokens_dec)/1e18 AS BIGINT) AS grt FROM "horizon_staking__tokens_delegated" GROUP BY delegator ORDER BY SUM(tokens_dec) DESC LIMIT 3`
- The event is `TokensDelegated`; there is no `StakeDelegated` on HorizonStaking. The GRT token itself on Arbitrum is `GRT` with chain `arbitrum-one`.

## Schema (Transfer, after prepare)
- table `<alias>__transfer` (name printed by prepare): block_number, block_timestamp (unix seconds), "from", "to" (double-quote both), the amount column (`value_dec`, or `amount_dec` for UNI: named by the ABI; prepare prints it)
- view `buyers(buyer, transfers_in, received_raw, first_ts, last_ts)`: recipients, mints excluded. Gross amount received.
- view `net_position(addr, net_raw)`: received minus sent inside the window.
- "who took in / accumulated / bought the most": rank by `net_position.net_raw` and show gross received from `buyers` next to it, e.g.
  `SELECT n.addr, CAST(CAST(n.net_raw AS DECIMAL(38,0))/1e18 AS BIGINT) AS net_pepe, CAST(CAST(b.received_raw AS DECIMAL(38,0))/1e18 AS BIGINT) AS received_pepe, b.transfers_in FROM net_position n JOIN buyers b ON b.buyer = n.addr ORDER BY CAST(n.net_raw AS DECIMAL(38,0)) DESC LIMIT 3`
- `*_raw` and the `*_dec` amount column are exact decimal text. Sort with `CAST(x AS DECIMAL(38,0))`; divide by 10^decimals (prepare prints this token's decimals; PEPE, WETH, LINK, UNI: 18; USDC, USDT: 6).
- timestamps: `to_timestamp(last_ts)`; "last 24h" = `block_timestamp > <now unix> - 86400`.

## The answer (keep it short, it is read in a terminal)
1. One headline line: the full address and the amount in whole tokens, e.g. `0xabc... took in the most PEPE this week: 6.07T net (12.5T received, 2,305 transfers in).` Say "net" or "received", whichever you ranked by.
2. The SQL you ran, in a ```sql block.
3. At most the top 3 rows.
4. One caveat line: "took in" = incoming Transfers in an N-day window, not a balance or proof of a swap; addresses unlabelled unless you recognise one; Ethereum mainnet or Arbitrum One only.

## Optional: write a starter subgraph (only when asked)
Do this only if the user asks for a subgraph, or after answering, offer it in one line ("want a starter subgraph for these events?"). Never write files unprompted.
1. The nest from `prepare` must still be the one you answered from (a later `prepare` replaces it).
2. `node <skill dir>/subgraph.mjs <slug> [outdir] [Event1,Event2]`, e.g. `node <skill dir>/subgraph.mjs horizon-delegations` writes `./subgraph-horizon-delegations/` for the events `prepare` indexed (or only those named). `<slug>` is lowercase letters, digits, dashes.
3. It writes `schema.graphql` (one immutable entity per event, plus blockNumber, timestamp, txHash), `subgraph.yaml` (network and address from the nest, startBlock = the first block the window indexed, exact event signatures), `abis/<Contract>.json` (only those events), `src/mapping.ts` (id = txHash.concatI32(logIndex)), `package.json` and `.gitignore`.
4. Check it: `cd subgraph-<slug> && npm install && npx graph codegen && npx graph build`. Report the result honestly; do not claim it is deployed.
5. Say it is a starter: raw events only, no aggregates like the SQL answer, tuple parameters unsupported, startBlock is the query window and not the contract deployment (lower it to backfill history). Needs node and npm.

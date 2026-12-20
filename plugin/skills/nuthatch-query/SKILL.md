---
name: nuthatch-query
description: "when the user asks about onchain data - token holders, buyers, who took in or accumulated a token, transfers, delegations, contract events on Ethereum or Arbitrum One; Polymarket: who bet big before a market's price jump, and scheduled alerts for big bets by fresh wallets"
---

# nuthatch: onchain questions in plain english

nuthatch indexes a contract's recent events (ERC-20 Transfer by default, any event on request) from public RPCs (no API key, no account) into a local SQL store.
You write the SQL, nuthatch runs it. Nothing here calls another LLM.

## Install (once)
`nuthatch` must be on PATH. If `command -v nuthatch` fails, run `bash <skill dir>/install.sh` (official installer, puts it in ~/.local/bin; needs curl and jq).

## Answer a question
1. Pick the token or contract (a 0x address, or PEPE / SHIB / WETH / USDC / USDT / LINK / UNI / GRT; on `arbitrum-one` GRT / ARB / USDC / WETH), the chain (`mainnet`, the default, or `arbitrum-one`) and a window of up to 30 days. Omit days for the default (7 days in most cases).
   On keyless public RPCs, mainnet USDC, USDT and WETH default to **1 day**. Warn the user that one day of USDC took 134 s and a week hit the 240 s cap. The skill accepts up to 3 days for these tokens on public RPCs. For a longer request such as "this week", use `NUTHATCH_RPC` with the requested window or ask before shortening it.
2. Index it: `bash <skill dir>/query.sh prepare <token|0xContract> [days] [chain] [events]`
   `events` is a comma list of event names (default `Transfer`). It prints the table name(s), caveats and, for Transfer, the views and a default top-10 accumulators table (net_position) (~10 s for PEPE-sized tokens on mainnet for 7 days; ~20-30 s on Arbitrum for 1 day, 3 days takes 4-5 min).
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

## Polymarket: "who bet big before X?" (Polygon)
Use this for "who bought before the news / before the jump", "biggest buyers of YES before it resolved",
or "alert me when a fresh wallet bets big on <market>".
1. Get the market's slug (the last part of its polymarket.com URL) or its 0x condition id.
2. `bash <skill dir>/query.sh prepare polymarket <slug> [hours]` indexes every OrderFilled on the market's
   exchange (CTF Exchange, Neg Risk exchange, plus ExchangeV3 for markets created from 2026-11-23) over
   the last `hours` of trading up to its close (default 24, max 72; capped at the market's creation).
   Polymarket fills are ~50 per Polygon block, so this takes minutes (it prints an estimate first).
   It prints the biggest buyers of the winning outcome before the price jump (pUSD spent, shares,
   average price, implied profit if held, first and last buy) and when each wallet was created.
3. `bash <skill dir>/query.sh buyers polymarket 3` re-ranks over only the 3 hours before the jump;
   `outcome=No` ranks another outcome. For anything else write ONE flat SELECT (use `SUM(...) FILTER
   (WHERE ...)`, not SUM over CASE in a CTE) and run it with `query.sh sql`.
4. Alerts: `bash <skill dir>/query.sh alert polymarket <slug> min_usd=50000 since=<block>` prints one
   ALERT line per fresh wallet (created under 7 days before its first buy; `fresh_days=N`) whose buys
   since the cursor took its total over the last 24 h to at least that amount, so many small fills count
   too. The last line is `CURSOR <block>`: pass it as `since=` next time (it is also saved, so `since=`
   may be omitted). For a scheduled check, a routine runs this command every few minutes against a
   prepared live market and forwards ALERT lines; `all=1` also shows wallets that are not fresh.

Say these honestly:
- Say "bought before the jump" or "bought big before the news". Never call a wallet an insider: a
  big early buy is not evidence of inside knowledge, and most big buyers are old, active wallets.
- The jump time is inferred from trade prices, not from a news report; cite a press time separately.
- Wallets are Polymarket proxy wallets (one person may have several). Implied profit assumes the
  shares were held to $1 and ignores fees. History before the indexed window is not seen.
- Data comes from Polygon logs via an RPC you bring: set `NUTHATCH_POLYGON_RPC` to a Polygon RPC URL, or
  set `ALCHEMY_API_KEY` (the script builds the Polygon mainnet Alchemy URL). With neither it stops with a
  one-line error; there is no built-in default. The only other call is one lookup of the market's
  public token ids on Polymarket's Gamma API.
- If a wallet's age cannot be read from the RPC, it is reported as "age unknown" (alerts: `fresh=unknown`),
  never as old, and nothing is cached for it.

---
name: nuthatch-query
description: when the user asks about onchain data - token holders, buyers, who took in or accumulated a token, transfers, events on Ethereum
---

# nuthatch: onchain questions in plain english

nuthatch indexes an ERC-20's recent Transfer events from public RPCs (no API key, no account) into a local SQL store.
You write the SQL, nuthatch runs it. Nothing here calls another LLM.

## Install (once)
`nuthatch` must be on PATH. If `command -v nuthatch` fails, run `bash <skill dir>/install.sh` (official installer, puts it in ~/.local/bin; needs curl and jq).

## Answer a question
1. Pick the token (a 0x address, or PEPE / SHIB / WETH / USDC / USDT / LINK / UNI) and a window in days ("this week" = 7, the default; 30 takes ~25 s; never above 30).
2. Index it: `bash <skill dir>/query.sh prepare <token> <days>`
   It prints the table name, the views, caveats and a default top-10 recipients table when it finishes (~10 s for 7 days).
3. Then answer the user's exact question with ONE read-only SELECT you write yourself, run with
   `bash <skill dir>/query.sh sql "<SELECT ...>"`. Do this even when the default table looks close enough.
4. `bash <skill dir>/query.sh stop` is optional; `prepare` on a new token replaces the old one.

## Schema (after prepare)
- table `<alias>__transfer` (name printed by prepare): block_number, block_timestamp (unix seconds), "from", "to" (double-quote both), value_dec, value_overflow
- view `buyers(buyer, transfers_in, received_raw, first_ts, last_ts)`: recipients, mints excluded. Gross amount received.
- view `net_position(addr, net_raw)`: received minus sent inside the window.
- "who took in / accumulated / bought the most": rank by `net_position.net_raw` and show gross received from `buyers` next to it, e.g.
  `SELECT n.addr, CAST(CAST(n.net_raw AS DECIMAL(38,0))/1e18 AS BIGINT) AS net_pepe, CAST(CAST(b.received_raw AS DECIMAL(38,0))/1e18 AS BIGINT) AS received_pepe, b.transfers_in FROM net_position n JOIN buyers b ON b.buyer = n.addr ORDER BY CAST(n.net_raw AS DECIMAL(38,0)) DESC LIMIT 3`
- `*_raw` and `value_dec` are exact decimal text. Sort with `CAST(x AS DECIMAL(38,0))`; divide by 10^decimals (PEPE, WETH, LINK, UNI: 18; USDC, USDT: 6).
- timestamps: `to_timestamp(last_ts)`; "last 24h" = `block_timestamp > <now unix> - 86400`.

## The answer (keep it short, it is read in a terminal)
1. One headline line: the full address and the amount in whole tokens, e.g. `0xabc... took in the most PEPE this week: 6.07T net (12.5T received, 2,305 transfers in).` Say "net" or "received", whichever you ranked by.
2. The SQL you ran, in a ```sql block.
3. At most the top 3 rows.
4. One caveat line: "took in" = incoming Transfers in an N-day window, not a balance or proof of a swap; addresses unlabelled unless you recognise one; Ethereum mainnet only.

## Optional: a starter subgraph for the same events
Only when the user asks for a subgraph (or says they want to take this to The Graph). Never unprompted. It writes files into `./subgraph-<slug>/`, so say the folder name first.
1. Start block: the first block nuthatch indexed, `bash <skill dir>/query.sh sql "SELECT min(block_number) AS b FROM <table>"`.
2. Run (needs node >= 18, no other deps; refuses an existing folder):
   `node <skill dir>/subgraph.mjs slug=<slug> network=<graph-network> address=<0x...> start-block=<b> contract=<Name> "<event signature>" ["<second signature>" ...]`
   - `network=` is The Graph's name: `mainnet`, `arbitrum-one`, `base`, `optimism`, `matic`... (query.sh itself indexes mainnet only; for another chain pass its address and a start block you know).
   - Signatures are exact Solidity event signatures with `indexed` and param names, e.g. `"Transfer(address indexed from,address indexed to,uint256 value)"`. One immutable entity per event; elementary param types only, anything else is refused.
3. Tell the user to run `cd subgraph-<slug> && npm install && npx graph codegen && npx graph build`. It is a starter: handlers only save entities, no deploy step, no claim it matches nuthatch's tables 1:1.

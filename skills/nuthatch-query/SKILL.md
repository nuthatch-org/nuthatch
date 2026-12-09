---
name: nuthatch-query
description: "when the user asks about onchain data: token holders, who accumulated, transfers, events on EVM chains"
---

# nuthatch: onchain questions in plain english

nuthatch indexes an ERC-20's recent Transfer events from public RPCs (no API key) into a local SQL store.
You write the SQL, nuthatch runs it. Nothing here calls another LLM.

## Install (once)
    bash install.sh      # run from this folder; puts `nuthatch` in ~/.local/bin

## Answer a question
1. Pick the token (a 0x address, or PEPE / SHIB / WETH / USDC / USDT / LINK / UNI) and a window in days (default 7; 30 takes ~25 s; do not go above 30).
2. Index it: `bash <skill dir>/query.sh prepare <token> <days>`
   It prints the table name, the views, caveats, and a default answer (top 10 recipients) when it finishes (about 10 s for 7 days).
3. For anything beyond the default, write ONE read-only SELECT and run: `bash <skill dir>/query.sh sql "<SELECT ...>"`
4. `bash <skill dir>/query.sh stop` when done. `prepare` on a new token replaces the old one.

## Schema (after prepare)
- table `<alias>__transfer` (name printed by prepare): block_number, block_timestamp (unix seconds), "from", "to" (double-quote both), value_dec, value_overflow
- view `net_position(addr, net_raw)`: received minus sent inside the window. Use for "who accumulated / top accumulators" (received minus sent).
- `*_raw` and `value_dec` are exact decimal text. Sort with `CAST(x AS DECIMAL(38,0))`; divide by 10^decimals for tokens (PEPE, WETH, LINK, UNI: 18; USDC, USDT: 6).
- timestamps: `to_timestamp(last_ts)`; "last 24h" = `block_timestamp > <now unix> - 86400`.

## Say these honestly in the answer
- "Accumulated" means received minus sent Transfers, not proof of a swap. Routers, pools, exchanges and bots show up; say so when an address is a pool/router you recognise, and say "unlabelled" otherwise.
- `net_position` is not a balance. The window is N days, not full history, so "all-time holders" cannot be answered; say so rather than guessing.
- Ethereum mainnet only in this skill. Show the SQL you ran.

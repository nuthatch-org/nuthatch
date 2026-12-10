---
name: nuthatch-query
description: "when the user asks about onchain data: token holders, who accumulated, transfers, events on EVM chains; Polymarket: who bet big before a market's price jump, and scheduled alerts for big bets by fresh wallets"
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
- Token questions are Ethereum mainnet only. Show the SQL you ran.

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

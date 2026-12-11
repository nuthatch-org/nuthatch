# robinhood-chain

A nest for the five busiest ERC-20 contracts on Robinhood Chain (chain id 4663): USDG, WETH and the
SPY, NVDA and AMD stock tokens. They were picked by counting tokens in HoodScan's public swap feed
(`/swaps-api/trades?limit=200`, 2026-12-08), then confirmed to carry the most logs in a 4,096-block
`eth_getLogs` sample.

Why this chain: it is for builders whose provider caps `eth_getLogs`. Alchemy serves Robinhood Chain
(`robinhood-mainnet`) with a 5,000-block range cap and no result limit under that size, and nuthatch's
registry already pages inside it. Arc answers on Alchemy too; RISE is listed there but was not
enabled on the key used here. Neither Arc's nor Robinhood's own explorer API was reachable without a
Cloudflare challenge, which is why the contract list comes from HoodScan.

## Run it

`nuthatch.toml` holds no endpoint. Bring an RPC URL for chain 4663 that serves old logs:

```sh
export NUTHATCH_RPC="$YOUR_ROBINHOOD_RPC_URL"
cd examples/robinhood-chain
nuthatch dev --dir . --seal-direct --concurrency 4
nuthatch sql --dir . "SELECT count(*) FROM usdg__transfer"
```

`start_block = 133100000` keeps the first backfill to about 120,000 blocks (~3.5 hours of chain).
Lower it for more history; the tip moves, so counts grow while it follows.

## Measured (2026-12-08, v5.25.1, Alchemy, `--seal-direct --concurrency 4`)

Backfill 133,100,000 to 133,207,050 sealed 604,304 events in 56 s (10,787 events/s); the nest then
followed the tip. Rows at block 133,218,437:

| table | rows |
|---|---|
| usdg__transfer | 282,621 |
| weth__transfer | 228,901 |
| nvda__transfer | 51,040 |
| spy__transfer | 32,247 |
| amd__transfer | 3,506 |
| usdg__approval | 24,814 |
| weth__approval | 13,383 |
| nvda__approval | 1,960 |
| spy__approval | 471 |
| amd__approval | 373 |
| **total** | **639,316** |

Cross-check: `usdg__transfer` over blocks 133192864..133193351 holds 1,579 rows; a direct
`eth_getLogs` over that range returns 1,579 Transfer logs.

USDG and WETH use `abis/erc20.json` (`Transfer`, `Approval`). SPY, NVDA and AMD are beacon proxies
onto one `Stock` implementation (`0xb35490d6f9163de4f80d88dc75c3516eb64c5ae2`, verified on
Sourcify for chain 4663), and `abis/stock.json` carries its events: every stock-token `Transfer`
is paired with `TransferWithScaledUI(from, to, value, uiValue)` (topic0 `0x37e7f0db...`), where
`uiValue` is `value` scaled by the token's UI multiplier, and `UIMultiplierUpdated` records a
multiplier change. The table counts above predate `abis/stock.json`; on a later 500-block spot check
(133,737,607..133,738,106) every table, `*__transfer_with_scaled_u_i` included, matched
`eth_getLogs` row for row. USDG's EIP-3009 `AuthorizationUsed` event is not indexed.

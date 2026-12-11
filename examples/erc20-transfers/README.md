# erc20-transfers

USDC (`0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48`, mainnet) `Transfer` and `Approval` events,
from block 26583000 (a few hours of history when this was written). Swap in any ERC-20: change
`address` and `start_block` in `nuthatch.toml`, replace `abis/usdc.json` if the events differ, and
run `nuthatch schema --dir .`.

## Run it

You need an Ethereum mainnet RPC URL that serves old logs. `nuthatch.toml` holds no endpoint; it
comes from the environment.

```sh
export NUTHATCH_RPC="$YOUR_MAINNET_RPC_URL"
cd examples/erc20-transfers
nuthatch dev --dir . --seal-direct --concurrency 4
```

From another shell:

```sh
nuthatch sql --dir . "SELECT count(*) AS transfers, min(block_number) AS first_block, max(block_number) AS last_block FROM usdc__transfer"
nuthatch sql --dir . "SELECT sender, transfers, usdc_sent FROM top_senders ORDER BY usdc_sent DESC LIMIT 3"
```

`value` is a uint256, so the raw column is exact text and `value_dec` is the numeric twin the view
sums. USDC has 6 decimals, hence `/ 1e6` in `views/10-top-senders.sql`.

## Expected first run

Measured on 8 December 2026, Alchemy mainnet RPC, debug build. The head was block 26586463, so the
backfill covered 3,464 blocks and ended with `caught up to tip ... now following`. Your numbers
will differ: the tip moves and a fixed `start_block` reaches further back each day.

```text
 transfers | first_block | last_block
-----------+-------------+------------
 265077    | 26583000    | 26586463
(1 row)
```

`top_senders` has the same shape, one row per sender with `transfers` and `usdc_sent`; the top
rows that day were sums in the hundreds of millions of USDC. Addresses and totals change with the
window, so only the columns are stable.

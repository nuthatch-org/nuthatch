# uniswap-v3-swaps

`Swap` events of the Uniswap v3 USDC/WETH 0.05% pool
(`0x88e6A0c2dDD26FEEb64F039a2c41296FcB3f5640`, mainnet), from block 26560000 (a few days of
history when this was written). For another pool change `address` and `start_block`; the `Swap`
ABI is the same for every v3 pool. Rename the alias in `nuthatch.toml` and the view if you do, then
run `nuthatch schema --dir .`.

## Run it

You need an Ethereum mainnet RPC URL that serves old logs. `nuthatch.toml` holds no endpoint; it
comes from the environment.

```sh
export NUTHATCH_RPC="$YOUR_MAINNET_RPC_URL"
cd examples/uniswap-v3-swaps
nuthatch dev --dir . --seal-direct --concurrency 4
```

From another shell:

```sh
nuthatch sql --dir . "SELECT count(*) AS swaps, min(block_number) AS first_block, max(block_number) AS last_block FROM usdc_weth_005__swap"
nuthatch sql --dir . "SELECT * FROM swaps_per_hour ORDER BY hour DESC LIMIT 5"
```

`amount0` and `amount1` are signed (`int256`): the sign says which side of the pool the trader
paid. They are exact text; use `amount0_dec` and `amount1_dec` for arithmetic.

## Expected first run

Measured on 8 December 2026, Alchemy mainnet RPC, debug build. The backfill of blocks
26560000..=26586385 sealed 40,844 events in 17 s (2,440 ev/s) and then followed the tip. The
query run a minute later saw head block 26586446:

```text
 swaps | first_block | last_block
-------+-------------+------------
 40904 | 26560000    | 26586446
(1 row)

 hour                 | swaps
----------------------+-------
 2026-12-08T15:00:00Z | 283
 2026-12-08T14:00:00Z | 358
 2026-12-08T13:00:00Z | 202
 2026-12-08T12:00:00Z | 216
 2026-12-08T11:00:00Z | 269
(5 rows)
```

The newest hour is partial and keeps growing while the nest follows the tip.

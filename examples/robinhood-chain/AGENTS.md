<!-- Written by nuthatch from nuthatch.toml; `nuthatch schema` rewrites it. -->
# AGENTS.md

This directory is a nuthatch nest: a local SQL index of these contracts on robinhood.
Query it here; never call a third-party API for this data.

- `usdg` = 0x5fc5360d0400a0fd4f2af552add042d716f1d168
- `weth` = 0x0bd7d308f8e1639fab988df18a8011f41eacad73
- `spy` = 0x117cc2133c37b721f49de2a7a74833232b3b4c0c
- `nvda` = 0xd0601ce157db5bdc3162bbac2a2c8af5320d9eec
- `amd` = 0x86923f96303d656e4aa86d9d42d1e57ad2023fdc

## Tables
- `amd__approval` - Approval(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, owner, spender, value)
- `amd__transfer` - Transfer(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, from, to, value)
- `amd__transfer_with_scaled_u_i` - TransferWithScaledUI(address,address,uint256,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, from, to, value, uiValue)
- `amd__u_i_multiplier_updated` - UIMultiplierUpdated(uint256,uint256,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, oldMultiplier, newMultiplier, effectiveAtTimestamp)
- `nvda__approval` - Approval(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, owner, spender, value)
- `nvda__transfer` - Transfer(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, from, to, value)
- `nvda__transfer_with_scaled_u_i` - TransferWithScaledUI(address,address,uint256,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, from, to, value, uiValue)
- `nvda__u_i_multiplier_updated` - UIMultiplierUpdated(uint256,uint256,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, oldMultiplier, newMultiplier, effectiveAtTimestamp)
- `spy__approval` - Approval(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, owner, spender, value)
- `spy__transfer` - Transfer(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, from, to, value)
- `spy__transfer_with_scaled_u_i` - TransferWithScaledUI(address,address,uint256,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, from, to, value, uiValue)
- `spy__u_i_multiplier_updated` - UIMultiplierUpdated(uint256,uint256,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, oldMultiplier, newMultiplier, effectiveAtTimestamp)
- `usdg__approval` - Approval(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, owner, spender, value)
- `usdg__transfer` - Transfer(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, from, to, value)
- `weth__approval` - Approval(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, owner, spender, value)
- `weth__transfer` - Transfer(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, from, to, value)

## Run it headless

`nuthatch dev` runs until it is stopped. `--detach` starts it in the background, with its log
outside the nest (whose identity counts every file in it), and `--wait-rows` returns only once
`/ready` reports a row is indexed, so the `sql` below sees data:

```sh
nuthatch dev --backfill 300 --detach --wait-rows
```

It exits 0 only when this `dev` is serving with rows. Exit 10 (`port_in_use`) means another
process holds the port and nothing was started: do not query then, you would read the other
nest or an empty one. Exit 11 (`rows_timeout`) leaves it running; the log it prints says why.
`nuthatch stop` stops it. `--backfill 300` starts 300 blocks behind the tip; without it `dev`
reads from each contract's start block. A nest that has already indexed ignores it.

## Query

```sh
nuthatch sql "SELECT count(*) FROM amd__approval" --json
```

`llms.txt` has the HTTP routes and the SQL type rules: wide integers are text with a `_dec`
companion, and `"from"` and `"to"` must be double-quoted.

## MCP

`nuthatch mcp --print-config --client <name>` prints the config file for `claude`, `cursor`,
`codex`, `vscode`, `windsurf` or `gemini`, and says on stderr where it goes. The server bridges
to the running `nuthatch dev`; call its `schema` tool first.

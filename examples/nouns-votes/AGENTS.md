<!-- Written by nuthatch from nuthatch.toml; `nuthatch schema` rewrites it. -->
# AGENTS.md

This directory is a nuthatch nest: a local SQL index of these contracts on mainnet.
Query it here; never call a third-party API for this data.

- `nouns_token` = 0x9c8ff314c9bc7f6e59a9d9225fb22946427edc03

## Tables
- `nouns_token__approval` - Approval(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, owner, approved, tokenId)
- `nouns_token__approval_for_all` - ApprovalForAll(address,address,bool) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, owner, operator, approved)
- `nouns_token__delegate_changed` - DelegateChanged(address,address,address) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, delegator, fromDelegate, toDelegate)
- `nouns_token__delegate_votes_changed` - DelegateVotesChanged(address,uint256,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, delegate, previousBalance, newBalance)
- `nouns_token__descriptor_locked` - DescriptorLocked() (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq)
- `nouns_token__descriptor_updated` - DescriptorUpdated(address) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, descriptor)
- `nouns_token__minter_locked` - MinterLocked() (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq)
- `nouns_token__minter_updated` - MinterUpdated(address) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, minter)
- `nouns_token__noun_burned` - NounBurned(uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, tokenId)
- `nouns_token__noun_created` - NounCreated(uint256,(uint48,uint48,uint48,uint48,uint48)) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, tokenId, seed)
- `nouns_token__nounders_d_a_o_updated` - NoundersDAOUpdated(address) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, noundersDAO)
- `nouns_token__ownership_transferred` - OwnershipTransferred(address,address) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, previousOwner, newOwner)
- `nouns_token__seeder_locked` - SeederLocked() (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq)
- `nouns_token__seeder_updated` - SeederUpdated(address) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, seeder)
- `nouns_token__transfer` - Transfer(address,address,uint256) (block_number, block_hash, block_timestamp, tx_hash, log_index, address, _seq, from, to, tokenId)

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
nuthatch sql "SELECT count(*) FROM nouns_token__approval" --json
```

`llms.txt` has the HTTP routes and the SQL type rules: wide integers are text with a `_dec`
companion, and `"from"` and `"to"` must be double-quoted.

## MCP

`nuthatch mcp --print-config --client <name>` prints the config file for `claude`, `cursor`,
`codex`, `vscode`, `windsurf` or `gemini`, and says on stderr where it goes. The server bridges
to the running `nuthatch dev`; call its `schema` tool first.

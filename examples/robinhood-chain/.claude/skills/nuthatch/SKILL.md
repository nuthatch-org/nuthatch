---
name: nuthatch
description: Query this self-hosted nuthatch nest on robinhood - decoded events, balances, and read-only SQL. Use when asked about on-chain activity for these contracts.
---

# Querying the nuthatch nest

Contracts indexed on robinhood:
- `usdg` = 0x5fc5360d0400a0fd4f2af552add042d716f1d168
- `weth` = 0x0bd7d308f8e1639fab988df18a8011f41eacad73
- `spy` = 0x117cc2133c37b721f49de2a7a74833232b3b4c0c
- `nvda` = 0xd0601ce157db5bdc3162bbac2a2c8af5320d9eec
- `amd` = 0x86923f96303d656e4aa86d9d42d1e57ad2023fdc

Data is local - never call an external API for it.

## Preferred: MCP
If a `nuthatch` MCP server is configured, use its tools. Call `schema` first to learn the
data model, then `sql` / `entity` / `balance` / `top_balances` (read `complete_history` in their results: when false or null the figures are `net_flow_since_indexed_from`, not balances; true means indexed from the configured `start_block` with no `--backfill`, the deployment if `start_block` is the deployment block, which `init` sets).

## Fallback: HTTP (a `nuthatch dev` must be running)
- Recent rows:  `curl localhost:8288/entities?limit=20`
- Read-only SQL: `curl -G localhost:8288/sql --data-urlencode 'q=SELECT count(*) FROM amd__approval'`
- Balances: `GET /balances`, read with the status at `GET /`: the figures are net flow since its `start_block`, balances only when it says `history_from_deployment: true` (false or null means net flow). True means indexed from the configured `start_block` with no `--backfill`: the deployment only if `start_block` is the deployment block, which `init` sets

`sql` reads hot and sealed rows together, so it covers the live tip. Each answer's
`provenance.sealed_through` is the block through which this nest has sealed history; newer rows
may still be hot, and it is not the chain's finality head.

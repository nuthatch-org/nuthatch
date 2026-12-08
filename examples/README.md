# Example nests

Copy-paste nests for common reads. Each is a plain directory (`nuthatch.toml`, `abis/`, `views/`),
runs on a stock `nuthatch` against any mainnet RPC that serves old logs, and has a README with the
output a first run produced. They are demo content: the nests below index a short recent window, not
full history.

| Nest | Contract | What you get |
|------|----------|--------------|
| [erc20-transfers](erc20-transfers/README.md) | USDC (`Transfer`, `Approval`) | every transfer, plus a `top_senders` view |
| [uniswap-v3-swaps](uniswap-v3-swaps/README.md) | USDC/WETH 0.05% pool (`Swap`) | every swap, plus a `swaps_per_hour` view |
| [ens-registrations](ens-registrations/README.md) | ENS BaseRegistrar (`NameRegistered`, `NameRenewed`) | every `.eth` registration, plus a `registrations_per_day` view |

`tests/example_gallery.rs` checks on every CI run that each one loads, that its committed
`schema.json` matches what `nuthatch schema` regenerates from `nuthatch.toml`, that its views bind
against that schema (`nuthatch check`), and that its README keeps the sections above.

To index a different window, change `start_block` in `nuthatch.toml` and run `nuthatch schema --dir .`.

# nuthatch-query: a Claude Code skill for onchain questions

Ask Claude Code things like "who took in the most pepe this week?". The skill indexes the token's recent
Transfer events with nuthatch from public RPCs (no API key, no account), then Claude writes and runs the SQL
and shows it to you.

Install (pick one):

    npx skills add nuthatch-org/nuthatch      (then pick nuthatch-query and Claude Code)
    curl -fsSL https://raw.githubusercontent.com/nuthatch-org/nuthatch/main/skills/nuthatch-query/get.sh | sh

Needs bash, curl, jq and perl. Installs the nuthatch binary to ~/.local/bin if it is not on PATH.
Ethereum mainnet and Arbitrum One, any event of a contract, windows up to 30 days. On public RPCs, mainnet USDC, USDT and WETH default to 1 day and accept up to 3. Set `NUTHATCH_RPC` for longer windows. Ask for a starter subgraph afterwards and it writes `./subgraph-<slug>/` (needs node). "Took in" means incoming Transfers in the window, not a balance.

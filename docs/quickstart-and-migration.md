# Nuthatch quickstart and migration guide

Draft for Pete's approval. Written for Nuthatch v5.25.7.

I built Nuthatch to put contract events into a local database that you can query with SQL. Nuthatch complements The Graph: a subgraph serves an application from a network of indexers, while a Nuthatch nest keeps a contract's history on your own machine.

## Quickstart

On Linux, the standard binary needs glibc 2.35 or newer. The installer also supports macOS. You need curl. Start in an empty working area outside an existing project.

```sh
curl -fsSL https://nuthatch-indexer.com/install.sh | sh
export PATH="$HOME/.local/bin:$PATH"
mkdir weth-nest && cd weth-nest
nuthatch init 0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2 --chain mainnet --alias weth
nuthatch dev --detach --wait-rows --backfill 300
nuthatch sql 'SELECT block_number, src, dst, wad FROM weth__transfer LIMIT 5'
```

The installer follows the latest Nuthatch release. The last command above returns WETH transfers. Stop this nest before starting another one, because each nest uses port 8288 by default:

```sh
nuthatch stop
```

## Try it alongside Ponder or Envio

Keep your existing indexer running while you compare results. This guide does not convert Ponder or Envio projects automatically. Start a separate nest for the same contract.

For example, this indexes USDC on Base:

```sh
mkdir usdc-nest && cd usdc-nest
nuthatch init 0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913 --chain base --alias usdc
nuthatch dev --detach --wait-rows --backfill 300
nuthatch sql 'SELECT count(*) AS transfers, min(block_number) AS first_block, max(block_number) AS last_block FROM usdc__transfer'
nuthatch stop
```

Compare the same block range in both tools. The indexing command above starts 300 blocks behind the tip, not at the beginning of the contract's history. Nuthatch creates one table per event; existing TypeScript handlers and their derived entities are not converted by these commands. Once caught up, Nuthatch checks for new blocks every 5 minutes by default.

For a contract that is not verified, pass its ABI with the contract address:

```sh
mkdir custom-nest && cd custom-nest
nuthatch init YOUR_CONTRACT_ADDRESS --chain mainnet --alias custom --abi ./contract-abi.json
nuthatch dev --detach --wait-rows --backfill 300
nuthatch sql 'SELECT table_name FROM information_schema.tables'
nuthatch stop
```

Replace YOUR_CONTRACT_ADDRESS and the ABI path with your own values.

## Try it with an existing subgraph

Run these commands in the directory containing your subgraph manifest and its ABI files:

```sh
nuthatch init --from-subgraph ./subgraph.yaml --dir nest
nuthatch port-report --dir .
nuthatch port-emit --dir . --out nest
nuthatch dev --dir nest --detach --wait-rows --backfill 300
nuthatch sql --dir nest 'SELECT table_name FROM information_schema.tables'
nuthatch stop --dir nest
```

- The import keeps each data source's address, start block and events.
- If you only have a template manifest, render it first with your repository's own tool.
- port-report classifies each entity field. port-emit writes views for fields it can represent.
- Nuthatch never runs AssemblyScript mappings. Fields that read contract state or stored entities may not be reproduced, so compare results before changing an application.

## Use your own RPC for a longer run

The bundled public endpoints are for trying Nuthatch out. For sustained use, run this before initializing a new nest:

```sh
export NUTHATCH_RPC=https://your-endpoint.example
```

Replace the example URL. A URL typed into the shell is also saved in shell history.

## Verification notes for Pete

Checked 1 Jan 2027 against the [v5.25.7 README](https://github.com/nuthatch-org/nuthatch/blob/v5.25.7/README.md), [contract guide](https://github.com/nuthatch-org/nuthatch/blob/v5.25.7/docs/quickstart-your-contract.md), [subgraph guide](https://github.com/nuthatch-org/nuthatch/blob/v5.25.7/docs/check-a-subgraph-locally.md) and the help output of the checksum verified v5.25.7 Linux binary.
The subgraph import, port report, view generation, indexing, table listing and stop commands ran successfully on a small local ERC-20 subgraph fixture with a 20 block backfill. The installer itself was downloaded and read, but not run, to avoid changing the installed copy.

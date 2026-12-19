# Use a nest as a JSON-RPC node

A nest can answer the one JSON-RPC call its own rows can answer, `eth_getLogs`, and forward every
other call to your upstream node. A wallet app that wants "an Ethereum node" (Rotki, Otterscan) is
pointed at the nest and needs no change.

It is **not an archive node.** A nest holds no EVM state. `eth_call`, balances, transactions, blocks and
receipts all come from your upstream, and a client that tags the endpoint "archive" is reporting the
upstream's answer.

## Turn it on

```
NUTHATCH_JSON_RPC_UPSTREAM=https://your-node.example/key nuthatch dev --json-rpc
```

- `--json-rpc` (or `NUTHATCH_JSON_RPC=1`) serves `POST /rpc` on the serving port. It is off unless asked for.
- `--json-rpc-upstream` (or `NUTHATCH_JSON_RPC_UPSTREAM`, comma-separated, tried in order) is where
  everything the nest does not answer goes. Without it, the nest's own indexing RPCs are used.
  The URL is never logged.
- It serves **loopback only.** `dev` refuses `--json-rpc` on any other `--listen`, because the route relays
  your upstream and carries no authentication; that is a gateway's job.
- `--cors` applies to it as to every route.
- A single nest only (not a `mounts.toml` runtime).

Point the app at `http://127.0.0.1:8288/rpc`.

## What is answered here, and what is forwarded

`eth_getLogs` is answered from the nest's sealed rows **only when all of these hold**; otherwise the
**whole request** is forwarded, never a partial or empty answer standing in for "not held":

1. The filter has an `address` (a string or a list) and every address is a contract the nest declares.
2. topic0 is present and every alternative listed is an event the nest stores for every one of those addresses.
   Topics 1 to 3 may be `null`, a hash or a list of hashes.
3. `fromBlock` and `toBlock` are block numbers (or `earliest`) and the whole range lies in sealed
   history the nest read from the start: no earlier than the nest's recorded start block (and the
   contract's own `start_block`), no later than `sealed_through`. Tags (`latest`, `safe`, `finalized`,
   `pending`) and `blockHash` filters are forwarded, as is a range that reaches the unsealed tip.
4. Every log in the range has a `transactionIndex` in the nest's local sidecar (`tx_index`, beside the hot
   store, never in a sealed row). A log read from a source that gave none (a Xatu file, a mirror), or sealed
   before the sidecar existed, has none, and a range holding one is forwarded; a value is never invented.
5. No log of a declared event has failed to decode since this process started (those are rows the nest
   does not hold; see `nuthatch_logs_undecoded_total`).
6. Every row's topics and data can be rebuilt from its stored typed parameters and decode back to the same
   values. Raw topics and data are not stored, so this is an inference that holds for canonically
   encoded events. An event with an array or tuple parameter is forwarded.
7. The answer holds at most 10,000 logs.

A local log carries `address`, `topics`, `data`, `blockNumber`, `blockHash`, `transactionHash`,
`transactionIndex`, `logIndex` and `removed: false`, sorted by block then log index. It carries no
`blockTimestamp`.

Everything else (`eth_chainId`, `eth_blockNumber`, `eth_call`, `eth_getBalance`, `net_version`, ...) is
forwarded as sent, and the upstream's answer, an error included, is returned as it came. A batch is
answered in request order: what the nest can answer locally, and one batch upstream for the rest.
Malformed JSON and invalid requests get the JSON-RPC error objects (`-32700`, `-32600`).

## Seeing which it was

Each call logs one line, `json-rpc local ...` or `json-rpc forwarded ...`, with the method, the block
range and, for a forward, the reason. `/metrics` counts them:

```
nuthatch_json_rpc_requests_total{answer="local"} 1
nuthatch_json_rpc_requests_total{answer="forwarded"} 1
```

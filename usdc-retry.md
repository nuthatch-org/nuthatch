# USDC retry regression

Offline fake CLI, RPC and clock; no live chain claims. NUTHATCH_RPC points to a fake endpoint to exercise the seven-day timeout despite the public-RPC guard. Clock advances 241 seconds per call. Fixtures retained at /Users/pepe/tpq-node/jobs/20261229-170005-5e6/repo/usdc-retry-eomk5mmi.

Exact agent-visible transcript:

```text
$ bash skills/nuthatch-query/query.sh prepare USDC 7
indexing 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48 on mainnet, last 7 days (~50400 blocks), events Transfer, public RPCs
note: the resolved ABI had no ERC-20 Transfer(address,address,uint256); injected the standard entry
backfill cap (240s) hit; requested 7 days is incomplete. Do not answer from partial rows.
Retry from a fresh nest: bash /Users/pepe/tpq-node/jobs/20261229-170005-5e6/repo/skills/nuthatch-query/query.sh prepare 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48 1 mainnet Transfer
The retry covers approximately one day only, not the original window.
[exit 2]
$ bash skills/nuthatch-query/query.sh sql SELECT * FROM usdc__transfer
no completed window: run query.sh prepare <token> first; partial rows are not an answer
[exit 2]
$ bash skills/nuthatch-query/query.sh prepare USDC 1
indexing 0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48 on mainnet, last 1 days (~7200 blocks), events Transfer, public RPCs
note: the resolved ABI had no ERC-20 Transfer(address,address,uint256); injected the standard entry
COVERAGE: requested 1 days (~7200 blocks); start block 92800; indexed through 100000; reference tip 100000 (tolerance 100 blocks). Approximate window, not full history.
indexed 1 Transfer rows in 482 s

TABLE   "usdc__transfer"  columns: block_number, block_timestamp (unix s), "from", "to" (double-quote these), value_dec, value_overflow
VIEWS   buyers(buyer, transfers_in, received_raw, first_ts, last_ts)  recipients, mints excluded
        net_position(addr, net_raw)                                    received minus sent in the window (not a balance)
NOTES   *_raw are exact decimal text: ORDER BY CAST(received_raw AS DECIMAL(38,0)). Divide by 10^decimals (this token: 6) for tokens.
        "buyer" = recipient of Transfers; routers/pools/exchanges appear too. Window is approximately 1 days, not full history.
        Write ONE read-only SELECT, run: /Users/pepe/tpq-node/jobs/20261229-170005-5e6/repo/skills/nuthatch-query/query.sh sql "<SELECT ...>"

DEFAULT ANSWER: top 10 accumulators (net_position) in the window
COVERAGE: requested 1 days (~7200 blocks); start block 92800; indexed through 100000; reference tip 100000 (tolerance 100 blocks). Approximate window, not full history.
FRESH_ONE_DAY_ROW
PASTE-TO-ANSWER 723 s
[exit 0]
$ bash skills/nuthatch-query/query.sh sql SELECT * FROM usdc__transfer
COVERAGE: requested 1 days (~7200 blocks); start block 92800; indexed through 100000; reference tip 100000 (tolerance 100 blocks). Approximate window, not full history.
FRESH_ONE_DAY_ROW
[exit 0]
```

Assertions passed: partial rows existed, SQL refused them, retry init saw no old rows, and both retry and subsequent SQL reported one-day coverage.

Validation limitation: `yatr run --agent ci` passed agents-check and crate-sbom, then failed at deny:
```text
failed to acquire advisory database lock: failed to obtain lock file '/Users/pepe/.cargo/advisory-dbs/db.lock': attempted to take an exclusive lock on a read-only path
```
No retry around the permission boundary. Shell syntax and plugin mirror comparison passed. The issue page could not be retrieved; this reproduction follows the supplied brief. This test proves wrapper behaviour under the fixture, not live RPC completeness or concurrent preparation safety.

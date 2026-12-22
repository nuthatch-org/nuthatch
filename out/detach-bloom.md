# Detached `dev` tip bloom check (5.25.7)

## Decision: YES, take it into 5.25.7

- On main, `dev --detach` has no tip check by default, so a user following a `--detach` quickstart gets none.
- `docs/releases/v5.25.7.md` already says bloom checks are on by default "in single-nest `dev`". That is false for detached runs until this lands.
- The change removes the `NUTHATCH_DETACHED_CHILD` switch. `--bloom-check 0` still turns it off, `--bloom-check [N]` still checks all windows, runtime directories are untouched.
- Against: detached nests that upgrade start making extra requests without asking.

## Extra request cost

The #3371 PR body was NOT read (`gh` on this machine returns 401 and I did not work around it).
What follows comes from what is in the tree, `docs/operators.md`, "Checking an answer against the bloom":
one `eth_getBlockByNumber` per checked block the answer holds no log for, and, if a bloom matches,
up to 2 more `eth_getLogs` with 200 ms then 400 ms backoff. A tip window with a log in every checked block costs nothing.

My estimate, not measured on a live endpoint, using the Alchemy rates in operators.md
(header 20 CU, getLogs 60 CU, $0.45 per million CU), newest 8 blocks, 300 s poll (what the test log shows for Arbitrum):

- Worst case per poll: 8 x 20 + 2 x 60 = 280 CU.
- 288 polls a day = 80,640 CU a day, about 2.4M CU or $1.09 a month.
- With a fast `--poll-interval` every new block can be checked: on Arbitrum up to 345,600 header reads a day
  (about 6.9M CU, about $93 a month), plus re-asks.

Limit worth knowing: at a 300 s poll on Arbitrum only 8 of roughly 1,200 new blocks per poll are checked.
It covers the tip race, not the whole window.

## Test results

Before the fix (throwaway HOME), `e2e_dev_detach`: 12 passed, 1 failed:

    detached_dev_recovers_a_tip_log_from_an_initially_empty_answer
    assertion `left == right` failed: the tip must be re-asked   left: 1   right: 2

After (throwaway HOME):

    test e2e_dev_detach::a_dev_that_fails_to_start_fails_the_detach_with_its_log ... ok
    test e2e_dev_detach::a_taken_port_is_port_in_use_not_a_false_success ... ok
    test e2e_dev_detach::a_taken_port_leaves_no_store_behind ... ok
    test e2e_dev_detach::bloom_check_zero_keeps_the_tip_check_off_detached_and_foreground ... ok
    test e2e_dev_detach::detach_returns_serving_then_sql_answers_and_stop_ends_it ... ok
    test e2e_dev_detach::detach_without_a_nest_is_no_nest ... ok
    test e2e_dev_detach::detached_dev_recovers_a_tip_log_from_an_initially_empty_answer ... ok
    test e2e_dev_detach::foreground_dev_recovers_a_tip_log_from_an_initially_empty_answer ... ok
    test e2e_dev_detach::the_query_dev_prints_returns_rows_when_pasted ... ok
    test e2e_dev_detach::a_quiet_window_is_named_while_wait_rows_waits ... ok
    test e2e_dev_detach::wait_rows_returns_once_a_row_is_indexed ... ok
    test e2e_dev_detach::wait_rows_times_out_with_its_own_code_and_leaves_the_nest_running ... ok
    test e2e_dev_detach::a_renamed_binary_is_still_known_by_its_executable ... ok
    test result: ok. 25 passed; 0 failed; 0 ignored; 0 measured; 826 filtered out; finished in 23.50s
    test rpc::bloom_check_tests::a_header_without_a_logs_bloom_leaves_the_window_unchecked ... ok
    test rpc::bloom_check_tests::a_negative_bloom_on_the_trailing_block_needs_no_retry ... ok
    test rpc::bloom_check_tests::a_partial_answer_the_retries_never_mend_is_accepted_as_it_came ... ok
    test rpc::bloom_check_tests::a_partially_omitted_window_recovers_from_another_endpoint ... ok
    test rpc::bloom_check_tests::a_partly_mended_window_keeps_asking_for_the_blocks_still_missing ... ok
    test rpc::bloom_check_tests::a_partly_mended_window_keeps_what_it_mended_when_the_retries_run_out ... ok
    test rpc::bloom_check_tests::a_persistent_false_positive_is_accepted_after_the_retries_and_counted ... ok
    test rpc::bloom_check_tests::a_wide_partial_window_reads_only_missing_headers_in_capped_batches ... ok
    test rpc::bloom_check_tests::a_wide_window_reads_its_headers_in_capped_batches ... ok
    test rpc::bloom_check_tests::a_window_wider_than_the_header_batch_is_checked_batch_by_batch ... ok
    test rpc::bloom_check_tests::an_answer_covering_every_block_costs_no_header_calls ... ok
    test rpc::bloom_check_tests::an_empty_answer_a_bloom_contradicts_is_asked_again_elsewhere ... ok
    test rpc::bloom_check_tests::live_bloom_overhead ... ignored, needs a live RPC endpoint
    test rpc::bloom_check_tests::an_empty_answer_every_bloom_agrees_with_is_not_asked_again ... ok
    test rpc::bloom_check_tests::an_unreadable_bloom_keeps_a_partial_answer_unchecked ... ok
    test rpc::bloom_check_tests::the_bloom_log_lines_have_single_spaces ... ok
    test rpc::bloom_check_tests::recovered_logs_are_sorted_and_overlap_is_deduplicated ... ok
    test rpc::bloom_check_tests::retries_with_only_already_covered_blocks_keep_the_original_answer ... ok
    test rpc::bloom_check_tests::tip_bloom_check_reads_only_missing_headers_in_the_tip_tail ... ok
    test rpc::bloom_check_tests::without_the_flag_a_partial_answer_costs_no_header_calls ... ok
    test rpc::bloom_check_tests::without_the_flag_an_empty_answer_is_taken_as_it_comes ... ok
    test result: ok. 22 passed; 0 failed; 1 ignored; 0 measured; 2777 filtered out; finished in 0.87s
    test e2e_dev_detach::bloom_check_zero_keeps_the_tip_check_off_detached_and_foreground ... ok
    test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 850 filtered out; finished in 9.07s

`yatr run --agent ci` (throwaway HOME): 26 tasks ok, `test` failed with 3685 passed, 4 failed, 22 skipped.

- `bench::tests::default_bench_work_is_not_under_temp_dir`: caused by my throwaway HOME being under temp; passes with HOME outside it.
- These 3 also fail on the base commit 49aa274b on this Mac:
  `pr_review_harness::a_callee_the_diff_names_arrives_and_a_hostile_token_is_rejected_before_grep`,
  `mcp::authoring::tests::an_indexer_an_earlier_server_left_running_is_adopted_and_stopped`,
  `mcp::authoring::tests::a_planted_pidfile_aims_nothing`.

## Diff

```diff
68135a26 I check the tip bloom by default under dev --detach too

diff --git a/docs/CHANGELOG.md b/docs/CHANGELOG.md
index 4a1b2492..aaa8a1b3 100644
--- a/docs/CHANGELOG.md
+++ b/docs/CHANGELOG.md
@@ -2,9 +2,9 @@
 
 ## Unreleased
 
-- Foreground single-nest `nuthatch dev` now checks for omitted logs against the newest eight
+- Single-nest `nuthatch dev`, with or without `--detach`, now checks for omitted logs against the newest eight
   blocks' `logsBloom`, with up to two re-asks. Use `--bloom-check 0` to disable the check or
-  `--bloom-check [N]` to cover all windows. Detached `dev` still requires the flag (#3370).
+  `--bloom-check [N]` to cover all windows (#3370).
 - `nuthatch init` and `nuthatch add` ask the next RPC endpoint after 2 seconds instead of 20 when one
   leaves a request unanswered, which `rpc.mevblocker.io` does often enough to have made most mainnet
   `init` runs take about 22 seconds. A pool too slow for that still gets the 20.
diff --git a/docs/operators.md b/docs/operators.md
index 34c58e91..40d43b78 100644
--- a/docs/operators.md
+++ b/docs/operators.md
@@ -967,7 +967,7 @@ and `--concurrency`):
 | `--listen` | bind address. Defaults to `127.0.0.1:8288` |
 | `--rpc` | override configured endpoints without editing config. Repeatable. Single-chain runtimes only (ambiguous once a runtime spans chains) |
 | `--rpc-fallback` | endpoint(s) asked only while every other endpoint is failing. Repeatable. Put a paid key here behind free endpoints and it bills only for what they could not answer. Otherwise endpoints share the load round-robin, so a paid key in `--rpc` takes its share of every call. Single-chain runtimes only |
-| `--bloom-check [N]` | for every block a window's `eth_getLogs` answer holds no log for (all of them when it comes back empty), read the header `logsBloom` and, if one allows a log of this nest, ask again over those blocks (up to N times, default 2, backing off 200 ms and doubling, on another endpoint when the pool has one). Foreground single-nest `dev` checks the newest 8 blocks by default. Pass 0 to disable or pass a positive N to check all windows. Detached `dev` checks only with a positive N or the bare flag. See [Checking an answer against the bloom](#checking-an-answer-against-the-bloom) |
+| `--bloom-check [N]` | for every block a window's `eth_getLogs` answer holds no log for (all of them when it comes back empty), read the header `logsBloom` and, if one allows a log of this nest, ask again over those blocks (up to N times, default 2, backing off 200 ms and doubling, on another endpoint when the pool has one). Single-nest `dev`, detached or not, checks the newest 8 blocks by default. Pass 0 to disable or pass a positive N to check all windows. See [Checking an answer against the bloom](#checking-an-answer-against-the-bloom) |
 | `--history-source xatu` | **Since 5.24.2.** Read old logs and block timestamps from ethPandaOps' public Xatu Parquet, the RPC for the tail and anything it lacks. Ethereum mainnet only; off unless named. No checksum is checked on the files; two blocks per file are spot-checked against the RPC, a sample only. [Details and trust limit](history-from-xatu.md#log-content-the-trust-model) |
 | `--seal-direct` | backfill finalised history straight to Parquet, bypassing the hot store. Prerequisite for `--concurrency`; the storage path alone is not a speedup. Current figures: [benchmarks.md](benchmarks.md) |
 | `--concurrency` | concurrent window fetches during seal-direct backfill. 8-16 against your own node; low on rate-limited public RPC |
@@ -1040,7 +1040,7 @@ bundle hash, so it neither invalidates segment reuse nor forces a re-index.
 
 ## Checking an answer against the bloom
 
-A lagging RPC can answer `[]` for a block that holds logs or return the earlier blocks' logs while silently leaving out the newest block. Foreground single-nest `nuthatch dev` checks the newest eight blocks at the observed head and re-asks up to twice. Use `--bloom-check 0` to disable the check. Pass `--bloom-check` to cover all windows, including backfill, with two re-asks. Detached `dev` requires the flag to enable checking.
+A lagging RPC can answer `[]` for a block that holds logs or return the earlier blocks' logs while silently leaving out the newest block. Single-nest `nuthatch dev`, detached or not, checks the newest eight blocks at the observed head and re-asks up to twice. Use `--bloom-check 0` to disable the check. Pass `--bloom-check` to cover all windows, including backfill, with two re-asks.
 
 ```
 nuthatch dev --bloom-check
diff --git a/plugin-directory/skills/nuthatch-builder/cli-reference.md b/plugin-directory/skills/nuthatch-builder/cli-reference.md
index a32e3df8..4209194b 100644
--- a/plugin-directory/skills/nuthatch-builder/cli-reference.md
+++ b/plugin-directory/skills/nuthatch-builder/cli-reference.md
@@ -160,7 +160,7 @@ Run the indexer: poll logs, store entities, and serve the API
 - `--state-rpc <STATE_RPC>` - Archive endpoint(s) for resolving declared `[[calls]]` - RFC-0023 tier 3 (repeatable)
 - `--rpc <RPC>` - Use only these `rpc_urls` at runtime without editing the config (repeatable). Point at your own node
 - `--rpc-fallback <RPC_FALLBACK>` - Endpoint(s) asked only while every other endpoint is failing (repeatable): a paid key kept behind free public endpoints, so it bills only for the calls they could not answer. A flag rather than config, because a keyed URL does not belong in the nest
-- `--bloom-check <BLOOM_CHECK>` - Cross-check an `eth_getLogs` answer against the block headers' `logsBloom`. When a block of the window has no log in the answer (every block, if it came back empty) but its header's bloom says a log of this nest may be there, ask again over those blocks (up to N times, with backoff, on another endpoint when the pool has one) and merge what comes back. Catches a provider answering `[]`, or leaving out its newest block, for blocks it has logs for. Costs one header call per block the answer holds no log for, and one more `eth_getLogs` per re-ask. A bloom has false positives (about a quarter of the blocks for a sparse address), so an answer still without those logs after N asks is accepted and counted in the log. Foreground single-nest dev defaults to 2 re-asks on the newest 8 blocks. Pass `--bloom-check 0` to disable, or `--bloom-check [N]` to check all windows (2 if N is omitted). Detached dev enables the check only when the flag is passed
+- `--bloom-check <BLOOM_CHECK>` - Cross-check an `eth_getLogs` answer against the block headers' `logsBloom`. When a block of the window has no log in the answer (every block, if it came back empty) but its header's bloom says a log of this nest may be there, ask again over those blocks (up to N times, with backoff, on another endpoint when the pool has one) and merge what comes back. Catches a provider answering `[]`, or leaving out its newest block, for blocks it has logs for. Costs one header call per block the answer holds no log for, and one more `eth_getLogs` per re-ask. A bloom has false positives (about a quarter of the blocks for a sparse address), so an answer still without those logs after N asks is accepted and counted in the log. Single-nest dev, detached or not, defaults to 2 re-asks on the newest 8 blocks. Pass `--bloom-check 0` to disable, or `--bloom-check [N]` to check all windows (2 if N is omitted)
 - `--history-source <HISTORY_SOURCE>` - Backfill old history from a public dataset instead of `eth_getLogs` and per-block header calls (`xatu`: ethPandaOps' Parquet files, Ethereum mainnet only). The RPC still serves the tail, which the dataset lags by 9 to 13 hours, and anything the dataset cannot. Off unless named. No checksum is checked on the files: a damaged or tampered logs file that still decodes is served as the chain's logs. Two blocks per file are spot-checked against the RPC (always on with this flag, only a sample; #3102). A flag rather than config: where history is read from does not change what the nest is. Since 5.24.2
 - `--history-url <HISTORY_URL>` - Where the dataset's files are served from, to use a mirror. Needs `--history-source`. Since 5.24.2
 - `--trace-rpc <TRACE_RPC>` - Endpoint(s) answering `trace_filter` for an address-history nest (RFC-0063, repeatable). Defaults to the nest's RPC; give an index-backed trace API here when that one re-executes blocks to answer
diff --git a/plugin/skills/nuthatch-builder/cli-reference.md b/plugin/skills/nuthatch-builder/cli-reference.md
index a32e3df8..4209194b 100644
--- a/plugin/skills/nuthatch-builder/cli-reference.md
+++ b/plugin/skills/nuthatch-builder/cli-reference.md
@@ -160,7 +160,7 @@ Run the indexer: poll logs, store entities, and serve the API
 - `--state-rpc <STATE_RPC>` - Archive endpoint(s) for resolving declared `[[calls]]` - RFC-0023 tier 3 (repeatable)
 - `--rpc <RPC>` - Use only these `rpc_urls` at runtime without editing the config (repeatable). Point at your own node
 - `--rpc-fallback <RPC_FALLBACK>` - Endpoint(s) asked only while every other endpoint is failing (repeatable): a paid key kept behind free public endpoints, so it bills only for the calls they could not answer. A flag rather than config, because a keyed URL does not belong in the nest
-- `--bloom-check <BLOOM_CHECK>` - Cross-check an `eth_getLogs` answer against the block headers' `logsBloom`. When a block of the window has no log in the answer (every block, if it came back empty) but its header's bloom says a log of this nest may be there, ask again over those blocks (up to N times, with backoff, on another endpoint when the pool has one) and merge what comes back. Catches a provider answering `[]`, or leaving out its newest block, for blocks it has logs for. Costs one header call per block the answer holds no log for, and one more `eth_getLogs` per re-ask. A bloom has false positives (about a quarter of the blocks for a sparse address), so an answer still without those logs after N asks is accepted and counted in the log. Foreground single-nest dev defaults to 2 re-asks on the newest 8 blocks. Pass `--bloom-check 0` to disable, or `--bloom-check [N]` to check all windows (2 if N is omitted). Detached dev enables the check only when the flag is passed
+- `--bloom-check <BLOOM_CHECK>` - Cross-check an `eth_getLogs` answer against the block headers' `logsBloom`. When a block of the window has no log in the answer (every block, if it came back empty) but its header's bloom says a log of this nest may be there, ask again over those blocks (up to N times, with backoff, on another endpoint when the pool has one) and merge what comes back. Catches a provider answering `[]`, or leaving out its newest block, for blocks it has logs for. Costs one header call per block the answer holds no log for, and one more `eth_getLogs` per re-ask. A bloom has false positives (about a quarter of the blocks for a sparse address), so an answer still without those logs after N asks is accepted and counted in the log. Single-nest dev, detached or not, defaults to 2 re-asks on the newest 8 blocks. Pass `--bloom-check 0` to disable, or `--bloom-check [N]` to check all windows (2 if N is omitted)
 - `--history-source <HISTORY_SOURCE>` - Backfill old history from a public dataset instead of `eth_getLogs` and per-block header calls (`xatu`: ethPandaOps' Parquet files, Ethereum mainnet only). The RPC still serves the tail, which the dataset lags by 9 to 13 hours, and anything the dataset cannot. Off unless named. No checksum is checked on the files: a damaged or tampered logs file that still decodes is served as the chain's logs. Two blocks per file are spot-checked against the RPC (always on with this flag, only a sample; #3102). A flag rather than config: where history is read from does not change what the nest is. Since 5.24.2
 - `--history-url <HISTORY_URL>` - Where the dataset's files are served from, to use a mirror. Needs `--history-source`. Since 5.24.2
 - `--trace-rpc <TRACE_RPC>` - Endpoint(s) answering `trace_filter` for an address-history nest (RFC-0063, repeatable). Defaults to the nest's RPC; give an index-backed trace API here when that one re-executes blocks to answer
diff --git a/skills/nuthatch-builder/cli-reference.md b/skills/nuthatch-builder/cli-reference.md
index a32e3df8..4209194b 100644
--- a/skills/nuthatch-builder/cli-reference.md
+++ b/skills/nuthatch-builder/cli-reference.md
@@ -160,7 +160,7 @@ Run the indexer: poll logs, store entities, and serve the API
 - `--state-rpc <STATE_RPC>` - Archive endpoint(s) for resolving declared `[[calls]]` - RFC-0023 tier 3 (repeatable)
 - `--rpc <RPC>` - Use only these `rpc_urls` at runtime without editing the config (repeatable). Point at your own node
 - `--rpc-fallback <RPC_FALLBACK>` - Endpoint(s) asked only while every other endpoint is failing (repeatable): a paid key kept behind free public endpoints, so it bills only for the calls they could not answer. A flag rather than config, because a keyed URL does not belong in the nest
-- `--bloom-check <BLOOM_CHECK>` - Cross-check an `eth_getLogs` answer against the block headers' `logsBloom`. When a block of the window has no log in the answer (every block, if it came back empty) but its header's bloom says a log of this nest may be there, ask again over those blocks (up to N times, with backoff, on another endpoint when the pool has one) and merge what comes back. Catches a provider answering `[]`, or leaving out its newest block, for blocks it has logs for. Costs one header call per block the answer holds no log for, and one more `eth_getLogs` per re-ask. A bloom has false positives (about a quarter of the blocks for a sparse address), so an answer still without those logs after N asks is accepted and counted in the log. Foreground single-nest dev defaults to 2 re-asks on the newest 8 blocks. Pass `--bloom-check 0` to disable, or `--bloom-check [N]` to check all windows (2 if N is omitted). Detached dev enables the check only when the flag is passed
+- `--bloom-check <BLOOM_CHECK>` - Cross-check an `eth_getLogs` answer against the block headers' `logsBloom`. When a block of the window has no log in the answer (every block, if it came back empty) but its header's bloom says a log of this nest may be there, ask again over those blocks (up to N times, with backoff, on another endpoint when the pool has one) and merge what comes back. Catches a provider answering `[]`, or leaving out its newest block, for blocks it has logs for. Costs one header call per block the answer holds no log for, and one more `eth_getLogs` per re-ask. A bloom has false positives (about a quarter of the blocks for a sparse address), so an answer still without those logs after N asks is accepted and counted in the log. Single-nest dev, detached or not, defaults to 2 re-asks on the newest 8 blocks. Pass `--bloom-check 0` to disable, or `--bloom-check [N]` to check all windows (2 if N is omitted)
 - `--history-source <HISTORY_SOURCE>` - Backfill old history from a public dataset instead of `eth_getLogs` and per-block header calls (`xatu`: ethPandaOps' Parquet files, Ethereum mainnet only). The RPC still serves the tail, which the dataset lags by 9 to 13 hours, and anything the dataset cannot. Off unless named. No checksum is checked on the files: a damaged or tampered logs file that still decodes is served as the chain's logs. Two blocks per file are spot-checked against the RPC (always on with this flag, only a sample; #3102). A flag rather than config: where history is read from does not change what the nest is. Since 5.24.2
 - `--history-url <HISTORY_URL>` - Where the dataset's files are served from, to use a mirror. Needs `--history-source`. Since 5.24.2
 - `--trace-rpc <TRACE_RPC>` - Endpoint(s) answering `trace_filter` for an address-history nest (RFC-0063, repeatable). Defaults to the nest's RPC; give an index-backed trace API here when that one re-executes blocks to answer
diff --git a/src/cli.rs b/src/cli.rs
index 78818310..31446d93 100644
--- a/src/cli.rs
+++ b/src/cli.rs
@@ -1998,9 +1998,8 @@ pub struct DevArgs {
     /// one header call per block the answer holds no log for, and one more `eth_getLogs` per
     /// re-ask. A bloom has false positives (about a quarter of the blocks for a sparse address), so
     /// an answer still without those logs after N asks is accepted and counted in the log.
-    /// Foreground single-nest dev defaults to 2 re-asks on the newest 8 blocks. Pass
+    /// Single-nest dev, detached or not, defaults to 2 re-asks on the newest 8 blocks. Pass
     /// `--bloom-check 0` to disable, or `--bloom-check [N]` to check all windows (2 if N is omitted).
-    /// Detached dev enables the check only when the flag is passed.
     #[arg(
         long = "bloom-check",
         value_name = "RETRIES",
diff --git a/src/detach.rs b/src/detach.rs
index b1779fb1..3b2246bc 100644
--- a/src/detach.rs
+++ b/src/detach.rs
@@ -587,8 +587,6 @@ pub async fn start(dir: &str, listen: &str, json: bool, wait_rows: Option<Durati
         .stdout(log.try_clone()?)
         .stderr(log)
         .env("NO_COLOR", "1")
-        // Preserve the detached child's explicit opt-in for the bloom check.
-        .env("NUTHATCH_DETACHED_CHILD", "1")
         // The parent prints the feedback line once, in the user's terminal; the child's is not wanted.
         .env("NUTHATCH_NO_FEEDBACK", "1");
     {
diff --git a/src/indexer.rs b/src/indexer.rs
index 9089231e..de944642 100644
--- a/src/indexer.rs
+++ b/src/indexer.rs
@@ -110,8 +110,7 @@ pub async fn dev(args: DevArgs) -> Result<()> {
             "bloom check on: blocks omitted from an eth_getLogs answer with a matching logsBloom are re-asked up to {n} time(s)"
         );
     }
-    let rpc = if args.bloom_check.is_none() && std::env::var_os("NUTHATCH_DETACHED_CHILD").is_none()
-    {
+    let rpc = if args.bloom_check.is_none() {
         rpc.with_tip_bloom_check(8, 2)
     } else {
         rpc
diff --git a/tests/e2e_dev_detach.rs b/tests/e2e_dev_detach.rs
index 823fbc29..a9945f6e 100644
--- a/tests/e2e_dev_detach.rs
+++ b/tests/e2e_dev_detach.rs
@@ -180,8 +180,9 @@ fn files_in(dir: &Path) -> Vec<String> {
     names
 }
 
-#[test]
-fn foreground_dev_recovers_a_tip_log_from_an_initially_empty_answer() {
+/// Runs `dev` over a chain whose first answer for the tip block is `[]` though its bloom allows a
+/// match. Returns how often the tip was asked for and `/ready` once the tip was committed.
+fn run_dev_over_a_lagging_tip(detach: bool, extra: &[&str]) -> (usize, Value) {
     use alloy_primitives::{hex as alloy_hex, Bloom, BloomInput};
     use std::sync::atomic::{AtomicUsize, Ordering};
     use std::sync::Arc;
@@ -219,26 +220,39 @@ fn foreground_dev_recovers_a_tip_log_from_an_initially_empty_answer() {
     )
     .unwrap();
     let listen = format!("127.0.0.1:{}", free_port());
-    let mut child = Command::new(env!("CARGO_BIN_EXE_nuthatch"))
-        .args([
-            "dev",
-            "--dir",
-            nest.path().to_str().unwrap(),
-            "--rpc",
-            &rpc,
-            "--listen",
-            &listen,
-            "--no-admin",
-        ])
-        .env_remove("NUTHATCH_DETACHED_CHILD")
-        .stdin(Stdio::null())
-        .spawn()
-        .unwrap();
-    let reap = Reap(u64::from(child.id()));
+    let state = tempfile::tempdir().unwrap();
+    let mut args = vec![
+        "dev",
+        "--dir",
+        nest.path().to_str().unwrap(),
+        "--rpc",
+        &rpc,
+        "--listen",
+        &listen,
+        "--no-admin",
+    ];
+    args.extend_from_slice(extra);
+
+    let (reap, mut child) = if detach {
+        args.extend_from_slice(&["--detach", "--json"]);
+        let (code, stdout, stderr) = nuthatch(state.path(), &args);
+        assert_eq!(code, 0, "{stdout}{stderr}");
+        let started: Value = serde_json::from_str(stdout.trim()).expect("one JSON object");
+        (Reap(started["pid"].as_u64().expect("a pid")), None)
+    } else {
+        let child = Command::new(env!("CARGO_BIN_EXE_nuthatch"))
+            .args(&args)
+            .stdin(Stdio::null())
+            .spawn()
+            .unwrap();
+        (Reap(u64::from(child.id())), Some(child))
+    };
 
     let deadline = Instant::now() + Duration::from_secs(10);
     let ready = loop {
-        assert!(child.try_wait().unwrap().is_none(), "dev exited early");
+        if let Some(child) = child.as_mut() {
+            assert!(child.try_wait().unwrap().is_none(), "dev exited early");
+        }
         if std::net::TcpStream::connect(&listen).is_ok() {
             let ready = get_ready(&listen);
             if ready["last_block"] == TIP {
@@ -249,18 +263,44 @@ fn foreground_dev_recovers_a_tip_log_from_an_initially_empty_answer() {
         std::thread::sleep(Duration::from_millis(25));
     };
     drop(reap);
-    child.wait().unwrap();
+    if let Some(mut child) = child {
+        child.wait().unwrap();
+    }
+    (tip_asks.load(Ordering::Relaxed), ready)
+}
+
+#[test]
+fn foreground_dev_recovers_a_tip_log_from_an_initially_empty_answer() {
+    let (tip_asks, ready) = run_dev_over_a_lagging_tip(false, &[]);
+    assert_eq!(tip_asks, 2, "the tip must be re-asked");
     assert_eq!(
-        tip_asks.load(Ordering::Relaxed),
-        2,
-        "the tip must be re-asked"
+        ready["first_block_indexed"], TIP,
+        "the recovered log must be stored"
     );
+}
+
+#[test]
+fn detached_dev_recovers_a_tip_log_from_an_initially_empty_answer() {
+    let (tip_asks, ready) = run_dev_over_a_lagging_tip(true, &[]);
+    assert_eq!(tip_asks, 2, "the tip must be re-asked");
     assert_eq!(
         ready["first_block_indexed"], TIP,
         "the recovered log must be stored"
     );
 }
 
+#[test]
+fn bloom_check_zero_keeps_the_tip_check_off_detached_and_foreground() {
+    for detach in [true, false] {
+        let (tip_asks, ready) = run_dev_over_a_lagging_tip(detach, &["--bloom-check", "0"]);
+        assert_eq!(tip_asks, 1, "detach={detach}: the tip must not be re-asked");
+        assert!(
+            ready["first_block_indexed"].is_null(),
+            "detach={detach}: {ready}"
+        );
+    }
+}
+
 #[test]
 fn detach_returns_serving_then_sql_answers_and_stop_ends_it() {
     let rpc = serve_rpc(42_161);
```

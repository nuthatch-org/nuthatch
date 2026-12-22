# at / at_time on a nest with more than 64 tables

## Verdict: put it in the next release

The first outside user's nest (nuthatch-org/polymarket-nest, 67 tables) hits it, the fix is small and
changes no API, schema or stored data, and nests of 65 tables or fewer run the same single statement as before.

## Cause

Burrmill refuses a statement with more than 64 set operations. Two statements we generate have one
`UNION ALL` arm per table:

- `row_bracket` (src/serve.rs): HTTP `/at` and `/sql?at_time=`, MCP `at` and `sql` `at_time`. The HTTP
  routes had the limit; MCP only forwards to them.
- `sealed_probe` (core/src/bind.rs): HTTP `/entity/{id}` for a sealed row (node and embed). Not in the
  brief. It counts tables with sealed segments, not declared tables.

Both now run in batches of 64 arms. A batched time placement also bounds each batch to `last_block` read
beforehand, so rows arriving between batches cannot produce a mismatched bracket. A reorg landing between
two batches is still possible in principle and was not tested.

## Not covered

- The embed `/entity` change compiles, lints and passes embed-native, but has no test past 64 tables.
- The fixture is synthetic (67 and 130 tables). polymarket-nest itself was not run.
- Two other generated unions were not changed or tested: factory `__children` views (over 65 factory
  events feeding one template) and `port`'s structural check (over 65 exact entities).

## Failing before the fix (current main plus the new test)

```
   Compiling static_assertions v1.1.0
test serve::tests::a_nest_of_many_tables_places_a_time_and_finds_a_sealed_row ... FAILED
thread 'serve::tests::a_nest_of_many_tables_places_a_time_and_finds_a_sealed_row' (5284746) panicked at src/serve.rs:10762:13:
assertion `left == right` failed: 67: {"error":"not in the admitted subset: query nests more than 64 queries or set operations and cannot be planned"}
  left: 500
 right: 200
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 2800 filtered out; finished in 0.77s
```

Point-read half alone reverted (batch size set to 1000), showing the test guards it separately:

```
test serve::tests::a_nest_of_many_tables_places_a_time_and_finds_a_sealed_row ... FAILED
thread 'serve::tests::a_nest_of_many_tables_places_a_time_and_finds_a_sealed_row' (5305797) panicked at src/serve.rs:10789:17:
assertion `left == right` failed: 67 t000: {"error":"internal error"}
  left: 500
 right: 200
test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 2800 filtered out; finished in 0.93s
error: test failed, to rerun pass `--lib`
```

## Passing after

```
test serve::tests::a_nest_of_many_tables_places_a_time_and_finds_a_sealed_row ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 2800 filtered out; finished in 3.34s
test serve::tests::a_time_is_placed_between_the_nests_own_stamped_blocks ... ok
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 2800 filtered out; finished in 0.22s
```

## yatr run --agent ci embed-lint embed-native (macOS)

```
ok   agents-check 0.11s
ok   crate-sbom 1.49s
ok   deny 5.68s
ok   crate-identity 24.99s
ok   fmt-check 1.83s
ok   crate-lodestar-parity 31.15s
ok   crate-fixture-rpc 36.14s
ok   crate-scaffold 40.42s
ok   showcase 0.16s
ok   npm-launcher 9.55s
ok   decode 42.16s
ok   crate-count-receiver 12.88s
ok   parity-bin 19.38s
ok   crate-gateway 57.85s
ok   crate-seal 59.47s
ok   crate-eval-runner 80.36s
ok   crate-timelapse 81.50s
ok   clippy-flight 105.80s
ok   embed-lint 116.35s
ok   clippy-crash-points 147.89s
ok   clippy-folds 177.12s
ok   clippy-counter 210.10s
ok   clippy-graph 242.14s
ok   doctest 271.21s
ok   doctest-features 319.63s
ok   lint 320.72s
ok   clippy-sync-server 336.31s
ok   embed-native 694.22s
FAIL test 598.30s: exit 100 from `cargo nextest run --locked`
FAILED: 1 failed, 28 ok, 1 not run, 869.54s
 FAIL + LEAK [   0.262s] (1590/3688) nuthatch mcp::authoring::tests::an_indexer_an_earlier_server_left_running_is_adopted_and_stopped
 FAIL + LEAK [   0.397s] (1594/3688) nuthatch mcp::authoring::tests::a_planted_pidfile_aims_nothing
        FAIL [   0.116s] (3456/3688) nuthatch::it pr_review_harness::a_callee_the_diff_names_arrives_and_a_hostile_token_is_rejected_before_grep
     Summary [ 399.947s] 3688 tests run: 3685 passed (7 slow), 3 failed, 22 skipped
 FAIL + LEAK [   0.262s] (1590/3688) nuthatch mcp::authoring::tests::an_indexer_an_earlier_server_left_running_is_adopted_and_stopped
 FAIL + LEAK [   0.397s] (1594/3688) nuthatch mcp::authoring::tests::a_planted_pidfile_aims_nothing
        FAIL [   0.116s] (3456/3688) nuthatch::it pr_review_harness::a_callee_the_diff_names_arrives_and_a_hostile_token_is_rejected_before_grep
```

The three failures, run on untouched main (two read `/proc`, which macOS lacks):

```
        FAIL [   0.111s] (1/3) nuthatch::it pr_review_harness::a_callee_the_diff_names_arrives_and_a_hostile_token_is_rejected_before_grep
 FAIL + LEAK [   0.275s] (2/3) nuthatch mcp::authoring::tests::an_indexer_an_earlier_server_left_running_is_adopted_and_stopped
 FAIL + LEAK [   0.342s] (3/3) nuthatch mcp::authoring::tests::a_planted_pidfile_aims_nothing
     Summary [   0.346s] 3 tests run: 0 passed, 3 failed, 3706 skipped
        FAIL [   0.111s] (1/3) nuthatch::it pr_review_harness::a_callee_the_diff_names_arrives_and_a_hostile_token_is_rejected_before_grep
 FAIL + LEAK [   0.275s] (2/3) nuthatch mcp::authoring::tests::an_indexer_an_earlier_server_left_running_is_adopted_and_stopped
 FAIL + LEAK [   0.342s] (3/3) nuthatch mcp::authoring::tests::a_planted_pidfile_aims_nothing
```

## All features (`--features graph,counter,crash-points,flight,sync-server`)

yatr skipped this leg because it depends on `test`, so it was run directly. Same three failures.

```
 FAIL + LEAK [   0.276s] (1755/3976) nuthatch mcp::authoring::tests::an_indexer_an_earlier_server_left_running_is_adopted_and_stopped
 FAIL + LEAK [   0.398s] (1762/3976) nuthatch mcp::authoring::tests::a_planted_pidfile_aims_nothing
        FAIL [   0.133s] (3745/3976) nuthatch::it pr_review_harness::a_callee_the_diff_names_arrives_and_a_hostile_token_is_rejected_before_grep
     Summary [ 769.889s] 3976 tests run: 3973 passed (10 slow), 3 failed, 26 skipped
 FAIL + LEAK [   0.276s] (1755/3976) nuthatch mcp::authoring::tests::an_indexer_an_earlier_server_left_running_is_adopted_and_stopped
 FAIL + LEAK [   0.398s] (1762/3976) nuthatch mcp::authoring::tests::a_planted_pidfile_aims_nothing
        FAIL [   0.133s] (3745/3976) nuthatch::it pr_review_harness::a_callee_the_diff_names_arrives_and_a_hostile_token_is_rejected_before_grep
```

## Diff

````diff
bab18cf2 I place a time and read a sealed row by id on nests with more than 65 tables

diff --git a/CLAUDE.md b/CLAUDE.md
index ca501c14..d70eb07e 100644
--- a/CLAUDE.md
+++ b/CLAUDE.md
@@ -174,3 +174,4 @@ Notes from finished jobs, one line each, oldest first. Agents add one line at th
 - 2026-12-10: a floor test stayed green with one of three call sites reverted; revert each site alone, and give co-tenants different floors.
 - 2026-12-10: a new meta key a node records at start also needs writing in `embed/plain`; `yatr plain-module` plus the `hosts/node/mirror.mjs --follow` leg shows it without browsers.
 - 2026-12-22: one `curl` probe blamed `eth_getCode` for `init`'s 20 s hang; logging the failing method over 8 real runs showed three methods and widened the fix.
+- 2026-12-23: a generated `UNION ALL` over every table hits Burrmill's 64 set-operation bound; batch by `bind::MAX_UNION_ARMS` and test past 64 tables.
diff --git a/core/src/bind.rs b/core/src/bind.rs
index b147eee9..ce691751 100644
--- a/core/src/bind.rs
+++ b/core/src/bind.rs
@@ -63,14 +63,18 @@ pub fn relation(
     (raw, rows, view)
 }
 
-/// The statement that finds which sealed table holds the event at `block`/`log_index`, as a row `t`.
-/// The id names no table, and asking each in turn cost a query per table (#1574). `None` when there
-/// are no tables to ask.
+/// The most `UNION ALL` arms a generated statement may carry: Burrmill refuses more than 64 set
+/// operations, and reads at most 96 relations, in one statement.
+pub const MAX_UNION_ARMS: usize = 64;
+
+/// The statements that find which sealed table holds the event at `block`/`log_index`, as a row `t`,
+/// to run in order until one answers. The id names no table, and asking each in turn cost a query per
+/// table (#1574). Empty when there are no tables to ask.
 pub fn sealed_probe<'a>(
     tables: impl IntoIterator<Item = &'a str>,
     block: u64,
     log_index: u64,
-) -> Option<String> {
+) -> Vec<String> {
     let probe = tables
         .into_iter()
         .map(|t| {
@@ -80,7 +84,10 @@ pub fn sealed_probe<'a>(
             )
         })
         .collect::<Vec<_>>();
-    (!probe.is_empty()).then(|| format!("{} ORDER BY t LIMIT 1", probe.join(" UNION ALL ")))
+    probe
+        .chunks(MAX_UNION_ARMS)
+        .map(|arms| format!("{} ORDER BY t LIMIT 1", arms.join(" UNION ALL ")))
+        .collect()
 }
 
 /// The event at `block`/`log_index` from the one table the probe found, in the shape a single-table
@@ -213,12 +220,12 @@ mod tests {
 
     #[test]
     fn the_probe_quotes_a_table_name_as_a_literal() {
-        assert_eq!(sealed_probe([], 1, 2), None);
+        assert!(sealed_probe([], 1, 2).is_empty());
         assert_eq!(
-            sealed_probe(["a", "o'b"], 5, 3).unwrap(),
-            "SELECT 'a' AS t FROM \"a\" WHERE block_number = 5 AND log_index = 3 UNION ALL \
+            sealed_probe(["a", "o'b"], 5, 3),
+            ["SELECT 'a' AS t FROM \"a\" WHERE block_number = 5 AND log_index = 3 UNION ALL \
              SELECT 'o''b' AS t FROM \"o'b\" WHERE block_number = 5 AND log_index = 3 \
-             ORDER BY t LIMIT 1"
+             ORDER BY t LIMIT 1"]
         );
     }
 
diff --git a/docs/CHANGELOG.md b/docs/CHANGELOG.md
index 4a1b2492..5edfde71 100644
--- a/docs/CHANGELOG.md
+++ b/docs/CHANGELOG.md
@@ -2,6 +2,9 @@
 
 ## Unreleased
 
+- A nest with more than 65 tables can place a time again: `/at`, `/sql?at_time=` and the MCP `at` tool and
+  `sql` `at_time` answered HTTP 500 (`more than 64 queries or set operations`). Reading a sealed row by id,
+  `/entity/{id}`, failed the same way once more than 65 tables had sealed segments.
 - Foreground single-nest `nuthatch dev` now checks for omitted logs against the newest eight
   blocks' `logsBloom`, with up to two re-asks. Use `--bloom-check 0` to disable the check or
   `--bloom-check [N]` to cover all windows. Detached `dev` still requires the flag (#3370).
diff --git a/embed/src/http.rs b/embed/src/http.rs
index 51ef5667..c9a0773c 100644
--- a/embed/src/http.rs
+++ b/embed/src/http.rs
@@ -505,29 +505,32 @@ async fn entity(n: &Nest<'_>, id: &str) -> Answer {
         return answer::not_found(id);
     };
     let manifest = n.cellar.manifest();
-    let Some(probe) = nuthatch_core::bind::sealed_probe(
+    let probes = nuthatch_core::bind::sealed_probe(
         manifest.tables.keys().map(String::as_str),
         block,
         log_index,
-    ) else {
+    );
+    if probes.is_empty() {
         return answer::not_found(id);
-    };
+    }
     let engine = match bind(n).await {
         Ok(engine) => engine,
         Err(e) => return answer::internal_error(&format!("{e:#}")),
     };
-    let found = match engine.collect(&probe, 1).await {
-        Ok((rows, _, _)) => rows,
-        Err(e) => return answer::internal_error(&format!("{e}")),
-    };
-    let Some(table) = found.first().and_then(|r| r["t"].as_str()) else {
-        return answer::not_found(id);
-    };
-    let sql = nuthatch_core::bind::sealed_row(table, block, log_index);
-    match engine.collect(&sql, 1).await {
-        Ok((rows, _, _)) => answer::entity_sealed(id, rows.into_iter().next()),
-        Err(e) => answer::internal_error(&format!("{e}")),
+    for probe in probes {
+        let found = match engine.collect(&probe, 1).await {
+            Ok((rows, _, _)) => rows,
+            Err(e) => return answer::internal_error(&format!("{e}")),
+        };
+        if let Some(table) = found.first().and_then(|r| r["t"].as_str()) {
+            let sql = nuthatch_core::bind::sealed_row(table, block, log_index);
+            return match engine.collect(&sql, 1).await {
+                Ok((rows, _, _)) => answer::entity_sealed(id, rows.into_iter().next()),
+                Err(e) => answer::internal_error(&format!("{e}")),
+            };
+        }
     }
+    answer::not_found(id)
 }
 
 fn ready(n: &Nest) -> Answer {
diff --git a/src/analytics.rs b/src/analytics.rs
index 07d72ae0..b993fcc9 100644
--- a/src/analytics.rs
+++ b/src/analytics.rs
@@ -2788,24 +2788,24 @@ fn read_sealed(
     mut guard: Option<QueryGuard>,
 ) -> Result<Option<Value>> {
     let manifest = crate::seal::load_manifest(dir)?;
-    let Some(probe) = nuthatch_core::bind::sealed_probe(
+    let probes = nuthatch_core::bind::sealed_probe(
         manifest.tables.keys().map(String::as_str),
         block,
         log_index,
-    ) else {
-        return Ok(None);
-    };
-    let started = Instant::now();
-    let found = sealed_rows(dir, &probe, guard)?;
-    // The second read spends what the probe left of the one deadline.
-    if let Some(g) = guard.as_mut() {
-        g.timeout = g.timeout.saturating_sub(started.elapsed());
-    }
-    let Some(table) = found.first().and_then(|r| r["t"].as_str()) else {
-        return Ok(None);
-    };
-    let sql = nuthatch_core::bind::sealed_row(table, block, log_index);
-    Ok(sealed_rows(dir, &sql, guard)?.into_iter().next())
+    );
+    for probe in probes {
+        let started = Instant::now();
+        let found = sealed_rows(dir, &probe, guard)?;
+        // Every read spends what the earlier ones left of the one deadline.
+        if let Some(g) = guard.as_mut() {
+            g.timeout = g.timeout.saturating_sub(started.elapsed());
+        }
+        if let Some(table) = found.first().and_then(|r| r["t"].as_str()) {
+            let sql = nuthatch_core::bind::sealed_row(table, block, log_index);
+            return Ok(sealed_rows(dir, &sql, guard)?.into_iter().next());
+        }
+    }
+    Ok(None)
 }
 
 fn sealed_rows(dir: &Path, sql: &str, guard: Option<QueryGuard>) -> Result<Vec<Value>> {
diff --git a/src/serve.rs b/src/serve.rs
index f218375f..d60f3fa7 100644
--- a/src/serve.rs
+++ b/src/serve.rs
@@ -7076,24 +7076,35 @@ async fn row_bracket(
         })
         .map(|t| format!("SELECT block_number, block_timestamp FROM \"{}\"", t.table))
         .collect();
-    if stamped.is_empty() {
-        return Ok((None, None));
-    }
-    let all = stamped.join(" UNION ALL ");
+    // A nest may hold more tables than one statement can union.
+    let batches = stamped.chunks(nuthatch_core::bind::MAX_UNION_ARMS);
+    // The batches read at different moments, so hold them all to what was indexed before the first:
+    // a row arriving between two of them could otherwise move `after` past a `before` already read.
+    let last = s.store.get_meta("last_block").ok().flatten();
+    let bound = match last.and_then(|v| v.parse::<u64>().ok()) {
+        Some(last) if batches.len() > 1 => format!(" WHERE block_number <= {last}"),
+        _ => String::new(),
+    };
     // One aggregate pass, not two sorted ones: 97 ms against 3.1 s over EURC's 7,943 segments.
     let before = format!("CASE WHEN block_timestamp <= {time} THEN block_number END");
     let after = format!("CASE WHEN block_timestamp > {time} THEN block_number END");
-    let sql = format!(
-        "SELECT max({before}) AS b, arg_max(block_timestamp, {before}) AS bt, \
-         min({after}) AS nb, arg_min(block_timestamp, {after}) AS nbt FROM ({all})"
-    );
-    let row = bracket_row(s, sql).await?;
     let int = |v: &Value| {
         v.as_u64()
             .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
     };
-    let pair = |b: &str, t: &str| Some((int(&row[b])?, int(&row[t])?));
-    Ok((pair("b", "bt"), pair("nb", "nbt")))
+    let (mut newest, mut oldest): (Option<Stamped>, Option<Stamped>) = (None, None);
+    for arms in batches {
+        let all = arms.join(" UNION ALL ");
+        let sql = format!(
+            "SELECT max({before}) AS b, arg_max(block_timestamp, {before}) AS bt, \
+             min({after}) AS nb, arg_min(block_timestamp, {after}) AS nbt FROM ({all}){bound}"
+        );
+        let row = bracket_row(s, sql).await?;
+        let pair = |b: &str, t: &str| Some((int(&row[b])?, int(&row[t])?));
+        newest = newest.max(pair("b", "bt"));
+        oldest = oldest.into_iter().chain(pair("nb", "nbt")).min();
+    }
+    Ok((newest, oldest))
 }
 
 async fn bracket_row(s: &AppState, sql: String) -> std::result::Result<Value, String> {
@@ -10714,6 +10725,99 @@ mod tests {
         assert_eq!(placed(state, ts(5)).await, (None, 10, false, true));
     }
 
+    /// A nest of `n` event tables `t000..`, table `i` holding one sealed row at block `1000 - i`, so
+    /// the rows either side of a time sit in different tables.
+    fn many_tables(dir: &std::path::Path, n: u64) -> AppState {
+        crate::seal::test_set_table_floor(dir, 0);
+        let name = |i: u64| format!("t{i:03}");
+        let rows: Vec<String> = (0..n)
+            .rev()
+            .map(|i| {
+                json!({"table":name(i),"block_number":1000 - i,"log_index":0,
+                       "block_timestamp":1000 - i,"v":"x"})
+                .to_string()
+            })
+            .collect();
+        crate::seal::seal_range(dir, &rows, 1, 1000).unwrap();
+        let mut state = test_state(dir, 1);
+        state.store.set_meta("sealed_through", "1000").unwrap();
+        state.store.set_meta("last_block", "1000").unwrap();
+        state.tables = Arc::new(
+            (0..n)
+                .map(|i| crate::registry::TableSchema {
+                    table: name(i),
+                    alias: name(i),
+                    kind: crate::registry::TableKind::Event,
+                    function: String::new(),
+                    selector: String::new(),
+                    event: "T".into(),
+                    topic0: "0x".into(),
+                    columns: crate::registry::implicit_columns(true),
+                })
+                .collect(),
+        );
+        state
+    }
+
+    /// A time is placed, and a sealed row found by id, on a nest with more tables than one statement
+    /// may union. 67 is nuthatch-org/polymarket-nest.
+    #[tokio::test]
+    async fn a_nest_of_many_tables_places_a_time_and_finds_a_sealed_row() {
+        for n in [67u64, 130] {
+            let tmp = tempfile::tempdir().unwrap();
+            let state = many_tables(tmp.path(), n);
+            // The row at this block is in `t064` and the next one in `t063`.
+            let time = 1000 - 64;
+
+            let (status, body) = get_json(state.clone(), &format!("/at?time={time}")).await;
+            assert_eq!(status, StatusCode::OK, "{n}: {body}");
+            assert_eq!(body["block"], time, "{n}: {body}");
+            assert_eq!(body["next_block"], time + 1, "{n}: {body}");
+
+            for (table, held) in [("t064", 1), ("t063", 0)] {
+                let uri =
+                    format!("/sql?q=SELECT%20count(*)%20AS%20n%20FROM%20{table}&at_time={time}");
+                let (status, body) = get_json(state.clone(), &uri).await;
+                assert_eq!(status, StatusCode::OK, "{n}: {body}");
+                assert_eq!(body["rows"][0]["n"], held, "{n} {table}: {body}");
+            }
+
+            // The first and last tables: whichever statement holds them.
+            for i in [0, n - 1] {
+                let uri = format!("/entity/{:012}-000000", 1000 - i);
+                let (status, body) = get_json(state.clone(), &uri).await;
+                assert_eq!(status, StatusCode::OK, "{n} t{i:03}: {body}");
+            }
+
+            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
+            let url = format!("http://{}/mcp", l.local_addr().unwrap());
+            tokio::spawn(async move { axum::serve(l, router(SharedNest::new(state))).await });
+            let client = reqwest::Client::new();
+            for (tool, arguments) in [
+                ("at", json!({ "time": time })),
+                (
+                    "sql",
+                    json!({ "query": "SELECT count(*) AS n FROM t064", "at_time": time }),
+                ),
+            ] {
+                let call = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call",
+                                  "params": {"name": tool, "arguments": arguments}});
+                let body = client
+                    .post(&url)
+                    .header("accept", "application/json, text/event-stream")
+                    .json(&call)
+                    .send()
+                    .await
+                    .unwrap()
+                    .text()
+                    .await
+                    .unwrap();
+                let out: Value = serde_json::from_str(&body).unwrap();
+                assert_eq!(out["result"]["isError"], false, "{n} {tool}: {out}");
+            }
+        }
+    }
+
     /// #2984: `/mcp` over a real socket speaks Streamable HTTP with the stdio server's tools, minus
     /// the authoring ones, answers `sql` from the nest under `/sql`'s confinement, and refuses a page
     /// from another origin.
````

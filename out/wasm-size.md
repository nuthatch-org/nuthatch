# Wasm module size, 2026-12-24

**Result:** `wasm-opt --converge -O1` (was `-O1`) puts all five PRs under both budgets. No budget change.
Commit `bed91695` on `agent/q-20261224-054142-9ee`, from `origin/main` 1149795f.

## Before and after, brotli bytes

Each PR is merged onto origin/main and built locally. "CI est." adds the local-to-CI offset
(tab +2,939, plain +2,447), taken from the brief's #3414 figures against the same tree built here.
It is an estimate: CI statuses were not readable (`gh` has no login on this machine).
Budgets: tab 5,500,000, plain 5,540,000. Negative spare is over.

| tree | module | before, local | before, CI est. spare | after, local | after, CI est. spare |
|---|---|---|---|---|---|
| main | tab | 5,496,121 | 940 | 5,455,888 | 41,173 |
| main | plain | 5,536,740 | 813 | 5,504,866 | 32,687 |
| #3414 | tab | 5,496,121 | 940 | 5,455,888 | 41,173 |
| #3414 | plain | 5,536,740 | 813 | 5,504,866 | 32,687 |
| #3434 | tab | 5,493,920 | 3,141 | 5,457,714 | 39,347 |
| #3434 | plain | 5,538,374 | -821 | 5,503,742 | 33,811 |
| #3435 | tab | 5,494,712 | 2,349 | 5,457,443 | 39,618 |
| #3435 | plain | 5,537,727 | -174 | 5,507,375 | 30,178 |
| #3441 | tab | 5,491,818 | 5,243 | 5,460,787 | 36,274 |
| #3441 | plain | 5,541,920 | -4,367 | 5,509,294 | 28,259 |
| #3442 | tab | 5,491,948 | 5,113 | 5,456,501 | 40,560 |
| #3442 | plain | 5,538,647 | -1,094 | 5,508,918 | 28,635 |

PR heads: #3414 a9ebbd20, #3434 3e926fca, #3435 527701c1, #3441 d990c3c7, #3442 af61a0cc.
#3414 changes only `src/`, so its modules are main's. The five were not measured all merged together.

## Verified

- yatr: tab-module, tab-live, tab-entities, tab-answers, tab-budget, embed-node, plain, plain-module, fixture-rpc: 9 ok.
- `run-hosts.sh` with the browser lines removed (Node, wasmtime, mirror, package legs): exit 0.
- Not run: Chrome and Firefox legs (no Chrome here), `opfs-live`, `yatr run ci` (root crate only, not
  touched by this change; 13 GB free disk).
- Cost: wasm-opt goes from about 5 s to 22 s wall per module on this Mac.

## Other passes tried (brotli, on main)

`--converge -O1` was the best. Repeating `--duplicate-function-elimination` six times came within
1 KB. `--merge-similar-functions`, `--reorder-functions`, `--local-cse` and `--const-hoisting`
grew the brotli size.

## What fills the module

Unstripped plain module before wasm-opt, raw bytes (not brotli), name section excluded, 42.1 MB.
Measured on the last tree built (#3442). Grouping is by the first listed crate in each symbol, so it is rough.

| owner | raw bytes |
|---|---|
| generics and symbols with no listed crate (std, C zstd, brotli, zlib and others) | 12,227,704 |
| DataFusion (all `datafusion_*` crates listed below the top) | about 11.3 M |
| static data (.rodata) | 4,138,677 |
| Arrow (listed `arrow_*`) | about 4.0 M |
| sqlparser | 2,538,026 |
| parquet | 1,355,886 |
| dbsp | 1,354,886 |
| burrmill | 925,896 |

Codecs: zstd (C) 294,145; brotli encoder 278,362, decoder 37,578; zlib/flate2 64,389.

## Next lever, not tried

Parquet's `brotli` feature brings a 278 KB (raw) encoder. It is enabled through burrmill and
DataFusion, so dropping it is a burrmill change, and brotli-compressed Parquet would then be refused.
Brotli-compressed saving not measured.

## Patch

```diff
diff --git a/embed/build-tab.sh b/embed/build-tab.sh
index 49644ca1..78ef3231 100755
--- a/embed/build-tab.sh
+++ b/embed/build-tab.sh
@@ -1,6 +1,7 @@
 #!/usr/bin/env bash
 # RFC-0075 S6: the module a tab loads, as the gates run it. `tab` profile, names stripped, then
 # wasm-opt -O1: -Oz and -Os cut the raw bytes further and grow the brotli ones, which a page pays.
+# --converge repeats it until the module stops shrinking: each duplicate-function merge exposes more.
 # Usage: build-tab.sh <nodejs|web> <out-dir>
 set -euo pipefail
 cd "$(dirname "$0")"
@@ -8,7 +9,7 @@ cargo build --locked --profile tab --target wasm32-unknown-unknown
 wasm-bindgen --target "$1" --remove-name-section --remove-producers-section --out-dir "$2" \
   target/wasm32-unknown-unknown/tab/nuthatch_embed.wasm
 # rustc's default wasm32 features, which the module already uses.
-wasm-opt -O1 --enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext \
+wasm-opt --converge -O1 --enable-bulk-memory --enable-nontrapping-float-to-int --enable-sign-ext \
   --enable-mutable-globals --enable-reference-types --enable-multivalue \
   "$2/nuthatch_embed_bg.wasm" -o "$2/nuthatch_embed_bg.wasm"
 node size.mjs "$2/nuthatch_embed_bg.wasm"
diff --git a/embed/plain/build.sh b/embed/plain/build.sh
index 665d54c5..35395021 100755
--- a/embed/plain/build.sh
+++ b/embed/plain/build.sh
@@ -1,6 +1,6 @@
 #!/usr/bin/env bash
-# RFC-0077 S0: the plain module, built as the tab's is (`tab` profile, wasm-opt -O1) but with no
-# wasm-bindgen. RUSTFLAGS replaces `../.cargo/config.toml`'s rather than adding to them, because that
+# RFC-0077 S0: the plain module, built as the tab's is (`tab` profile, wasm-opt --converge -O1) but
+# with no wasm-bindgen. RUSTFLAGS replaces `../.cargo/config.toml`'s rather than adding to them, because that
 # file selects getrandom's `wasm_js` backend and this build selects `custom`.
 # Usage: build.sh <out.wasm> [cargo profile, default tab]
 set -euo pipefail
@@ -8,6 +8,6 @@ cd "$(dirname "$0")"
 profile=${2:-tab}
 export RUSTFLAGS='--cfg getrandom_backend="custom" -C link-arg=-zstack-size=8388608 -C link-arg=--max-memory=4294967296'
 cargo build --locked --profile "$profile" --target wasm32-unknown-unknown
-wasm-opt -O1 --strip-debug --strip-producers --enable-bulk-memory --enable-nontrapping-float-to-int \
+wasm-opt --converge -O1 --strip-debug --strip-producers --enable-bulk-memory --enable-nontrapping-float-to-int \
   --enable-sign-ext --enable-mutable-globals --enable-reference-types --enable-multivalue \
   "target/wasm32-unknown-unknown/$profile/nuthatch_embed_plain.wasm" -o "$1"
```

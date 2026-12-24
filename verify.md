# Verify a change

Run this end to end, from the repo root, before opening or updating a PR. It verifies a **code change**;
to accept a running deployment see [docs/verification.md](docs/verification.md).

**A skipped step is not a pass.** If a step cannot run (tool, disk, server, platform), write `NOT RUN`
and why in the PR body. A cached result (yatr restores unchanged tasks) is a pass; a filtered, edited
or `allow_failure` run is not.

## 1. Preconditions

```sh
rustc --version          # rustc 1.95.0 (rust-toolchain.toml)
yatr --version           # yatr 1.5.0 (CI's pin, YATR_VERSION in ci.yml)
cargo nextest --version  # exit 0
cargo deny --version     # exit 0
node --version           # exit 0
ps -p $$                 # exit 0: a test needs ps
df -h .                  # room for the build, see below
```

On macOS also run `ulimit -n 10240` in the same shell; at the default 256 many tests fail. If `rustc`
is not 1.95.0, put rustup's shims first on `PATH` (Homebrew's rustc ignores the pin).

`target/` directories grow to many GB, and the path crates have their own. If disk is short, run step
3's dependencies one at a time (`yatr run --agent <task>`, names in `yatr.toml` under `[tasks.ci]`),
delete the `target/` directories in your own worktree between them, then run step 3 for the final line.
`CARGO_INCREMENTAL=0`, as CI sets, makes them smaller.

## 2. What changed

```sh
git fetch origin main
git diff --name-only origin/main...HEAD
git status --short       # nothing uncommitted that the PR should carry
yatr check               # exit 0: yatr.toml is valid
```

## 3. The gate (always, including docs-only changes)

```sh
yatr run --agent ci
```

Expect exit 0 and no failed task. It covers: fmt, clippy with `-D warnings`, nextest and doctests,
`decode/`, the path crates listed under `[tasks.crates]` (not `core/` or `window/`), the `graph`,
`folds`, `counter`, `crash-points`, `flight` and `sync-server` features, cargo-deny, the npm launcher,
the showcase page and the task-table drift check.

On failure: read `.yatr/logs/<task>.log`, fix the cause, rerun that task with `yatr run --agent <task>`,
then rerun `ci`. Never weaken, skip or delete a test. If a failure also happens on `origin/main`, say so
and show it; it is still not a pass.

**On macOS** three tests fail on `main` as of 2026-12-24 (commit `1149795f`), so `ci` cannot exit 0
there: `an_indexer_an_earlier_server_left_running_is_adopted_and_stopped` and
`a_planted_pidfile_aims_nothing` (both read `/proc`), and
`a_callee_the_diff_names_arrives_and_a_hostile_token_is_rejected_before_grep`. Report them by name.
A failed `test` also stops `test-features` from running, so run its command yourself:

```sh
cargo nextest run --locked --no-fail-fast --features graph,counter,crash-points,flight,sync-server
```

Any other failure is yours until shown otherwise.

## 4. Targeted checks (required when step 2 lists these paths)

`ci` does **not** run these. Run each as `yatr run --agent <task>`; expect exit 0.

| Changed | Run |
|---|---|
| `embed/`, `core/`, `decode/`, `seal/`, `identity/`, `scaffold/` | `embed-lint`, `embed-native` |
| `core/`, `decode/`, `seal/`, `scaffold/` | `core` |
| `embed/plain/` | `plain`, `plain-module` |
| `decode/`, `seal/`, `identity/`, `scaffold/`, `timelapse/`, `core/` | `wasm-check`, `wasm-check-core` |
| Scaled backend, store trait | `clippy-postgres` |
| `deploy/hosted-nest/` | `nest-kit` (Linux only: its script needs GNU `sed`) |
| Version strings in docs, or a release | `version-check` |
| Decode, ABI handling | `fuzz-decode` |
| `/sql`, isolation, IPFS CAR or manifest parsing | `fuzz-sql`, `fuzz-sql-parsers` |
| Header chains, attach, engine input | `fuzz-embed` |

The wasm tasks need the targets (`rustup target add wasm32-unknown-unknown wasm32-wasip2`). Where the
system clang cannot build wasm (macOS), point them at LLVM first:

```sh
for t in wasm32_unknown_unknown wasm32_wasip2; do
  export CC_$t="$(brew --prefix llvm)/bin/clang" AR_$t="$(brew --prefix llvm)/bin/llvm-ar"
done
yatr run --agent wasm-check wasm-check-core
```

`window/` has no yatr task, so run it directly:

```sh
cargo clippy --all-targets --manifest-path window/Cargo.toml -- -D warnings
cargo test --manifest-path window/Cargo.toml
```

`plain` and `plain-module` need the wasm exports above, and `plain-module` needs `wasm-opt`.
`fuzz-decode` needs cargo-fuzz and nightly: `RUSTUP_TOOLCHAIN=nightly yatr run --agent fuzz-decode`.
The other fuzz tasks use the pinned toolchain. Do not use `fuzz-smoke`: it is `allow_failure`, so it
passes whatever happens.
The fuzz builds may rewrite a stale lockfile (`fuzz/sql/Cargo.lock`): check `git status` afterwards and do
not commit that as part of your change.

Left to CI, because they need Linux, a service or a browser: scaled-mode parity (Postgres, S3, Trino),
the head-count-deleted leg, the Flight client, the compose fleet, failover, RSS and latency budgets,
the perf gate, and the tab and browser suites. A plain PR skips the slow tier, so add the `full-ci` label when the change touches ingestion, storage, serving or
memory use, and do not report those as verified until the run is green.

## 5. PR body

Paste, under "Verification": the `yatr run --agent ci` output, the output of each targeted task, the
commit it ran at (`git rev-parse --short HEAD`), the machine's OS, and every `NOT RUN` with its reason.
Also: summary and risks.

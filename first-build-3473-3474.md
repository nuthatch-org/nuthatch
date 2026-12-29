# First build: #3473 and #3474

Status: blocked, neither revision has a passing build or runtime verdict.

## #3473: 9d24ccb0

Created local branch `agent/local-check-3473` at the requested revision. `cargo fmt`
completed successfully and its seal-worker formatting changes are committed there.

`cargo bloodrust worktree status` reported `shared=false`, no sccache, and zero
local target bytes. The promised `.cargo/config.toml` was absent.

The first build, using the reported shared target directory, failed:

```text
error: profile `release-dev` is not defined
```

Supplying `--config 'profile.release-dev.inherits="release"'` explicitly failed:

```text
error: Operation not permitted (os error 1) at path "/Users/pepe/.cache/bloodrust-worktree-target/c4ab06d2b59b386fuAfFg3"
```

Stopped at that permission error as required by the worker rules. No alternate
cache, private target directory, or permission escalation was attempted.

Clippy, tests, and yatr CI were not run. The held-first-seal/queued-second-seal
write-failure and panic scenarios were not implemented or executed; submit/finish
timeout behaviour and checkpoint durability remain unverified.

Source inspection also found apparent compilation errors in `src/indexer/seal_worker.rs`:
`start` creates an unbounded channel whose Sender is passed to a worker expecting
SyncSender; `submit` declares an Option return but returns the Vec from `reap`.
These are inspection findings, not compiler diagnostics.

## #3474: 2e300e6a

Confirmed that the revision exists locally. No separate validation branch or
format/build/clippy/test run was completed before the permission stop.

## Required unblock

Provision the promised release-dev configuration and a writable shared build cache
inside the worker's permitted filesystem, then rerun both revisions and the #3473
failure scenarios. Nothing was pushed and no PR was opened.

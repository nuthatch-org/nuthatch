# README quickstart paste test (#3393)

`cargo test --test it readme_quickstart -- --nocapture`

Runs the README block from after `export PATH` up to and including `init` with `sh` (not zsh), no `set -e`,
in a disposable HOME holding sentinel `sentinel`, `AGENTS.md` and `.gitignore`. Added to the `init` line:
a local ABI, a dead `--rpc` and `--start-block 100`. The installer, `dev` and `sql` are not run.
The config is edited by hand between pastes. Both a fresh-terminal and a same-terminal second paste are checked.

## Run 1: README before the patch (fails)

The test stops at the first failing case (fresh terminal), so the same-terminal case was not reached.

```text
running 1 test
--- same_terminal=false, first paste
  · could not verify chain id of http://127.0.0.1:1 at startup (transport error: error sending request) - leaving it in the pool
→ using local ABI /var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpS1rgL0/erc20.json for 0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2
  · alias weth
  ✓ start block 100 (--start-block)
✓ scaffolded nest 'weth-nest' (1 contract(s), 1 table(s)) in .
    nuthatch.toml              config
    abis/                      resolved ABIs
    schema.json                decoded tables + columns
    semantic.toml              what the data means (edit freely)
    views/                     authored SQL derivations (a commented starter to uncomment)
    llms.txt                   how an AI agent queries this index
    AGENTS.md                  how a coding agent runs, queries and wires up this nest
    .claude/skills/nuthatch/   Claude Code skill (offline, no phone-home)

next:  nuthatch dev --detach --wait-rows --backfill 300
       (the last 300 blocks, on the bundled public RPCs. The history length could not be read; a full backfill needs your own RPC: nuthatch dev --detach --wait-rows --rpc=<url>, or rpc_urls in nuthatch.toml)
       (eta: seconds to a minute on a healthy RPC; if the first row has not landed after 300s, `--wait-rows` exits 11 and the nest keeps running)
       (--wait-rows waits up to 300s for the first row, then exits 11 with the nest still running)
       nuthatch mcp   (expose this index to a coding agent over MCP)
help:  https://discord.gg/p9Xc45txWa   (stuck, or something missing? say so here)
nuthatch has no idea how many people use it. `nuthatch count on` lets it count you, with no identifier; `nuthatch count payload` shows what is sent.
(feedback link trimmed)
/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI/weth-nest

--- same_terminal=false, second paste
mkdir: weth-nest: File exists
warning: the current directory is your home directory ($HOME). Writing nest files here. Use --dir <new-dir> to keep them in a separate directory.
  · could not verify chain id of http://127.0.0.1:1 at startup (transport error: error sending request) - leaving it in the pool
→ using local ABI /var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpS1rgL0/erc20.json for 0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2
  · alias weth
  ✓ start block 100 (--start-block)
✓ scaffolded nest '.tmpukPvdI' (1 contract(s), 1 table(s)) in .
    nuthatch.toml              config
    abis/                      resolved ABIs
    schema.json                decoded tables + columns
    semantic.toml              what the data means (edit freely)
    views/                     authored SQL derivations (a commented starter to uncomment)
    llms.txt                   how an AI agent queries this index
    AGENTS.md                  how a coding agent runs, queries and wires up this nest
    .claude/skills/nuthatch/   Claude Code skill (offline, no phone-home)
note:  appended a nuthatch section to /private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI/AGENTS.md (between `nuthatch:begin` and `nuthatch:end`; re-running refreshes it)
note:  appended a nuthatch section to /private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI/.gitignore (between `nuthatch:begin` and `nuthatch:end`; re-running refreshes it)

next:  nuthatch dev --detach --wait-rows --backfill 300
       (the last 300 blocks, on the bundled public RPCs. The history length could not be read; a full backfill needs your own RPC: nuthatch dev --detach --wait-rows --rpc=<url>, or rpc_urls in nuthatch.toml)
       (eta: seconds to a minute on a healthy RPC; if the first row has not landed after 300s, `--wait-rows` exits 11 and the nest keeps running)
       (--wait-rows waits up to 300s for the first row, then exits 11 with the nest still running)
       nuthatch mcp   (expose this index to a coding agent over MCP)
help:  https://discord.gg/p9Xc45txWa   (stuck, or something missing? say so here)
nuthatch has no idea how many people use it. `nuthatch count on` lets it count you, with no identifier; `nuthatch count payload` shows what is sent.
(feedback link trimmed)
/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI


thread 'readme_quickstart::pasting_the_quickstart_twice_keeps_to_its_own_directory' (38936780) panicked at tests/readme_quickstart.rs:115:9:
assertion `left == right` failed: the second paste changed something (same_terminal=false):
mkdir: weth-nest: File exists
warning: the current directory is your home directory ($HOME). Writing nest files here. Use --dir <new-dir> to keep them in a separate directory.
  · could not verify chain id of http://127.0.0.1:1 at startup (transport error: error sending request) - leaving it in the pool
→ using local ABI /var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpS1rgL0/erc20.json for 0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2
  · alias weth
  ✓ start block 100 (--start-block)
✓ scaffolded nest '.tmpukPvdI' (1 contract(s), 1 table(s)) in .
    nuthatch.toml              config
    abis/                      resolved ABIs
    schema.json                decoded tables + columns
    semantic.toml              what the data means (edit freely)
    views/                     authored SQL derivations (a commented starter to uncomment)
    llms.txt                   how an AI agent queries this index
    AGENTS.md                  how a coding agent runs, queries and wires up this nest
    .claude/skills/nuthatch/   Claude Code skill (offline, no phone-home)
note:  appended a nuthatch section to /private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI/AGENTS.md (between `nuthatch:begin` and `nuthatch:end`; re-running refreshes it)
note:  appended a nuthatch section to /private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI/.gitignore (between `nuthatch:begin` and `nuthatch:end`; re-running refreshes it)

next:  nuthatch dev --detach --wait-rows --backfill 300
       (the last 300 blocks, on the bundled public RPCs. The history length could not be read; a full backfill needs your own RPC: nuthatch dev --detach --wait-rows --rpc=<url>, or rpc_urls in nuthatch.toml)
       (eta: seconds to a minute on a healthy RPC; if the first row has not landed after 300s, `--wait-rows` exits 11 and the nest keeps running)
       (--wait-rows waits up to 300s for the first row, then exits 11 with the nest still running)
       nuthatch mcp   (expose this index to a coding agent over MCP)
help:  https://discord.gg/p9Xc45txWa   (stuck, or something missing? say so here)
nuthatch has no idea how many people use it. `nuthatch count on` lets it count you, with no identifier; `nuthatch count payload` shows what is sent.
(feedback link trimmed)
/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI

  left: {"/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI/.claude": None, "/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI/.claude/skills": None, "/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000g
 right: {"/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI/.gitignore": Some([109, 105, 110, 101, 10]), "/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpukPvdI/AGENTS.md": Some([109, 105, 110, 101, 10]), "/pr
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
test readme_quickstart::pasting_the_quickstart_twice_keeps_to_its_own_directory ... FAILED

failures:

failures:
    readme_quickstart::pasting_the_quickstart_twice_keeps_to_its_own_directory

test result: FAILED. 0 passed; 1 failed; 0 ignored; 0 measured; 858 filtered out; finished in 9.11s
```

## Run 2: README after the patch (passes)

```text
running 1 test
--- same_terminal=false, first paste
  · could not verify chain id of http://127.0.0.1:1 at startup (transport error: error sending request) - leaving it in the pool
→ using local ABI /var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmp8bw1Mt/erc20.json for 0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2
  · alias weth
  ✓ start block 100 (--start-block)
✓ scaffolded nest 'nest' (1 contract(s), 1 table(s)) in weth-nest
    nuthatch.toml              config
    abis/                      resolved ABIs
    schema.json                decoded tables + columns
    semantic.toml              what the data means (edit freely)
    views/                     authored SQL derivations (a commented starter to uncomment)
    llms.txt                   how an AI agent queries this index
    AGENTS.md                  how a coding agent runs, queries and wires up this nest
    .claude/skills/nuthatch/   Claude Code skill (offline, no phone-home)

next:  nuthatch dev --dir weth-nest --detach --wait-rows --backfill 300
       (the last 300 blocks, on the bundled public RPCs. The history length could not be read; a full backfill needs your own RPC: nuthatch dev --dir weth-nest --detach --wait-rows --rpc=<url>, or rpc_urls in nuthatch.toml)
       (eta: seconds to a minute on a healthy RPC; if the first row has not landed after 300s, `--wait-rows` exits 11 and the nest keeps running)
       (--wait-rows waits up to 300s for the first row, then exits 11 with the nest still running)
       nuthatch mcp   (expose this index to a coding agent over MCP)
help:  https://discord.gg/p9Xc45txWa   (stuck, or something missing? say so here)
nuthatch has no idea how many people use it. `nuthatch count on` lets it count you, with no identifier; `nuthatch count payload` shows what is sent.
(feedback link trimmed)
/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpPB71RH

--- same_terminal=false, second paste
(feedback link trimmed)
Error: 'weth-nest' already holds a nest (nuthatch.toml), and init would overwrite it. To index another contract in it run `nuthatch add <address> --dir weth-nest`; to start a new nest pass `--dir <new-dir>`.
/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmpPB71RH

--- same_terminal=true, first paste
  · could not verify chain id of http://127.0.0.1:1 at startup (transport error: error sending request) - leaving it in the pool
→ using local ABI /var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmp8bw1Mt/erc20.json for 0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2
  · alias weth
  ✓ start block 100 (--start-block)
✓ scaffolded nest 'nest' (1 contract(s), 1 table(s)) in weth-nest
    nuthatch.toml              config
    abis/                      resolved ABIs
    schema.json                decoded tables + columns
    semantic.toml              what the data means (edit freely)
    views/                     authored SQL derivations (a commented starter to uncomment)
    llms.txt                   how an AI agent queries this index
    AGENTS.md                  how a coding agent runs, queries and wires up this nest
    .claude/skills/nuthatch/   Claude Code skill (offline, no phone-home)

next:  nuthatch dev --dir weth-nest --detach --wait-rows --backfill 300
       (the last 300 blocks, on the bundled public RPCs. The history length could not be read; a full backfill needs your own RPC: nuthatch dev --dir weth-nest --detach --wait-rows --rpc=<url>, or rpc_urls in nuthatch.toml)
       (eta: seconds to a minute on a healthy RPC; if the first row has not landed after 300s, `--wait-rows` exits 11 and the nest keeps running)
       (--wait-rows waits up to 300s for the first row, then exits 11 with the nest still running)
       nuthatch mcp   (expose this index to a coding agent over MCP)
help:  https://discord.gg/p9Xc45txWa   (stuck, or something missing? say so here)
nuthatch has no idea how many people use it. `nuthatch count on` lets it count you, with no identifier; `nuthatch count payload` shows what is sent.
(feedback link trimmed)
/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmp1vauWW

--- same_terminal=true, second paste
(feedback link trimmed)
Error: 'weth-nest' already holds a nest (nuthatch.toml), and init would overwrite it. To index another contract in it run `nuthatch add <address> --dir weth-nest`; to start a new nest pass `--dir <new-dir>`.
/private/var/folders/96/40q9lqbn3471q5sc8rwxg3pc0000gn/T/.tmp1vauWW

test readme_quickstart::pasting_the_quickstart_twice_keeps_to_its_own_directory ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 858 filtered out; finished in 9.53s
```

## `yatr run --agent ci`

3699 passed, 3 failed, 22 skipped; every other task ok. The three also fail with the change stashed:
`mcp::authoring::tests::an_indexer_an_earlier_server_left_running_is_adopted_and_stopped`,
`mcp::authoring::tests::a_planted_pidfile_aims_nothing`,
`pr_review_harness::a_callee_the_diff_names_arrives_and_a_hostile_token_is_rejected_before_grep`.

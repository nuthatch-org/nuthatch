# REVIEW.md

This file is the review guide for our coding workers and human reviewers: what to flag, at what severity, and what to skip. Claude's managed Code Review and Approvals are not installed (the owner's plan is Max, not Team or Enterprise), so nothing here is enforced by a GitHub check. The local `/code-review` command does not read this file; it reads `CLAUDE.md`. Put rules you want in both places in `CLAUDE.md`.

## What matters most here
Flag these as Important:
- **Footprint.** The budget is 2 GB RAM per active-chain cursor, gated in CI. A change that adds an unbounded cache, buffers a whole segment, or holds per-row state in memory breaks it.
- **Phone-home.** The binary makes no network call about the operator that the operator did not turn on. Any new outbound call, telemetry, or required token is a finding.
- **Determinism.** Decode, reorg handling and anything feeding stored state must be deterministic and re-executable. Wall-clock time, randomness, map iteration order, or LLM output in that path is a finding.
- **Sealed segments are immutable and only the ingestion thread writes them.** Anything that mutates a sealed segment or adds a second writer is wrong by design.
- **Reorgs touch only the hot store of the affected chain's cursor.** One cursor is single-chain, single-writer.
- **Licence.** The core is `MIT OR Apache-2.0`. No GPL/AGPL/BSL dependencies or copied code. `deny.toml` is the gate; flag anything that works around it.
- **RPC providers.** Only GraphOps or Alchemy. The approved exceptions are GME Chain (12821) and UnyKorn Record Chain (37332). Flag any other hard-coded provider.
- **Secrets.** Never printed, logged, or committed (DEEPSEEK_API_KEY, ANTHROPIC_API_KEY, GRAPHOPS_TOKEN, ALCHEMY_API_KEY, GH tokens). Tests use obviously fake values.
- **Security wording.** Flag any security advisory id (GHSA) in a commit message, PR text, doc or issue. Exploitable findings go to a private advisory; public hardening items use neutral wording.
- **Docs that run.** Every `nuthatch` command in the docs is checked by `tests/doc_command_check.rs`. A doc change that adds a command the binary does not have is a finding.
- **Workflows.** Actions stay pinned to commit SHAs. `dtolnay/rust-toolchain` is raised by hand, never by an automated bump.

## Calibration
- Missing tests for a behaviour change in `core/`, `decode/`, `count/`, `seal/` or `src/`: Important.
- Style, naming and comment wording: Nit, and at most 3 nits per review.
- Do not comment on `Cargo.lock`, `docs/releases/**`, `docs/bench/**` or `docs/leads/**` contents.

## Skip
Generated files, lockfiles, benchmark output and release notes.

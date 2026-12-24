# Nuthatch - CLAUDE.md

Nuthatch is a self-hosted-first, AI-native blockchain indexer: one Rust binary, one command, a live
indexed API, no mandatory third-party data dependency. "Be your own indexer."

Read this before any task. If a task conflicts with a non-negotiable, stop and flag it.

- [docs/PRODUCT.md](docs/PRODUCT.md): what to build, for whom, and what to refuse.
- [docs/DESIGN.md](docs/DESIGN.md): how it is put together and where a change belongs.
- [docs/SECURITY.md](docs/SECURITY.md): trust boundaries and the calls that follow from them.
- [verify.md](verify.md): **run it end to end before opening or updating a PR.**
- [REVIEW.md](REVIEW.md): what a reviewer flags, including the approved RPC providers.

## Non-negotiables

1. **Single static binary.** Embedded mode runs with zero external services: no Postgres, Docker or
   IPFS. `curl | sh`, `nuthatch init 0xAddr --chain mainnet`, `nuthatch dev`, live API, in under
   2 minutes to the first indexed query.
2. **≤2 GB RAM per active-chain cursor** (tip-following plus serving, embedded), shared by the nests
   on that cursor; a multichain runtime totals the sum of its cursors (RFC-0021). CI enforces it. If a
   design threatens it, surface the tradeoff before implementing. An operator may raise one cursor's
   `max_rss_mb` by choice; the default stays 2048 and nothing in nuthatch may require more.
3. **No phone-home.** No network call about the operator that they did not turn on; no telemetry by
   default; no mandatory API token or gated data service. The one exception is the RFC-0054 head
   count: off until a person answers yes, no identifier, and removable without a self-hoster losing
   anything. AI features use local models (Ollama) or a BYO key, and each has a documented offline
   fallback or is marked unavailable offline.
4. **Determinism in the core.** Decode, reorg handling, entity derivation and anything feeding stored
   state is deterministic and re-executable. LLM output never sits in the runtime data path.
5. **`MIT OR Apache-2.0`** core. No GPL/AGPL dependency, vendoring or port (SQD's worker-rs included:
   ideas only), no Materialize (BSL), no Envio/HyperSync. `deny.toml` enforces licences in CI.

## Architecture invariants

Full text: [docs/agent-brief/architecture.md](docs/agent-brief/architecture.md).

- Analytical SQL runs on **Burrmill** (DataFusion), reading sealed segments read-only. Never DuckDB:
  it is not linked, and appears only as an outside
  oracle in test and benchmark scripts.
- Only the ingestion thread writes segments. Never design around concurrent segment writers.
- Segments are sealed strictly past finality, append-only and immutable; reorgs touch only the hot
  store of the affected chain's cursor. If a change requires mutating sealed segments, the design is
  wrong.
- One cursor is one chain, one writer, one failure boundary. Never two chains behind one cursor.
  Storage, reorg and blast radius are isolated per nest and per cursor.
- A nest's data is keyed by its NID (content address), a mount by (tenant, NID). A tenant is an opaque
  string that never touches the data layer; one NID is never indexed twice.
- Storage backends (redb, Postgres) sit behind a trait: no `#[cfg]` forks of business logic.
- Derivation is the built-in DBSP relations (`balances`, `exposure`, `velocity`), `views/*.sql`
  (query time, over hot ∪ sealed. Not incremental) and `entities.toml` incremental entities
  ([RFC-0041](docs/rfcs/0041-authored-incremental-entities.md), shipped 2026-08-28).
- The WASM transform layer is removed. Do not rebuild it or write WASM components; reopening is
  Chief's call. A nest declaring `[screening]` is refused at load. Optional integrations warn and skip
  when unconfigured.

## Correctness rules

Full text, including macOS test-suite setup:
[docs/agent-brief/correctness.md](docs/agent-brief/correctness.md).

- Decode is topic0-keyed, contract ABI first with a generic fallback; ABIs come from Sourcify, then
  Etherscan-class APIs, and are cached. Never retroactively re-decode history; version decodings.
- Golden or deterministic-simulation tests for every handler and view; property tests for reorgs.
- CI fails on a regression in single-nest RSS, dense multi-nest RSS, entity point-read p50 or tip
  lag's after-seen p50. Backfill events/sec and total tip lag are tracked, not gated.

## Decisions that bind every change

The record of accepted and parked RFCs, and of Chief's decisions (the record RFC-0044 §8 asks for), is
[docs/agent-brief/build-order-status.md](docs/agent-brief/build-order-status.md). Read it before
touching anything an RFC, a feature flag or a "parked" label might govern. New binary capability is
Chief's decision, recorded there, and an acceptance is scoped to its evidence.

- **RFC-0046 §1 deletion test (build gate):** delete every payment feature and a self-hoster loses
  nothing; enable one and the binary still runs, unpriced, for anyone who did not. No price that cannot
  be turned off, no settlement path required to start, no key we hold.
- **Never call the Graph compatibility surface (RFC-0053) a drop-in replacement.** It is a partial read
  surface with named refusals; it never runs AssemblyScript and is not a second indexer.
- **RFC-0059 (folds) and RFC-0060 (Network Subgraph endpoint)** are parked, behind off-by-default
  features (`folds`, `graph`). A default build's CLI help, `init` config, on-disk layout and behaviour
  are as if neither had been written.

## Out of scope: do not build, do not suggest

Read [docs/agent-brief/out-of-scope.md](docs/agent-brief/out-of-scope.md) before proposing a feature.

- Hosted SaaS in this tree: billing, metering, accounts, authentication, API keys, identity. We may
  offer to run the stock binary for people; nothing here is built for that, and there is no hosted
  platform. In scope: runtime multi-nest tenancy, self-hosted scaled mode (RFC-0022), and the shared
  runtime's per-tenant-label caps, query isolation and per-request cost report (RFC-0073).
- Token, staking or decentralised-network features.
- Non-EVM chains: each named user request for a named chain is Chief's decision.
- TEE attestation, zk proofs.
- Kubernetes, Helm, or any deployment story beyond binary plus compose.

## Tasks

Build, test and lint are [yatr](https://github.com/cargopete/yatr) tasks in `yatr.toml`; run them
through yatr. The generated table and usage are in
[docs/agent-brief/tasks.md](docs/agent-brief/tasks.md); never hand-edit the table. After changing
`yatr.toml`: `yatr check`, then `yatr agents --write docs/agent-brief/tasks.md`.

## Agent worker rules (cloud and headless sessions)

- One task, one branch `agent/<id>`, one PR. Never push to `main`, never merge.
- The brief is the scope.
- Run [verify.md](verify.md) end to end before opening or updating the PR. CI is the merge gate.
- Never weaken, skip or delete a test to get green.
- PR body: summary, risks, and the `verify.md` output.
- Stop and say so in the PR if the change needs a public API or schema change, `unsafe`, a new
  dependency, or more than about 400 changed lines.
- `.claude/hooks/wake.sh` notifies the orchestrator when you stop. Leave it alone.

## Lessons

Notes from finished jobs, one line each, oldest first. Agents add one line at the end of a job and never repeat an existing line. At most 15 lines: when full, merge or replace the oldest. Format: `- YYYY-MM-DD: what went wrong, what was corrected, or what was faster.`
- 2026-12-10: a floor test stayed green with one of three call sites reverted; revert each site alone, and give co-tenants different floors.
- 2026-12-10: a new meta key a node records at start also needs writing in `embed/plain`; `yatr plain-module` plus the `hosts/node/mirror.mjs --follow` leg shows it without browsers.
- 2026-12-22: one `curl` probe blamed `eth_getCode` for `init`'s 20 s hang; logging the failing method over 8 real runs showed three methods and widened the fix.
- 2026-12-23: a fix marked `Refs` leaves its issue open; `git log --grep`/`-S` first showed the npx mechanism already existed and only stragglers remained (#3392).
- 2026-12-24: `fuzz-smoke` sets `allow_failure`, so it cannot fail; `verify.md` uses `fuzz-decode`, the task CI runs.

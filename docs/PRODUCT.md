# Product

How to make a product call here. The binding rules are in [CLAUDE.md](../CLAUDE.md); this is the taste
behind them.

## What it is

A self-hosted-first, AI-native EVM indexer: give it a contract address and get a local SQL database
and API. "Be your own indexer." The core promise is "your contract to SQL"; everything else stays out
of that path.

## Who it is for

- Someone with a contract and a question, who wants rows without writing a subgraph, running a
  database or signing up for anything.
- Their coding agent, through [AGENTS.md](../AGENTS.md), the built-in MCP server and the `llms.txt`
  and skills that `init` scaffolds.
- Operators who run it for themselves or others, up to many nests in one runtime or a self-hosted
  fleet. GraphOps is a design partner, with no private features and no roadmap veto
  ([GOVERNANCE.md](../GOVERNANCE.md)).

## The priority

Getting the first real users. In practice:

- The stranger's first run matters most. Run it the way they would: bundled public RPCs, no extra
  flags, empty directory. The [2027 direction](roadmap-2027.md) records a broken first run that nobody
  noticed because our own nests passed explicit flags.
- Budget: under 2 minutes from install to first indexed query.
- Fix what a user hits before adding what nobody has asked for.
- A refusal should name what was refused and what to do next.

## Calls

- **Default to zero configuration.** No key, no database, no prompt when stdin is not a terminal.
- **Optional means removable.** An integration that is not configured warns and is skipped.
- **Claims are measured.** State the version, date, machine and method, or do not publish the number.
  Say where nuthatch loses or has not been verified, as [verification.md](verification.md) does.
- **Partial is called partial.** The Graph compatibility surface is never a "drop-in replacement"
  ([what it is](graph-compatibility-what-it-is.md)).
- **Commands in docs must run.** `tests/doc_command_check.rs` checks them against the binary.
- **AI helps at the edges.** It queries, scaffolds and writes tests; it never produces stored state,
  and each AI feature has an offline fallback or says it is unavailable offline.
- **Stability is a promise.** On 5.x, working config keeps working
  ([stability contract](operators.md#stability-contract)).

## What it is not

Not a hosted platform or SaaS: no accounts, billing or API keys in this tree. We may run the stock
binary for someone who asks. No token. No non-EVM chain without a named request and Chief's decision.
The full list: [out-of-scope.md](agent-brief/out-of-scope.md).

## Saying yes to something new

New binary capability is Chief's decision, recorded in the
[status log](agent-brief/build-order-status.md). Before proposing it, check the
[RFC index](rfcs/README.md), [frozen items](frozen-for-2027.md) and [parked closures](parked-closed.md),
so a settled question is not reopened by accident. Live work is in GitHub Issues
([backlog guide](backlog.md)).

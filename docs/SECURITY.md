# Security, for people changing the code

The public policy (reporting, scope, supported versions) is the root [SECURITY.md](../SECURITY.md).
This page is how to make a security call while working.

## Read first

- [security/shared-runtime.md](security/shared-runtime.md): threat model for hostile tenants, what
  holds each path, what is not defended.
- [security-audit-2026-07-31.md](security-audit-2026-07-31.md): pre-1.0 findings on `/sql`, `init --from`
  and bundles. A dated record, not current behaviour.
- [operators.md](operators.md#security-posture): the operator's posture.

## Trust boundaries

| Input | Treat as |
|---|---|
| A statement on `/sql`, MCP or another query route | hostile |
| A nest or bundle: TOML, ABIs, views, entities, manifests | hostile |
| Chain data, ABIs, IPFS bodies, RPC responses that reach decode | must not panic or mis-attribute |
| The host, its environment, `mounts.toml`, the admin token | the operator, trusted |

## Calls

- **Read-only means read-only.** A query that writes, reads outside the attached segments or beats the
  timeout, row cap or concurrency limit is a vulnerability.
- **Allow-lists over deny-lists.** A spelling you did not think of must be refused. New engine functions
  are reviewed before a strict session accepts them.
- **A view gets no more reach than a statement.** View bodies do not pass the `/sql` text guards, so the
  planner has to hold the line.
- **Loopback by default.** Authentication is not in the core. Do not widen what an off-loopback bind
  exposes without an explicit operator switch.
- **No new egress the operator did not turn on.** A URL from chain data never chooses where nuthatch
  connects. A bundle does carry RPC, webhook and IPFS endpoints: that is egress its author chose, so
  `nest load` must keep listing it.
- **Verify content by hash** wherever it is content-addressed, and refuse links and non-regular files
  when extracting.
- **Do not claim tenant isolation as a guarantee.** `isolation = "strict"` is unclaimed until an
  independent review has run against it.
- **Secrets are never printed, logged or committed.** Tests use obviously fake values.
- **Dependencies pass `deny.toml`** (advisories, licences, bans, sources). Do not work around it.
  Workflow actions stay pinned to commit SHAs.

## If you find a hole

Do not open a public issue, and do not describe it in a commit message, PR or doc. Report it privately
as the root [SECURITY.md](../SECURITY.md#reporting) says. No advisory ids (GHSA) in public text;
hardening items are worded neutrally.

## Checks

Changes to the query surface, decode or engine input have fuzz targets: see [verify.md](../verify.md).
A security fix ships with a test that fails without it.

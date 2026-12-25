# Lodestar data-source claims, rechecked 2026-12-25 17:50 UTC

One patch. The premise was the wrong way round: nuthatch is the data source behind
lodestar-dashboard.com, and the nuthatch README saying it was withdrawn is the stale claim.

## Apply (from a nuthatch checkout that contains this directory)

    git apply out/claim-fixes/nuthatch-readme-lodestar.patch

## README.md, "Who runs it"

Old:

    Arbitrum One, served its panels from self-hosted nests instead of The Graph gateway until the
    deployment was withdrawn on 2026-10-13 ([record](docs/release-gate.md)).

New:

    Arbitrum One. Its API, [kittiwake](https://github.com/nuthatch-org/kittiwake), reads indexer and
    network data from self-hosted nests instead of The Graph gateway.

## Evidence

- `https://api.lodestar-dashboard.com/api/{network-stats,epochs,indexers}` returned `"source":"nuthatch"`;
  `as_of` 536650504 against an Arbitrum head of 536650659 from `arb1.arbitrum.io`.
- `https://api.lodestar-dashboard.com/ready`: live nests ready at `lag_blocks` 0.
- Commit 67bde03c (2026-10-23) corrected the same statement in other docs and not in README.md. Only
  the Helsinki copies stopped on 2026-10-13.

## Left alone

- GitHub profile (`cargopete/cargopete` README.md) and www.cargopete.com (`src/data/portfolio.ts`):
  "It is the data source behind lodestar-dashboard.com." Still published, and correct.
- The dashboard's own "Lodestar gets all its data from Nuthatch" goes further than the API shows:
  `/api/tvl` reports `served_from: chain`, and `/api/price` is a separate feed.
- `docs/release-gate.md` still says "With no production nest left" about the gate check. Whether the
  gate has a production nest to refresh from again was not checked.
- The Learn The Graph line, per the brief.
- Job 20261224-000044-431's summary.md is not on this host, so any finding in it beyond these two
  pages was not rechecked.

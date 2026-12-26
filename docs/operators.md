# Running nuthatch as an operator

Everything needed to run nuthatch on your own infrastructure, or on someone else's behalf: how to
deploy it, what it demands of you, how it fails, what to scrape, what to back up, and where it is
still honestly unfinished.

**Two audiences, one document.** If you are putting nuthatch on a box, start at
[Deploy recipes](#deploy-recipes). If you are a platform team deciding whether to adopt it, read
[The division of labour](#the-division-of-labour), [Known gaps](#known-gaps), and the
[Go-live checklist](#go-live-checklist) first.

**Companions:** [`prod-readiness.md`](prod-readiness.md) is the *release* gate - what must be true
before a build ships. This document is the *run* guide - what must be true in your environment.
[Reading sealed segments without nuthatch](reading-segments.md) is the contract for pointing
DuckDB, DataFusion, or another engine at the same Parquet directory. What is deferred and why
lives in the [issue queue](https://github.com/nuthatch-org/nuthatch/issues)
(the `parked` label means *decided against for now*, not *forgotten*); [`backlog.md`](backlog.md)
explains how to read it and the [RFC index](rfcs/README.md) says what each RFC is.

Written against **2.0.0** (2026-08-06) and re-read against **4.10.1** on 2026-10-05, by running
what it describes: every command, flag, route, metric name and default was then checked against
that binary or its source, and the figures that could not be re-sourced were removed. On 2026-12-08
every `--flag` this file names on a line with `nuthatch` in it was matched against the `--help` of
the **5.25.4** release binary (checksum-verified); routes, metric names and defaults were not
re-checked since 4.10.1. A figure that names its date is a measurement from that day, not a
promise about today. Read
[Known gaps](#known-gaps) before exposing `/sql`.

---

## The division of labour

nuthatch is built to be **fronted**, not exposed raw. The dividing line, stated once and kept:

> **The node owns resource safety. The gateway owns access policy.**

**nuthatch provides:** deterministic indexing, isolated per-nest storage, a bounded query surface,
per-nest health and metrics, and signals rich enough to alert, capacity-plan, and bill against.

**Your platform provides:** identity, authentication, authorisation, per-caller rate limits, quotas,
metering, billing, and TLS. There are no accounts, per-tenant authorisation, quotas or billing inside
the binary, and there will not be: `CLAUDE.md` puts hosted-SaaS multi-tenancy out of scope
permanently. A runtime does carry tenant labels: an opaque string per mount, with shared datasets
reference-counted, and nothing more.

**What it never does:** phone home unasked. No telemetry by default, no mandatory API tokens, no gated
data service. Every outbound connection is one you configured - your RPC endpoints, your webhook
sinks, and (only when you run them by hand) the ABI resolvers and sanctions-list fetchers - with one
exception you have to say yes to: the head count below.

### The head count (RFC-0054)

After the first successful `nuthatch init` on a machine with a terminal, nuthatch asks once whether
it may count you, and shows the exact object it would send. The default is no, and the answer is
stored in `~/.config/nuthatch/count.toml` (or under `$XDG_CONFIG_HOME`), so it is never asked
again. With a yes, each later `init` sends one object - nuthatch version, OS, architecture, a
built-in chain id (anything else is sent as 0) and which kind of `init` it was - with no identifier
and no addresses, under a two-second ceiling, and nothing about a failure is ever printed. Nothing
is asked or sent when `CI` or `NUTHATCH_NO_COUNT` is set, or `DO_NOT_TRACK` is set to anything but empty
or `0`. A yes given from 5.21 on covers one more object (a yes from before it does not, until you run
`nuthatch count on` again): a nest running under `dev` or `serve` sends one a week carrying the number of `/sql` queries it
served as an order of magnitude (`0`, `1+`, `100+`, `10k+`, `1m+`), and nothing about the queries
themselves. An `init` with no terminal cannot ask, so it prints one line saying `nuthatch count on`
exists and sends nothing. `nuthatch count` shows the state,
`nuthatch count payload` prints the objects, and `nuthatch count off` stops it.

---

## Deploy recipes

`nuthatch dev` **is** the serve command - it backfills, follows the tip, and serves the API in one
process. "I tried it locally" to "it's running on my box" is just running that under a supervisor.

### systemd

```ini
# /etc/systemd/system/nuthatch.service
[Unit]
Description=nuthatch indexer
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=nuthatch
WorkingDirectory=/var/lib/nuthatch/mynest        # the nest directory (holds nuthatch.toml)
ExecStart=/usr/local/bin/nuthatch dev --listen 127.0.0.1:8288 --seal-direct --concurrency 8
Restart=on-failure
RestartSec=5
# No token is set, so the first start makes one in .admin-token in the nest directory, owner-only,
# and every admin request must present it; the journal prints the admin URL carrying it. To choose
# your own, generate one, never paste a literal:
#   Environment=NUTHATCH_ADMIN_TOKEN=<openssl rand -hex 32>
# Keep it inside the footprint budget; the box needs headroom for analytical queries.
MemoryMax=2G

[Install]
WantedBy=multi-user.target
```

```sh
sudo systemctl daemon-reload && sudo systemctl enable --now nuthatch
journalctl -u nuthatch -f          # a clean progress line during backfill, then quiet tip-following
```

#### Rolling a unit onto a new version

`scripts/deploy-nest.sh install <binary> <version>` puts the binary at
`/usr/local/bin/nuthatch-<version>`; `scripts/deploy-nest.sh roll <unit> <version> --smoke <file>`
points the unit at it, restarts, and waits until `/ready` reports that version. It then runs every
statement in the smoke file against `/sql`. Nuthatch's production units keep their smoke files,
one per unit and one statement per line, in the private kittiwake repo under `nuthatch-gate/smoke/`,
because they carry its statements; `deploy/roll-helsinki-from-mac.sh` reads them from `SMOKE_DIR`
(default `~/Projects/kittiwake/nuthatch-gate/smoke`) and copies each unit's file to the box.

Before it touches a unit, `deploy/roll-helsinki-from-mac.sh` reads the release tag's commit statuses
and refuses unless every rolled unit's `release-gate/<nest>` status is `success`. It names each red,
pending or missing status with its description and link. `--override '<reason>'` rolls anyway and
prints the reason at the top of the roll's output.

When a statement fails, the roll puts the unit back on its previous binary and runs the failing
statements there. If the previous binary answers any of them, the new one is worse: the unit stays
reverted. If the previous binary refuses all of them too, the failure is pre-existing, not a
regression: the roll says so, naming each statement, and moves the unit back onto the new version.

| Exit | Meaning | Unit left on |
|---|---|---|
| 0 | rolled, and every smoke statement answered | the new version |
| 1 | any failure, including a smoke failure the previous binary does not share | the previous version, after a smoke failure |
| 2 | usage | untouched |
| 3 | smoke failures the previous binary shares | the new version |

Exit 3 is non-zero on purpose, so a loop over several units stops on it.

#### Upgrading a runtime without an outage

A runtime alone has one: its listener binds only after every mount is built, so for the length of a
restart nothing answers (see [Followers](#followers-query-capacity-beside-a-runtime-rfc-0073) for the
time it takes). With followers in front of it, roll in this order, one process at a time, waiting for
each to report ready before the next:

1. Each follower: stop it, start the new binary, and wait for its `/<tenant>/<alias>/ready` to say
   `"writer": "connected"` and `"lag_generations": 0`. The other followers answer meanwhile.
2. The writer last. While it restarts, followers answer from the sealed data and the hot state they
   last applied, report `"writer": "absent"` with `absent_for_secs`, and stay ready. Once it is back
   they take fresh snapshots of every dataset and follow the new process.

Writes do not happen while the writer is down, so the answers followers give in that window are as of
the last block the writer committed, as `as_of` says. `scripts/rolling-upgrade.sh <previous> <current>`
runs exactly this against the fixture chain with a query every 200 ms and fails if any goes unanswered;
it is the release gate's rolling-upgrade step.

### Docker

A container image is published per release:

```sh
docker run -d --name nuthatch --restart unless-stopped \
  -v "$PWD/mynest:/nest" -p 127.0.0.1:8288:8288 \
  ghcr.io/nuthatch-org/nuthatch:5.25.7
```

> **No admin token, deliberately.** The image's `CMD` binds `0.0.0.0:8288` inside the container, so
> the bind is not localhost and `NUTHATCH_ADMIN_TOKEN` decides whether the admin routes exist at all.
> Without one they are **not mounted**, the right default for a command people copy-paste. Turning
> remote admin on is a deliberate second step: see [Enabling remote admin](#enabling-remote-admin).

The image **ships the same binary attached to the GitHub Release** rather than a separate from-source
build, so the two cannot drift. It runs as an unprivileged user (uid 10001), carries only
`ca-certificates` beyond the binary, and mounts the nest directory at `/nest` - the only writable state.

The default command binds `0.0.0.0:8288` *inside* the container; publish it to `127.0.0.1` on the host
as above and put a reverse proxy (TLS + auth) in front, the same posture as bare metal. `docker stop`
sends SIGTERM, which drains and checkpoints cleanly.

`linux/amd64` only for now. The release attaches an aarch64 Linux binary, but no multi-arch image is
built from it yet; on arm64, run the binary directly.
Pin the version tag rather than `:latest` for anything you care about.

> **The writer pool indexes as of 0.9.3.** Until then it did not: a worker registered, took a lease
> and reported, and ran no ingestion loop, so no rows appeared (issue #250). If you are on 0.9.2 or
> earlier, scaled mode does not write - upgrade, or use embedded mode.

**Scaled mode needs the `-scaled` image**, not this one. The default image is the embedded build and
carries no database driver. `nuthatch worker` and `nuthatch control` are still *listed* in its `--help`
- the CLI surface is shared - but running either gives you a refusal naming the feature flag rather
than a mysterious failure:

```
Error: the writer-worker role needs a build with `--features postgres-store`. The default
binary is the embedded one and carries no database driver (CLAUDE.md non-negotiable 1).
```

That is deliberate: a subcommand that vanishes from `--help` depending on how the binary was built is
harder to diagnose than one that explains itself. Use the scaled artifact and it works:

```sh
docker run --rm ghcr.io/nuthatch-org/nuthatch:5.25.7-scaled worker --help
```

Two images rather than one because non-negotiable 1 says the primary artifact runs with zero external
services - a binary carrying a Postgres driver is a different promise even when it behaves identically
unused. `-scaled` is deliberately **not** tagged `latest`: the default image stays the one you get by
not thinking about it. The release also attaches `nuthatch-scaled-x86_64-unknown-linux-gnu.tar.gz` for
anyone deploying without containers.

The release also attaches `nuthatch-graph-<target>.tar.gz` for Linux and macOS, built with
`--features graph`. It is the binary for serving a nest's Graph-dialect GraphQL, as a
[subgraph stopgap](subgraph-stopgap.md) does; the default binary has no `/graphql` route.

From 5.17.0 it also attaches `nuthatch-flight-<target>.tar.gz` for Linux and macOS, built with
`--features flight`, and publishes `:<version>-flight`, the same image with that binary. It is the
binary for serving Arrow Flight SQL beside the HTTP API; see [Arrow Flight SQL](#the-service-surface)
under the service surface. Run the image with `dev --dir /nest --listen 0.0.0.0:8288 --flight
0.0.0.0:8815` and publish both ports.

> **Do not use `:0.7.0`.** It is published but cannot start (`GLIBC_2.38 not found`) - the release job
> pushed before it smoke-tested, so the failing test failed the job without unpublishing the image.
> `0.7.1` is the first working tag, and the job now tests before it pushes. `:latest` was broken for the
> same reason and is fixed by `0.7.1`.

**glibc floor.** The Linux binary is dynamically linked and needs **glibc 2.35** (measured on the
4.1.0 artifact; 2.34 up to 4.0.2), so it runs on Ubuntu 22.04+, Debian 12+ and anything newer, and
not on RHEL 9 or Amazon Linux 2023, which ship 2.34. It is built on a pinned runner rather than
`ubuntu-latest` precisely so that floor does not drift upward unnoticed - which it had, to 2.39, until
the container image's smoke test caught it. The aarch64 binary is built on `ubuntu-22.04-arm` for the
same reason and has the same 2.35 floor (`hypot` and `hypotf`, measured on a 4.11.0 build, #1961).
Only the default and graph builds ship for aarch64; the scaled build is x86_64 only.

To build it yourself instead:

```sh
cargo build --profile dist --locked
cp target/dist/nuthatch . && docker build -t nuthatch .
```

---

## Deployment model

One binary. No Postgres, no Docker daemon, no IPFS, no sidecar. State is a directory.

| Topology | Command | Shape |
|---|---|---|
| **Nest** (one indexer) | `nuthatch dev --dir <nest>` | one chain, one cursor, one API at `/` |
| **Many nests** | `nuthatch dev --dir <dir>` (with a `mounts.toml`) | N nests across one **or more** chains, one isolated cursor per chain, each mount's full API under `/<alias>/` |

A **cursor** is the unit that matters. It is always single-chain, single-writer, and one observable
failure boundary. A runtime hosting nests on Ethereum and Arbitrum runs two cursors in one process, each
with its own tip, finality view, reorg handling, and RSS budget. Two chains are never multiplexed
behind one cursor; the runtime refuses to.

Multichain is a **capability, not a mandate** - one chain per runtime stays valid and is the simplest
default.

### Followers: query capacity beside a runtime (RFC-0073)

A runtime's queries run in the process that indexes. To answer more of them, start followers beside
it on the same box, each serving every mount read-only:

```
NUTHATCH_ADMIN_TOKEN=<the writer's token> \
  nuthatch serve --runtime /var/lib/nuthatch/runtime --follow http://127.0.0.1:8288 --listen 127.0.0.1:8289
```

A follower reads the sealed segments from the runtime directory and never opens a redb file, so it
runs beside the writer and beside other followers. It takes the hot window, and every mount and
unmount, from the writer's `GET /_admin/feed` ([admin-api.md](admin-api.md#the-hot-state-feed)),
which needs the admin token: from `NUTHATCH_ADMIN_TOKEN`, or the `.admin-token` file the writer keeps
in the runtime directory. Adding one needs no restart of the writer and re-indexes nothing. Put the
followers, and the writer if you like, behind one load balancer: their answers are the writer's, with
the same `as_of`, `sealed_through` and `nid`.

- **Until a mount's snapshot arrives** its routes answer `503` with `"reason": "catching_up"`; the root
  `/ready` is `503` until every mount has one. Before a follower has heard the writer's mount set at
  all, every path answers that way, since it cannot yet tell a route that is coming from one that
  does not exist.
- **`/<tenant>/<alias>/ready`** adds a `follower` object: `writer` (`connected` or `absent`),
  `applied_generation`, `writer_generation` and `lag_generations`, and `absent_for_secs` while the
  writer is away. A follower without its writer stays ready and keeps answering; it reports the
  absence rather than failing.
- **Derived state, derived again.** What the writer keeps in memory rather than stores, the
  balances, exposure and velocity views behind `/balances`, `/balance/…`, `/exposure/…` and `/flags`,
  and RFC-0041 entities behind `/derived…`, `/sql` and `/q/<name>`, a follower builds for itself the
  way a writer's restart does, from its snapshot and the sealed segments, and then feeds with the
  rows each window stores and each reorg drops. An entity joining an offchain table is brought up
  to the dataset's offchain snapshots after each window, by the same code the writer runs. The
  answers are the writer's. It costs a follower what admission charges the writer for those views
  and entities, and building it makes a snapshot, and a writer restart, slower to apply on a nest
  with a long history.
- **Derived state is whole or not served.** If feeding it fails part-way, or a seal arrives carrying
  rows no delta did (`--seal-direct`), the follower rebuilds that nest's derived state from the
  sealed history, releasing the torn state first. Meanwhile those routes, SQL naming an entity and
  the nest's `/q/<name>` answer `503` with `"reason": "catching_up"`, and `/<tenant>/<alias>/ready` says why under `derived`; its
  other routes keep answering. After a writer restart the follower keeps serving the derived state
  it had, which is whole and matches the hot state it serves, until the new snapshot's is built.
- **Its own budget.** A follower holds each dataset's hot window in memory, as the writer's `/sql`
  already copies it per query, and charges it to its cursor's `[runtime] max_rss_mb` from the
  runtime's `mounts.toml`, together with what admission charges each nest. A snapshot that would
  not fit is read without keeping its rows; one whose bytes on the wire run past what its cursor
  has left, plus 64 KiB for framing, is not read to the end at all, so nothing is ever allocated
  past the budget. Escaping only makes the wire larger than the stored rows, so a heavily escaped
  snapshot near the budget is refused a little early, on the safe side. The follower reconnects
  asking the writer to leave that
  dataset out until `max_rss_mb` changes or the follower restarts. A delta is held to what its
  dataset has left the same way, on the wire and then by what it would hold at its peak, worked out
  before any of it is applied; one that would not fit is not applied and its dataset is let go and
  left out likewise. Each way its routes and its `/ready` answer `503` with
  `"reason": "over_budget"` and the figures, the root `/ready` is `503`, and its co-mounts keep
  serving. The writer still serves it. A new snapshot of a dataset already held, as every writer
  restart sends, is charged with its derived state beside the copy and derived state it replaces,
  which go on serving until the swap and stay charged until the last request on them finishes. If
  both do not fit, the old ones are released first: its routes answer `503` `catching_up` while the
  new ones load under the full budget. An unmounted or refused copy still in use, and its derived
  state, are charged the same way. A dataset refused only because such copies held part of the
  budget is asked for again, by reconnecting, once they go; one over the budget on its own stays
  refused as above. Each mount's SQL surface, tenant share and `[mounts.limits]` come
  over the feed, so it admits and guards a query as the writer would, with its own per-chain gates
  and never wider than its own process values. It has no admin surface; mount changes, limits and
  shares go to the writer.
- **What it costs the writer.** The writer streams each snapshot in 64 KiB chunks straight from its
  read transaction, so it never holds an encoded copy of one, and holds at most 8 MiB queued per
  follower and 64 MiB across them all, paid from `ingestion_reservation` (the feed queues row of
  the query guards under [Security posture](#security-posture)). A follower too slow to keep its
  queue from filling is dropped and reconnects for fresh snapshots; it never slows a commit.
- **Segments a follower may still name are kept.** A seal that folds a provisional segment into a
  new one leaves the old file for `nuthatch prune`. Once a follower has followed that dataset, the
  writer keeps the old file from any reclaim until every connected follower reports it has applied
  the commit that stopped naming it and at least 5 minutes have passed (ten statement timeouts, for
  a request still on an old copy and a follower that dropped for a moment), and never for more than
  an hour. It costs disk only: one provisional segment per table per fold, held for those minutes.
  `segments/.retained.json` records what is kept, so a `nuthatch prune` in another process skips it
  too. A follower that finds a segment its catalogue names missing never answers around it: the
  request is `503` `catching_up` and the follower takes fresh snapshots.
- **On another host, from the mirror and the registry (RFC-0076 FR17).** A follower that shares no
  disk with the writer takes from the writer's `[runtime.publish]` mirror and its registry what one
  beside it reads from the runtime directory:

  ```
  NUTHATCH_ADMIN_TOKEN=<the writer's token> \
    nuthatch serve --follow https://writer.internal:8288 \
      --mirror s3://nests/mirror --registry s3://nests/registry \
      --cache /var/lib/nuthatch/follower --max-rss-mb 2048 --listen 0.0.0.0:8289
  ```

  | Beside the writer | On another host |
  |---|---|
  | Sealed segments from the runtime directory | From the mirror, each file's sha256 checked against the hash its catalogue names before anything reads it |
  | Each nest's `nuthatch.toml` and entities from `data/<nid>` | From the registry by the NID the `mount` line carries, verified as `nest load` verifies it |
  | Label sets from `data/<nid>/labels` | None: neither the registry's bundle nor the mirror carries them (#2946). To serve exposure, `nuthatch labels import <file> --dir <cache>/data/<nid>` on the follower and restart it |
  | Offchain snapshots from `<dataset>/offchain` | From the mirror's `_offchain/`, content-addressed and checked the same way, every 5 s |
  | `max_rss_mb` from `mounts.toml` | `--max-rss-mb`, default 2048 |
  | The token from the environment or `.admin-token` | `NUTHATCH_ADMIN_TOKEN` only |

  `--cache` is the follower's own directory, laid out as a runtime's, and nothing in it is the
  writer's. Every remote source is one the operator names on the command line; credentials for an
  `s3://` mirror or registry come from the `AWS_*` environment, as publishing's do. Publish every
  mount a remote follower serves (`[mounts.publish]` or `[runtime.publish]`, with
  `followers = true`), and publish each nest's bundle to the registry (`nuthatch nest publish`): a
  mount whose NID the registry lacks
  answers `503` `unservable` with why, and is asked for again every 5 s.
- **A seal is applied whole, once its files are in.** A sealing delta moves rows from hot into a
  segment, so a follower cannot apply half of one. On another host, a delta whose catalogue names a
  segment the follower does not yet hold waits while the follower fetches and verifies every such
  file; the deltas behind it wait too, charged to the dataset's budget, and past that budget the
  follower takes fresh snapshots as a full queue does. Meanwhile it answers the generation before
  the seal, whole, and `/<tenant>/<alias>/ready`'s `follower.mirror` says what it waits for and why
  the last attempt failed: the publisher has not uploaded it yet, or the bytes did not hash to the
  name and were refused; before the first attempt answers, which file it is fetching. It stays ready,
  since what it serves is whole, and `follower.holding_earlier_generation` gives the generation it
  holds and `since_unixtime`; `nuthatch_follower_held_generation_seconds{dataset}` counts the same
  for alerts. It never names a segment it cannot read, and never answers short. The
  publisher uploads after the writer's catalogue moves and the writer never waits for a follower,
  so a slow mirror shows as seal visibility lag on remote followers, which is reported apart from
  tip visibility, and never anywhere else.
- **The mirror publishes for followers only when asked.** Set `followers = true` in the
  `[runtime.publish]` or `[mounts.publish]` a remote follower reads. Off, which is the default and
  every mirror published before it, a publish pass puts and deletes exactly what 5.13.0 did. On, the
  publisher also uploads each table's provisional tail under `_provisional/<hash>.seg` (the
  published catalogue still leaves tails out), the dataset's offchain snapshots and their catalogue
  under `_offchain/`, and a `_followers.json` marker. Offchain snapshots may be data you did not mean
  to publish, so turn it on only for a mirror you would publish them to. It also deletes: a tail a
  fold replaced goes from the mirror by the rule that keeps it on disk, once every connected
  follower of its dataset has applied the commit that stopped naming it and 5 minutes have passed,
  and at most after an hour, so the credentials need delete. Nothing else is ever deleted; sealed
  segments are append-only. A remote follower whose seal waits on a mirror without the marker says
  so in `follower.mirror.error`, rather than looking like it waits on a slow one.
- **The follower's cache is bounded.** A segment no copy it holds names, served, still in use by a
  request, or waiting on the mirror, is deleted from `--cache` once none has named it for 5 minutes.
  A cached file is hashed against its name the first time a connection's snapshots use it, and when
  fetched; one that does not match is removed, fetched again and listed under `follower.cache_refused`
  on `/ready`, never served.
- **Not yet:** a writer whose dataset takes an offchain pull moves its data identity, and with it
  the prefix its publisher mirrors under; a remote follower follows the new prefix within 30 s, once
  the publisher has filled it.

A writer's restart, measured in-process on one cursor at 1, 10, 100 and 500 small mounts
([docs/bench/rfc-0073-fr7-restart-to-ready.md](bench/rfc-0073-fr7-restart-to-ready.md)), took 9 ms,
95 ms, 1.0 s and 10.2 s to answer `/ready`. It grows faster than linearly past 100 mounts.

### Failover: a standby that takes over when the writer dies (RFC-0078)

Followers keep answering when the writer stops, but at the `as_of` they last saw: nothing indexes
until a writer runs again. Failover makes that automatic. Every host runs `nuthatch dev` over the
same `mounts.toml`, publishing to one mirror, and holds the dataset's **writer lease** in that mirror
before it writes. The first host to boot takes it and writes; the others wait as standbys and take
it when it lapses.

```toml
[runtime.publish]
target = "s3://bucket/prefix"
interval = "10s"
followers = true          # what a following standby reads

[runtime.publish.failover]
term = "10s"              # a lease unrenewed this long, and half again, may be taken
standby = true            # wait for a held lease rather than refuse to start
follow = "http://writer.internal:8288"   # optional: follow the writer while waiting
registry = "s3://bucket/registry"        # needed with follow
```

`NUTHATCH_ADMIN_TOKEN` must be the writer's on a host that follows.

- **The lease** is `<data_identity>/lease.json` beside the catalogue: an owner, a fence and a renewal
  count. Every change is a conditional put on the bytes last seen, so two hosts racing for one lease
  produce one holder. **The mirror must refuse a stale conditional write.** versitygw, the store CI
  runs, does; Garage and Zenko CloudServer accept it, and cannot hold a lease. Run
  `tests/e2e_minio_publish.rs::the_store_enforces_conditional_writes` against yours first.
- **Expiry never compares clocks.** A standby counts how long the lease's bytes have not changed on
  its own clock; a holder counts how long since its last renewal on its own. A holder that cannot
  renew within the term stops committing, which is always before a standby may take the lease.
- **A writer that loses the lease stops.** Its store is fenced off, so its next commit fails; the
  nest is quarantined with the reason on `/<route>/ready`; its publisher stops; and a follower that
  has followed the new writer refuses it. It keeps answering at its last `as_of`.
- **Taking over.** A standby with `follow` installs the copy it followed (rows, catalogue and
  verified segments from one generation, and the alert outbox) and resumes from the next block. One
  without, or with no copy yet, seeds an empty dataset from the mirror's seed snapshot and replays
  the unsealed gap from the chain. Either way the rows are the same; the copy is faster.
- **Webhooks** survive a takeover at least once: a delivery the old writer made whose removal had
  not reached the standby is made again. Each delivery carries `X-Nuthatch-Delivery`, its outbox
  sequence, which survives a takeover: a promoted writer numbers on past every id whose push had
  reached the standby, delivered or not. Nothing waits for the standby to have a push, on a crash or
  a handover, so an alert queued and delivered in the instant before the takeover, whose push the
  standby never saw, can share an id with the new writer's first delivery. The sequence is per nest, so two nests posting to one URL
  both start at 0; a receiver should dedupe on the nest and the header together (a URL per nest, or
  the payload's `annotation.nest`) and treat a repeat as harmless. The header is not covered by
  `X-Nuthatch-Signature` (#2587).
- **A planned move** is `POST /_admin/failover/handover` on the writer
  ([admin-api.md](admin-api.md#failover)): it stops committing, waits for the mirror to have what it
  sealed, and releases the lease, which a standby takes at once.
- **A waiting standby serves nothing**: its listener starts when it takes the lease, so a load
  balancer sees it as down until then. Put followers behind the load balancer for reads.

Measured by `scripts/failover-gate.sh` on a laptop at a 3-second term: about 5 s from `SIGKILL` of
the writer to the standby's first full answer, cold or warm, and 1 to 2 s for a planned handover. At
the default 10-second term, expect about 16 s for a crash.

### Scaled mode: a fleet across machines (RFC-0022)

Everything above is **embedded mode**, and it is still the primary deliverable: one binary, no
external services, the thing `curl | sh` gets you. Scaled mode is a different deployment for a
different problem - one operator running many nests across many machines - and it is **opt-in at
build time** (`--features postgres-store`). The published binary does not carry a database driver.

Reach for it when a single box can no longer hold your cursors inside its RAM budget, or when serving
load and ingestion load want to scale independently. Not before: several nests on one machine is simpler,
and simplicity is the point of the embedded path.

| Role | Command | Owns |
|---|---|---|
| **Control plane** | `nuthatch control --db <postgres>` | *desired state* - what should run |
| **Writer** | `nuthatch worker --control-db … --hot-store … --chains …` | cursors it holds a **lease** on; ingests, decodes, seals |
| **Query-FE** | `nuthatch serve --dir <nest> --hot-store <postgres>` | nothing - serves from shared state |

```sh
docker compose -f docker-compose.scaled.yml --profile fleet up \
  --scale writer=2 --scale fe=3
```

**The three ideas worth understanding before you run it:**

**1. The control plane states intent; it commands nothing.** `POST /nests` records that a nest should
run and returns 200. That does **not** mean it is running - it means the fleet has been told to. A
writer picks it up on its next tick. There is deliberately no "start this nest on worker w3" endpoint,
because that would be the one call able to put a cursor somewhere the scheduler did not choose and the
lease did not arbitrate.

**`worker` is not `dev`.** `dev` indexes a nest directory it owns outright and knows nothing about a
control plane; running two of those against one store is the double-writer bug rather than a pool.
`worker` reconciles - heartbeat, take a lease per assigned cursor, index only what it holds. A worker
declares the chains it *can* host (`--chains`); the scheduler decides which it *should*, and the lease
decides which it *does*. Its id defaults to the hostname, and it **refuses to start** if it cannot
determine one, because two workers sharing an id look like a single worker to the registry.

**2. Ownership is a lease, and the store enforces it.** A cursor is held by exactly one writer at a
time. If a writer stalls - long GC, paused container, a host that goes away - its lease expires and
another writer takes over. When the original wakes up, its writes are **refused by the store**, not
merely discouraged: every write carries a fence, and a stale fence is rejected inside the same
transaction as the write. On its next reconcile tick the stale writer learns the lease is gone, stops
indexing that cursor and keeps any others it still holds. This is why `--scale writer=N` is safe.

**3. The control plane and the lease are independent, on purpose.** A control-plane outage stops
*rescheduling*, not *ingestion* - writers keep their leases and keep working. It follows that the two
can legitimately disagree: a writer whose heartbeat has lapsed but whose lease is live keeps its
cursor, and the scheduler's wish to rehome it is refused. That is correct, not a bug. A plan is not
permission.

**Answering "why is my nest not running?"** - `GET /plan` runs the same placement logic the writers
run and reports what could not be placed *and why*:

```json
{"assign":[{"chain":"mainnet","worker":"writer-1"}],
 "unplaceable":[{"chain":"base","rss_mb":2400,"reason":"toolargeforanyworker",
   "detail":"this cursor alone exceeds the largest worker's budget - adding workers will not help"}]}
```

The two unplaceable reasons demand different actions: `noroomrightnow` is fixed by adding a worker,
`toolargeforanyworker` never is. Adding capacity for the second would be money spent on nothing.

**Versions are pinned fleet-wide.** Every FE node resolves an endpoint through the control plane
(`PUT /nests/<name>/pin`), not through the registry's movable `latest`. If each node read `latest`
itself, then during an upgrade one node would serve the new schema while another served the old, and
the same endpoint would answer differently depending on where the load balancer sent the request. A
declared-but-unpinned endpoint is explicitly **not servable** - an FE refuses rather than guesses.

**Workers pull the nests they are assigned.** A worker indexes what is under `--nest-root` and pulls
anything else from `--registry` (a directory, or `s3://bucket/prefix`). Without this a worker could
only run nests you had already copied onto that exact machine - and since the scheduler decides *which*
box holds a cursor, that meant declaring a nest centrally and then discovering the assigned worker had
nothing to run. Local always wins: a nest you placed on a box is a deliberate act, often a hand-edited
view, and is never silently replaced by the registry's copy.

**Pin the bundle, not just the version.** With a `bundle_hash` pinned, a worker fetches **by content
address** and never consults the registry's index, so re-tagging `1.0.0` in the registry cannot change
what any worker runs. Unpinned, your fleet is exactly as trustworthy as your registry. Pulled bundles
are cached at `<--nest-cache>/<name>/<hash>`, which is why re-pinning actually re-pulls instead of
quietly reusing what is already on disk - and why that cache is safe to delete at any time.

Keep `--nest-cache` off the `--nest-root` mount. The writer-node compose mounts nests read-only, on
purpose: nests are input, pulled bundles are runtime state, and mixing them is how a re-pinned fleet
would end up running the old bundle with nothing reporting an error.

**Secrets never enter a bundle.** Private RPC URLs and API keys live in the control plane keyed by
nest (`PUT /nests/<name>/secrets`), and a writer receives only the secrets of the nests it is
assigned. The interface is **write-only**: you can list which keys exist, never read a value back.
A secret named `rpc_url` replaces the nest's own `rpc_urls` when a writer starts its cursor; other keys
are logged by name and ignored.
Rotating a secret changes no bundle hash, so it does not invalidate segment reuse or force a
re-index.

**What scaled mode does not do**, and will not: per-tenant billing, metering, quotas, or authz between
mutually-untrusting paying customers. That is a gateway's job in front of nuthatch, and deliberately
out of scope - see RFC-0022 §6.

```
runtime-dir/
  mounts.toml             # runtime state: chains + mount records (tenant, alias, nid) + budget
  mount-jobs.json         # the admin API's job table (3.13.0): every mount, move and resume job
  runtime.lock            # held while a runtime runs; `prune --yes` refuses until it is let go
  segments/               # SHARED sealed Parquet, content-addressed - two nests that decode the
                          #   same contract hold ONE copy here, not two (RFC-0033 §11a)
  data/
    <nid>/                # a dataset, keyed by NEST IDENTITY rather than by a name you chose
      nuthatch.toml       # contracts, events, factories, webhooks, alerts
      semantic.toml       # what the data means (drives MCP + SQL hints)
      queries.toml        # optional: the author's sanctioned query surface (RFC-0034)
      maintained.toml     # optional: views answered from a stored copy (RFC-0062)
      schema.json         # generated: registry hash + table list
      abis/               # vendored ABIs (no runtime resolution)
      views/              # authored SQL views
      checks/             # invariant/parity checks for `nuthatch check`
      nuthatch.redb       # hot store (mutable, reorg-affected)
      segments/
        manifest.json     # this dataset's segment catalogue + sealed watermark
      maintained/         # copies of maintained views, derived and safe to delete (RFC-0062)
```

The nest directory is the *entire* state. Move it, copy it, snapshot it.

**Serving several nests.** `GET /nests` is the roster. Every nest's full API lives under its prefix:
`/<name>/tables`, `/<name>/sql`, `/<name>/_admin/`. `/sql` stays per-nest scoped - a query sees one
nest's data. Stores are per-nest; only the cursor is shared. Static and factory nests co-exist, may
mount at different heights, and each backfills its own history; the cursor only couples them at tip.

Nests live in their own repositories rather than in-tree; see the
[nest catalogue](nest-catalogue.md) for what ships and what is planned.

> **Scaled mode exists** (RFC-0022): a Postgres hot store, a writer pool taking one lease per cursor,
> a query-FE tier, and a control plane holding desired state - see *Scaled mode* below. DataFusion
> federation (RFC-0013) was a separate question, never built, and closed on 2026-09-08.
>
> It is newer and less exercised than embedded mode, which runs in production. If one process per box
> is enough for you, that remains the recommended shape.

---

## Capacity and sizing

**The budget is per active-chain cursor: 2 GB RAM.** A runtime's total is the sum of its cursors. It
is the budget nuthatch is designed and gated for: CI fails a build that takes a cursor past it at the
default ceiling. `max_rss_mb` (default 2048) is each cursor's ceiling, and a mount projected past it
is refused. At boot the mounts on a cursor are admitted in `mounts.toml` order, as a live mount would
be: those that fit start, and the rest start quarantined with the refusal as their reason, in `GET
/nests` and `/ready` (RFC-0073 FR5). Each cursor may also carry 32 authored entities for each 2048 MB
of ceiling, rounded down. `PUT /_admin/runtime` raises or lowers the ceiling live, never below what a
cursor already holds, and records it in `mounts.toml` ([admin API](admin-api.md#the-memory-ceiling)).

**An operator may raise it.** On a machine with more RAM, a `max_rss_mb` above 2048 is your choice
and nothing in nuthatch needs it (#2441). Boot logs once that the ceiling is above the default, and
`GET /_admin/runtime` says `"above_default": true`. Nothing measures a cursor above 2 GB for you, so
size it from `rss_bytes` in `GET /nests` on your own workload. A second runtime remains the other way
to hold more nests. `dev` also refuses to start unless the analytical split itself fits that
ceiling (RFC-0047 C4):

```
(pools × analytics.memory_limit) + ingestion_reservation + runtime_headroom ≤ wall
```

The wall is 2 GiB, raised by `NUTHATCH_MAX_RSS` or by a `max_rss_mb` above 2048, whichever is
higher. A `max_rss_mb` below 2048 does not lower it.

`pools` is the smaller of `sql_permits` and the number of nest datasets on the cursor, since a
dataset's sessions share one pool however many permits it has (#1825). Under `isolation = "strict"`
it is `sql_permits` itself, since each running statement draws a pool of its own (RFC-0076).
`sql_permits` is cursor-wide (the same gate every nest on the cursor shares), default 2, and in a
runtime is `[runtime] sql_permits` in `mounts.toml`, changed live by `PUT /_admin/runtime`
([admin API](admin-api.md#sql-permits)). The other
analytics knobs are **runtime**, not nest identity: they live in the environment, never in
`nuthatch.toml`, so two operators with different RAM still share a nest content address.

| Key | Env | Default | What it is |
|---|---|---|---|
| `analytics.memory_limit` | `NUTHATCH_ANALYTICS_MEMORY_LIMIT` | 512MB | memory for a nest's analytics statements together: every session opened over one nest's dataset draws on one pool of this size, so a second concurrent statement competes for it rather than doubling it (#1792), and each dataset in a runtime has a pool of its own (two mounts of one dataset share it). A hash join that needs more is refused, not slowed, because it cannot spill. An aggregate or a sort spills to disk, but only with room to start: under 5.22.0 a GROUP BY of 3 million groups spilled 32 MB and finished at 64 MB, and was refused at 48 MB |
| `analytics.threads` | `NUTHATCH_ANALYTICS_THREADS` | 2 (ceiling 16) | worker threads per session. Above 16 is refused; not a term in the RAM equation |
| `analytics.temp_directory` | `NUTHATCH_ANALYTICS_TEMP_DIRECTORY` | Linux: `$XDG_CACHE_HOME/nuthatch` or `~/.cache/nuthatch`; elsewhere the process temp dir | parent of per-session spill dirs (`nuthatch-spill-{pid}-{seq}`; do not point two processes at one directory). Not `/tmp` on Linux by default, because that is often a tmpfs, where spill is RAM outside the per-cursor budget; do not point this at one |
| `analytics.max_temp_size` | `NUTHATCH_ANALYTICS_MAX_TEMP_SIZE` | 2GB | spill per analytics session. A `/sql` query that spills past it is stopped and answered `507`. On disk it does not buy room in the equation above; on a tmpfs it is RAM |
| `ingestion_reservation` | `NUTHATCH_INGESTION_RESERVATION` | derived: 1024MB | the ingest path: runtime, decode, DBSP, redb. The derived 1024 is the remainder of today's 2 GiB split after 2 × 512 MB of analytics, **not** a measurement, and it also covers `runtime_headroom` below. Raising it is always allowed. Lowering it is allowed only together with a measured `runtime_headroom`, and never below 256MB; alone it is refused, because the 1024 also stands for what statements hold outside the pool (#1241, #1899) |
| the engine's limit | `NUTHATCH_BURRMILL_MEMORY_LIMIT` | `analytics.memory_limit` | takes the place of `analytics.memory_limit` where set, shared the same way, and is what each pool counts at in the split. Kept from the releases that carried two engines |
| the wall | `NUTHATCH_MAX_RSS` | 2048MB | the ceiling the split is held to, for a process given more than 2 GiB. **Raise-only**, and a statement by the operator, not a measurement: the footprint job measures the default and nothing above it |
| `runtime_headroom` | `NUTHATCH_RUNTIME_HEADROOM` | 0 (inside the derived reservation) | what the process holds outside the engine pool while it answers: the runtime, the unsealed rows each statement reads from the hot store, the segment lists it binds, and pages the allocator has not yet returned. Set it from a measurement, and with it the reservation may be measured too |

Sizes accept `512`, `512MB`, `1GB`, `2GiB`. `NUTHATCH_SQL_MAX_CONCURRENCY` sets the permit count
where `mounts.toml` does not. The ceiling of 16 it had until RFC-0076 is gone: the split above is
the ceiling, checked at startup and on every live change, and a count over 1024 is refused as a typo.
`analytics.threads` keeps its own ceiling of 16. Raising permits on a one-nest cursor costs no memory in the split, since its
statements share one pool; two datasets at 1024 MB each plus the derived ingest floor is 3072 MB,
and is refused at startup.

`ingestion_reservation` alone may be raised and not lowered, which is what makes the inequality worth
having. The consequence is the property to hold onto: **no configuration this gate accepts gives
analytics more RAM than the shipped default that the footprint CI job measures**, unless the operator
has raised the wall with `NUTHATCH_MAX_RSS` or `max_rss_mb`, or measured both terms below, and so said what the process holds. The gate is
arithmetic over the walls, not an enforcement of ingest RSS; ingest, DBSP, redb and result
materialisation are still bounded by the `max_rss_mb` wall and the footprint job, not by this sum.

**Measuring the two terms** (#1899, closed 2026-10-05 with the figures below, taken on 4.10.0), on a
copy of the nest, under production's settings, on the box that runs it:

- `NUTHATCH_INGESTION_RESERVATION`: the VmHWM of `nuthatch dev` on the copy with no queries, over a
  catch-up and a few polls. The QoS nest: 372 MiB.
- `NUTHATCH_RUNTIME_HEADROOM`: from four release-gate runs, the largest peak RSS less the pool held
  at that peak. The gate reads the pool every 0.5 s, so its reading can come from a moment other
  than the high-water mark; read `nuthatch_rss_bytes` and `nuthatch_analytics_pool_reserved_bytes`
  from `/metrics` together a few times a second and take the pool at the largest RSS. The QoS nest,
  at 4 threads: up to 931 MiB over twelve runs, so 960 MB. Before burrmill 1a1e326 it was up to
  1,200 MiB, and the pool had to be 1.25 GiB rather than 704 MB for every statement to answer.

Round each up. The headroom grows with `analytics.threads` and with how much a statement scans, so
measure again when either changes. A pool sized from these may still be too small for a statement
to run: the gate says so as a refusal, and that is the trade to take to whoever owns the budget.

**Ingestion liveness outranks query completion.** A query that cannot run in its budget fails naming
these keys. It never degrades block processing.

The projection model (deliberately rough):

| Component | MB |
|---|---|
| runtime base, paid once per process | 120 |
| each nest: hot store + decode registry + balance view | 5 (fitted at ~1 MB observed, with a 5x margin) |
| each additional IVM view (exposure, velocity) or factory child registry | 40 |
| each authored incremental entity: its circuit and thread | 8, plus 3,200 bytes per declared row |
| each nest's hot store page cache | its redb file at admission, up to the cache ceiling (1,024 by default) |

`GET /nests` reports the projection as `projected_rss_mb` and each mount's share as
`estimated_rss_mb` (`0` for a second mount of a dataset already charged once). Provision against
the measurement (`nuthatch_rss_bytes`, also reported as `rss_bytes` on `GET /nests`) and treat the
projection as a guard rail rather than a sizing tool. A runtime holding one WETH dataset under two
mounts, forty blocks of history, measured 48 MB resident against a 125 MB projection on 4.10.1
(macOS, 2026-10-05); the same nest alone, at tip with 300 blocks behind it, measured 216 MB.

**What actually drives memory:**

- **Deep-finality chains.** The hot store holds everything between the sealed watermark and the tip.
- **`/sql` on a hot table.** The current query path materialises the whole tip per query. The single
  largest RAM risk on a busy nest (see [Known gaps](#known-gaps)).
- **Factory nests.** A template with many discovered children carries a larger child registry.

**Measure before committing.** `nuthatch bench backfill` reports events/sec, wall clock and peak RSS
over a pinned range; `nuthatch bench query` reports entity point-read p50/p99 plus the `/sql` hot-scan
cost and RSS. Run both against a representative nest on your hardware and your RPC before sizing a
fleet.

**Disk.** Sealed Parquet is zstd-compressed (level 3, the `zstd-bloom-v1` writer profile; segments
sealed before that profile existed are Snappy and still read) and content-addressed. Growth is
proportional to decoded events, not chain history: a nest tracking a few events on a few contracts
stays small.

---

### The buffered cursor (RFC-0076)

A chain still has one cursor: one fetch position, one finality view, one reorg authority. The
buffered cursor splits it in two. **Extraction** fetches each range once, with the union filter of
every nest on the chain, reads the header that ends each window, and appends the window to a
**buffer**. **Each nest is a task of its own**, the only writer of its dataset, reading the buffer from
its own position. A nest that falls behind the buffer's oldest window, or comes back from a
quarantine, fetches for itself by its own filter until it reaches the buffer, so neither a slow nest
nor a re-admitted one moves extraction back and no co-tenant fetches anything twice. A reorg is
decided once, by extraction: it drops the buffered windows above the common ancestor, and each nest
rolls back from its own position when it next looks.

It is the default from 5.14. `NUTHATCH_CURSOR_BUFFER=0` (or `off`) runs the shared cursor that
came before it, in which every nest on a chain moves at the pace of the slowest; that switch is kept
for 5.14 only.

| | |
|---|---|
| `window_buffer_mb` | what the buffer may hold in memory: 64 MiB at the default 2048 MB ceiling, scaling with `max_rss_mb` as the entity cap does, and charged to the cursor's admission beside its mounts. `GET /_admin/runtime` reports it. Lowering the ceiling live lowers it for running cursors too |
| spill | past `window_buffer_mb`, windows go to `<runtime>/cursors/<chain>/buffer/`, up to four times the memory bound. It is scratch, never data: a cursor empties it when it starts. Without it, extraction waits for room |
| lookahead | extraction holds windows for the nests behind the fastest, and at most two at or ahead of the fastest one, so a single nest's cursor holds one window beside the one it is processing |
| `NUTHATCH_INGEST_CONCURRENCY` | how many nests on a cursor process a window at once; default the core count, at most 4. A nest holds its permit for its whole window, so a sibling waits for a slow nest only when every permit is held by slower ones, and then at the slow nest's pace, as on the shared cursor: keep it above the number of nests you expect to be slow |
| `NUTHATCH_CURSOR_BUFFER` | `0` or `off`: the shared cursor. A number: the most windows the buffer holds, whatever their size; default 64 |

### The analytical memo

A `/sql` answer is a function of its inputs: the statement and its row cap, the sealed watermark, the
hot store's write generation, each maintained entity's watermark, and the content of `nuthatch.toml`,
`views/*.sql` and `labels/*.json`. Since 3.6.0 the nest remembers answers under a hash of exactly
those, so a statement repeated while none of them has moved is answered from memory - before the
permit gate, since it costs no engine work - and reports `"cached": true`. One commit, one seal, one
edited view changes the key and the next request computes. It is not a TTL and cannot serve a stale
row: same key, same inputs, same rows. What it does is turn a dashboard's fifth request for the same
fold from seconds into microseconds, on a cursor that commits a handful of times an hour.

Measured on the Lodestar allocations nest, whose dashboard's 47 distinct statements took 89 s serially
after #1183: the four heaviest are whole-history folds at 5 to 16 s each, and every one of them repeats
within the panel's refresh. A degraded answer (a table reduced by an unreadable segment, a tip that
would not scan) is never remembered, and an answer larger than a quarter of the ceiling is declined
rather than evicting everything else. `NUTHATCH_SQL_MEMO_BYTES` sets the ceiling; `0` disables it.
The memo lives inside the same RSS budget as everything else - 64 MiB by default, which is why the
default is what it is and not larger.

### Maintained views

The memo helps a statement that repeats. A nest whose authored view is expensive whatever the
statement (a join-heavy view over the whole history, paged or filtered differently by each caller)
can instead declare that view **maintained** in `maintained.toml` (RFC-0062):

```toml
[[view]]
name = "bet"
```

The nest then answers that view from a Parquet copy of its own request-time evaluation, stored at
`maintained/<view>/<identity>.parquet` beside `segments/`. The identity is a hash of everything the
evaluation reads: the binary (its version and a digest of the executable) and the engine, the content
of `nuthatch.toml` and `views/*.sql` and the other authored inputs, the schema of the tables the view
reaches, their sealed segments and their hot rows. A copy is served only to a request whose inputs
hash to the same identity, so it cannot be stale and never differs from the view: a commit, a seal or
an edit that touches what the view reads, or an upgrade, simply finds no copy. That request answers
from the definition, at today's cost, and the copy for its inputs is built behind it. A block that
carries no rows for the view's tables changes nothing, and the copy stays current.

What it costs:

- **One build per identity**: one evaluation of the view, the work of one cold request reaching it.
  Builds run one at a time per cursor, each holding one of the cursor's `/sql` permits and the
  dataset's analytics pool while it runs, so a build is admitted exactly as a query is. A build waits
  behind requests for a permit rather than ahead of them.
- **Disk**: a copy is roughly the size of the view's rows. Each view keeps the copy just built and the
  four most recently built before it, so a reorg back to a recent state answers at once; `recent = N`
  at the top of `maintained.toml` changes the four. Copies are derived: deleting `maintained/` loses
  nothing but the time to rebuild them, and they are not published to a mirror.
- **Nothing for a nest that declares nothing.** No file, no directory, no metric, no `/ready` field.

`maintained.toml` is an authored input, so it is in the NID, and it is outside the data identity, so a
nest that declares a view still seeds from a mirror published without it. A view that cannot be
maintained refuses the nest at startup, by name, and fails `nuthatch check`: one that is not in
`views/*.sql`, one whose definition calls a volatile function such as `now()`, and in this release one
that reads an incremental entity, an offchain snapshot view, `labels` or a `{template}__children`
view, whose rows the identity does not cover yet. A historical read (`as_of`), a declared query and
`/explain` always answer from the definition.

`/ready` carries a `maintained` list, one entry per view with its copies on disk, their bytes, the
requests it answered from a copy (`hits`) and from the definition (`fallbacks`), its builds, build
failures, the last build's duration and the last error. `/metrics` has the same per nest and view as
`nuthatch_maintained_*`. A view whose fallbacks keep rising while its builds do not is one whose
inputs change faster than it can be built; it is answered exactly as before, just not faster.

## What a nest costs at tip

Capacity above is about RAM. This section is about a different bill: **RPC requests**, which is what
your provider actually charges for, and which does not stop after backfill - a nest following tip
keeps paying it for as long as it runs. "Be your own indexer" does not mean this cost disappears; it
means you are the one who sees it.

**Measured on our own reference deployment**
([#750](https://github.com/nuthatch-org/nuthatch/issues/750), audited 2026-08-22): four nests, one
week, **~11.8M RPC requests** against **~100 HTTP requests served** (the sum of the table below) -
roughly **118,000 RPC requests per HTTP request answered**. Only `graph-staking-nest`'s figure was
checked against the auditor's own `/metrics` probes and corrected down, from a raw 40 to **~39
external requests over 7.2 days** (about five a day) against its unchanged 3,954,332 RPC requests;
the other three nests' counts are as directly measured and may still include some of that same probe
traffic. So ~100, and the ~118,000:1 built on it, are if anything an understatement of the true RPC
cost per real request, not an overstatement.

| Nest | Role | RPC requests | HTTP requests served | Window |
|---|---|---:|---:|---|
| `graph-staking-nest` | Lodestar delegation feed | 3,954,332 | ~39 (corrected; excludes audit probes) | 7.2 days |
| `graph-gns-nest` | Lodestar developer-activity | 3,952,456 | 28 | 7.2 days |
| `horizon-nest` | Lodestar Oracle; paid Alchemy state RPC | 1,110,323 | 1 | 7.2 days |
| `doudouchain-v2-nest` | labelled *temporary*, 3 entities, 98 MB on disk; **stopped 2026-08-22** | 2,806,035 | 32 | 5 days |

The fourth row, explicitly labelled *temporary*, was stopped on the board's instruction once the
audit surfaced it: 2.8M RPC requests over five days to hold three entities. What remains running is
**~9M RPC requests a week** across the first three nests, and the audit's own conclusion about that
remainder is that none of it is waste - it is load established, not assumed, to be necessary (next
section).

### Why: `block_timestamps` is a header round trip, every block

The mechanism is the one already described under [Configuration
surface](#configuration-surface): a timestamp lives in the block header, not in the log
`eth_getLogs` returns, so serving `block_timestamp` costs one extra `eth_getBlockByNumber` per
distinct block (RFC-0029 §4). That cost does not end when backfill does - a nest at tip pays it again
on every new block, indefinitely.

**Since 3.11, only on a node that does not say.** Current execution clients put `blockTimestamp` on
every log (execution-apis, 2025), and nuthatch now takes the timestamp from there and fetches a header
only for a block whose logs lack it. Checked 2026-09-24 on Alchemy's Ethereum, Sepolia, Base, Arbitrum
and Arc endpoints and on the public Sepolia, Base and Arc ones: all carry it, and it matches the
header. The same 20,000-block Sepolia backfill paid **4,444** `eth_getBlockByNumber` on 3.9.0 and
**34** after, about 89,600 CU against 1,300, and sealed byte-identical segments. The headers left are
the poll loop's own, described below.

Arbitrum produces about 345,600 blocks a day. `graph-staking-nest` averaged **~549,000 requests a
day** over the audit window - the right order of magnitude for a header fetch per block plus its log
polling on top.

Both Lodestar panels turned out to need the column, confirmed by reading the app's own SQL rather than
assumed: `graph-staking-nest` filters on `block_timestamp` for a "last seven days" delegation view,
and `graph-gns-nest` uses it as the entity's `createdAt` for a weekly publication trend. So the column
stays on for both - not because it was left at its default, but because each nest's actual consumer
asked for it. That is a decision made against your own consumers, not a recommendation this page is
making either way; see the `block_timestamps` guidance under [Configuration
surface](#configuration-surface) for how to decide it for a new nest.

### What that costs against a priced endpoint

None of the request volume above was billed: three of the four nests run against
`arb1.arbitrum.io`, the same class of free public endpoint the [README](../README.md) already flags
as "rate-limited and shared" and "not fine for real work." `horizon-nest` is the one exception, on
paid Alchemy - 1.1M requests to serve a single HTTP request over the audit window, with no invoice
figure quoted for it in #750.

Pricing the steady-state load against a metered endpoint (e.g. Alchemy), for a cursor polling every ~2 s,
the default before 4.15.2. Since 4.15.2 a cursor polls every 5 minutes unless told otherwise, and the
polling terms below shrink by a factor of about 150; the next section has the measurement.

- **Block headers** (`eth_getBlockByNumber`): 20 CU. On Arbitrum (~4 blocks/s), 345,600 blocks/day = ~6.91M CU/day.
- **Tip polling** (`eth_blockNumber`): 10 CU. Polling every ~2 s = 43,200 calls/day = ~0.43M CU/day.
- **Log polling** (`eth_getLogs`): 60 CU. Polling every ~2 s = 43,200 calls/day = ~2.59M CU/day.

```
Header-only baseline:
cost/month ≈ blocks/day × CU(eth_getBlockByNumber) × days/month × $/CU
           ≈ 345,600     × 20                       × 30         × $0.00000045
           ≈ $93/month

Total tip-following composition (headers + polling):
CU/day     ≈ 6.91M (headers) + 0.43M (tip) + 2.59M (logs) ≈ 9.93M CU/day
cost/month ≈ 9.93M CU/day × 30 days × $0.00000045/CU ≈ ~$134/month
```

`eth_getBlockByNumber` at 20 CU, `eth_getLogs` at 60 CU, `eth_blockNumber` at 10 CU, and $0.45 per million CU for the first 300M CU/month, are Alchemy's
own published pay-as-you-go rates, checked 2026-08-22. Sources:
[compute unit costs](https://www.alchemy.com/docs/reference/compute-unit-costs),
[pricing](https://www.alchemy.com/pricing).

`nuthatch_rpc_methods_total` exposes method-labelled counters (e.g. `nuthatch_rpc_methods_total{method="eth_getBlockByNumber"}`), allowing operators to multiply each method by their provider's compute-unit schedule to compute exact invoices. `nuthatch_rpc_requests_total` tracks total outbound HTTP requests / batch envelopes.

Under the former two-second cadence, this computation put a nest at tip on Arbitrum at **~$134/month** against a paid provider (with ~$93 of that being the header fetches). It is a computation, not a measurement, and it no longer describes the default: the cadence has been five minutes since 4.15.2 (below). The reference deployment itself paid nothing for it, because it ran against a free endpoint.

**Measured against a paid endpoint, 2026-09-06** ([#1173](https://github.com/nuthatch-org/nuthatch/issues/1173)):
the allocations nest on the Lodestar box, at tip on Alchemy, over 45 seconds - 268 `eth_getBlockByNumber`,
61 `eth_getLogs` and 84 `eth_blockNumber` a minute, **~9,900 CU a minute, ~430M a month, roughly $185**.
The computation above had the shape right and the attribution wrong. Headers are bought only for blocks
that produced a kept row (#765), and of that day's 345,600 Arbitrum blocks **95** did. The header per
block is the **poll loop's own**: a reorg check on every two-second poll, then a checkpoint hash and a
`finalized` probe on every committed window. The rows were a rounding error; the cadence was the bill.

### Turning the dial: `--poll-interval` and `--finality-only`

That is why the dial is on the cadence ([RFC-0040](rfcs/0040-the-freshness-dial.md) §3, knobs 1 and 2).
Both are `nuthatch dev` flags, never `nuthatch.toml` fields: how often you ask is not what the nest is,
and two nests differing only in cadence hold identical rows under one content address.

```sh
# The default since 4.15.2: same rows, up to five minutes later, for roughly a hundredth of the
# requests of a two-second cursor.
nuthatch dev --dir .

# Follow the tip closely, and pay for every poll.
nuthatch dev --dir . --poll-interval 2s

# Never index past the chain's finality boundary: nothing you hold can reorg.
nuthatch dev --dir . --poll-interval 5m --finality-only
```

- **`--poll-interval <DURATION>`** (`5m`, `1h`, or bare seconds) is how long a caught-up cursor waits
  before asking for the tip again. Unset, it is **5 minutes** (since 4.15.2; before that, the chain's
  block time, never under 2 s), so a new row can take up to five minutes to appear. Pass a shorter
  interval for a nest whose readers need the tip closely. Polling faster than blocks arrive finds
  nothing new and is still billed. Every poll costs a tip call and, when a window commits,
  a reorg check, a checkpoint and a `finalized` probe, whether or not a block carried an event. At five
  minutes the allocations nest above drops from ~9,900 CU a minute to the order of **100** - a few
  dollars a month - and holds exactly the same rows. Match it to your consumers: a dashboard on a
  five-minute cron cannot see the difference between a two-second cursor and a five-minute one.
- **`--finality-only`** caps the cursor at the chain's finality boundary instead of the tip. Nothing it
  indexes can be reorged, so the reorg check stops once the hot store holds no unfinalised row, and
  the hot store only ever carries rows waiting to seal. On Arbitrum the `finalized` tag runs roughly
  fifteen to twenty minutes behind the tip; that lag is the price, and it is deliberate.

**Nothing about this is silent.** `/ready` carries a `freshness` object - `{"mode": "tip" | "finality",
"poll_interval_secs": N, "poll_interval_source": "block_time" | "flag"}` - and `lag_blocks` is then
the distance you chose. `block_time` means the interval was defaulted rather than flagged. Its stall thresholds scale with the interval (at least three intervals), so a quiet
five-minute cursor is not reported as a dead one, and a dead pool is still reported inside a
quarter of an hour.

**What does not change.** The rows, the decode, the sealing, and a segment's content address, which is
a function of its block range and rows alone. A slower cursor returns the same data later; it never
returns a substitute. Backfill is unaffected - the dial only applies once the cursor has caught up.

---

## Configuration surface

**Files:** `mounts.toml` (chains, mounted nests, budget), `nuthatch.toml` per nest (contracts, events,
factories, flags, webhooks, alerts), `semantic.toml` per nest (descriptions for the AI and
SQL surfaces). Full key reference:
[`config-reference.md`](../skills/nuthatch-builder/config-reference.md).

**Environment:**

| Variable | Purpose |
|---|---|
| `NUTHATCH_ADMIN_TOKEN` | when set, required for the admin surface on every bind, localhost included; needed to serve it at all off-localhost; presented as `?token=` or `Authorization: Bearer` |
| `NUTHATCH_SQL_MEMO_BYTES` | ceiling on the analytical memo's remembered rows, in serialized bytes (default 64 MiB; `0` turns it off). See *The analytical memo* under capacity and sizing. |
| `NUTHATCH_CALL_BODY_CONCURRENCY` | block-body batches (20 blocks each) fetched at once for `top_level_calls` (default 4, ceiling 10). Memory stays one 200-block chunk of bodies whatever the value. On `--seal-direct` it multiplies with `--concurrency`, since each window fetches its own bodies. |

**Runtime flags that matter operationally** (`dev`; `bench backfill` shares `--rpc`, `--seal-direct`
and `--concurrency`):

| Flag | Use |
|---|---|
| `--listen` | bind address. Defaults to `127.0.0.1:8288` |
| `--rpc` | override configured endpoints without editing config. Repeatable. Single-chain runtimes only (ambiguous once a runtime spans chains) |
| `--rpc-fallback` | endpoint(s) asked only while every other endpoint is failing. Repeatable. Put a paid key here behind free endpoints and it bills only for what they could not answer. Otherwise endpoints share the load round-robin, so a paid key in `--rpc` takes its share of every call. Single-chain runtimes only |
| `--bloom-check [N]` | for every block a window's `eth_getLogs` answer holds no log for (all of them when it comes back empty), read the header `logsBloom` and, if one allows a log of this nest, ask again over those blocks (up to N times, default 2, backing off 200 ms and doubling, on another endpoint when the pool has one). Foreground single-nest `dev` checks the newest 8 blocks by default. Pass 0 to disable or pass a positive N to check all windows. Detached `dev` checks only with a positive N or the bare flag. See [Checking an answer against the bloom](#checking-an-answer-against-the-bloom) |
| `--history-source xatu` | **Since 5.24.2.** Read old logs and block timestamps from ethPandaOps' public Xatu Parquet, the RPC for the tail and anything it lacks. Ethereum mainnet only; off unless named. No checksum is checked on the files; two blocks per file are spot-checked against the RPC, a sample only. [Details and trust limit](history-from-xatu.md#log-content-the-trust-model) |
| `--seal-direct` | backfill finalised history straight to Parquet, bypassing the hot store. Prerequisite for `--concurrency`; the storage path alone is not a speedup. Current figures: [benchmarks.md](benchmarks.md) |
| `--concurrency` | concurrent window fetches during seal-direct backfill. 8-16 against your own node; low on rate-limited public RPC |
| `--window` | the widest `eth_getLogs` block range nuthatch asks for, and where its adaptive window starts. Without it the window starts at the chain default and grows over empty ranges (to 100,000 blocks for a log-only nest); with it no request is wider than this, though it still shrinks when a provider refuses a range. Set it to your provider's range cap, or high (50k) for a *sparse* contract |
| `--backfill N` | index only the last N blocks (recent-history mode). Applies only to a nest with no blocks yet; an existing store resumes where it stopped and the flag is ignored |
| `--no-admin` | remove the admin UI routes entirely. Use it when you front your own dashboard |
| `--fail-fast` | exit on first fault instead of quarantining. For CI and operators who prefer fail-stop |

**`block_timestamps` - decide it at `init`, because you cannot change it later.**

Every table carries an implicit `block_timestamp`, and fetching it is the single most expensive thing
a backfill does: timestamps live in the block header, which `eth_getLogs` does not return, so they
cost a separate `eth_getBlockByNumber` per distinct block. On the workloads we measured that is
roughly **85% of backfill wall clock** (RFC-0029 §4). `nuthatch init --no-timestamps` drops the column
and stops paying for it. Since 3.11 that cost is gone on any node that returns `blockTimestamp` on
its logs, which every endpoint we checked does (see *What a nest costs at tip*), so check yours before
giving up the column. One public endpoint, `arb1.arbitrum.io`, returns the field as `0x0` on every
log; since 4.10.1 a window holding a block whose timestamp is missing or zero is refused and retried,
against another endpoint where the pool has one, rather than stored (#1911). Such a node costs
retries, never wrong rows.

Read the next paragraph before you reach for it.

This is **not a tuning flag**. Turning it off removes a column from every table, which is a breaking
change for anyone querying it, and it changes the bytes of every sealed segment - segments are
content-addressed, so a nest that switches **cannot reuse its own history and must re-index from
scratch**. For an existing nest, "faster backfill" and "re-index everything once" largely cancel out.
The win is real, but it is a **new-nest** win.

Because of that, the runtime enforces it rather than trusting the file. A nest that has already
indexed refuses to start if the declaration disagrees with its stored data, and a timestamp-free nest
is stamped `schema_version = 2` so an older nuthatch refuses it outright instead of quietly indexing
timestamps into a store built without them. Changing your mind means a *new* nest, served alongside
the old one until its consumers move - the ordinary breaking-update path (RFC-0020 slice 3).

A nest that indexes timestamps stays `schema_version = 1` and is readable by 0.8.x, so nothing about
this affects you unless you opt in.

**When it is clearly right:** you know every consumer, none of them ask a time-series question, and
you are standing up a new nest over a long history. **When it is clearly wrong:** anyone might want
"per day" or "per hour" later. Blocks give you ordering; only timestamps give you time. If you are
unsure, keep them - the default is on for a reason.

**`block_timestamps = "null"` - keep the column, never buy a header for it (#3065).** On a node whose
`eth_getLogs` carries no `blockTimestamp` (XDC's public RPC, for one), the default costs one
`eth_getBlockByNumber` per block that holds a matching log, which on a dense history is most of a cold
start. `nuthatch init --null-timestamps` keeps `block_timestamp` on every table and leaves it `null`
on every row, even where the node did stamp the log: which endpoints stamp varies, and a nest's
stored rows must not depend on which one answered. No header is fetched to *stamp* a row, so a
backfill buys none for that (a nest with canonical `[[calls]]` still reads a header per window to
check each call's block hash). Tip-following still reads one header per unfinalised block that holds a row, as
every nest does, to check the block's hash against reorgs. Rows are never stamped: nothing fills a
null later - sealed segments are immutable - and `/at` (and `at_time` on `/sql`) refuses on such a
nest, naming the mode. Join on `block_number` when you need time. If your endpoints do stamp their
logs, use the default instead: it takes the timestamp from the log and buys no header for it. Like
`--no-timestamps` it is an init-time declaration: it is `schema_version = 2`, a nest that has indexed
refuses to switch to or from it, and an eager or timestamp-free nest's `nuthatch.toml`, sealed bytes
and content addresses are exactly what they were before `"null"` existed.

**Secrets.** Private RPC URLs and webhook HMAC secrets live in the nest's `nuthatch.toml`. The rule
(RFC-0019 §4) is that secrets never go into a published bundle - so keep the directory `0700` and
owned by the service user, and never publish a bundle built from a config carrying a credential.

In **scaled** mode, per-nest secret injection at mount time is built (RFC-0022 §5): secrets live in the
control plane and a worker receives only those of the nests it is actually assigned. The interface is
write-only - you can list which keys exist and never read a value back - and rotating one changes no
bundle hash, so it neither invalidates segment reuse nor forces a re-index.

---

## Checking an answer against the bloom

A lagging RPC can answer `[]` for a block that holds logs or return the earlier blocks' logs while silently leaving out the newest block. Foreground single-nest `nuthatch dev` checks the newest eight blocks at the observed head and re-asks up to twice. Use `--bloom-check 0` to disable the check. Pass `--bloom-check` to cover all windows, including backfill, with two re-asks. Detached `dev` requires the flag to enable checking.

```
nuthatch dev --bloom-check
```

For each checked block the answer holds **no** log for, nuthatch fetches the header and tests its `logsBloom` for the nest's addresses and event topics. A bloom has no false negatives, so if none matches those blocks hold nothing for certain and nothing more happens. If some block's bloom matches, those blocks are asked again, over the span of the ones that matched, up to N times (`--bloom-check 3` for three), after a pause of 200 ms that doubles each time, and on an endpoint other than the ones that already answered when the pool has one. A re-ask that returns a log in one of the matching blocks is merged into the answer, duplicates dropped, in block and log order (the log line says so, at `warn`), and matching blocks still without a log are asked again while re-asks are left.

A bloom also has false positives: a sparse address tests positive in about a quarter of the blocks it has nothing to do with. So an answer still without a log in those blocks after N re-asks is **accepted** as it came, and counted: the first one and every hundredth after it logs an `info` line starting `bloom check:` with the running total.

What it costs, per window: one `eth_getBlockByNumber` per checked block the answer holds no log for, in batches of at most 800, and, if a bloom matched, N more `eth_getLogs` plus the backoff. A window with a log in every block costs nothing; a two-block tip window with one block's logs costs one header. A sparse contract has mostly empty windows, and wide windows make the header reads many.

Limits: only `nuthatch dev` on a single nest reads the flag, and a runtime directory refuses it; on a pool of one endpoint a re-ask goes to the same endpoint.

## Running an unlisted EVM chain

Ethereum mainnet, Arbitrum One, Base, BSC, Polygon, Gnosis, Optimism, Monad and Robinhood Chain are **built in**:
keyless public endpoints, a tuned
`eth_getLogs` window, chain-appropriate finality, and bytecode probing so `init` can detect which of
them a contract lives on.

**Any other EVM chain also works** - it just has to be configured by hand. Teams have run nuthatch on
World Chain (`480`) and Base Sepolia (`84532`) this way. The split is worth knowing exactly:

| Command | Unlisted chain? |
|---|---|
| `dev`, `sql`, `bench` | **yes** - chain-agnostic, falls back to defaults |
| `init`, `add` | **yes, with `--rpc`** - `--chain <any-name> --rpc <url>` reads the chain id from the endpoint; ABI resolution is still Sourcify/Etherscan-gated, so pass `--abi` for an unverified contract |

So the working recipe is `nuthatch init 0x… --chain <name> --rpc <url> --abi ./abi.json`, or write
`nuthatch.toml` yourself, vendor the ABI, and run.

```toml
[nest]
name = "my-nest"
chain = "world-chain"        # any label you like - it is not looked up for an unlisted chain
chain_id = 480               # MUST match what your endpoints report; verified at startup
rpc_urls = ["https://your-endpoint.example"]
schema_version = 1

[[contracts]]
alias = "router"
address = "0x…"
start_block = 1234567        # no bytecode probing here, so supply it yourself
abi = "abis/router.json"     # vendor the ABI by hand; Sourcify/Etherscan lookup is chain-gated
events = ["Swapped"]         # optional allowlist
```

Then `nuthatch dev --dir .` as usual. Everything downstream - decode, sealing, `/sql`, views, MCP,
runtimes, bundles - is chain-agnostic and behaves exactly as it does on a built-in chain.

**Two caveats that are easy to miss:**

1. **You inherit default finality and window.** An unlisted chain gets `Depth(64)` finality and a
   **20-block** `eth_getLogs` window, because nuthatch has no per-chain policy for it. Depth-64 is the
   Ethereum-L1-shaped assumption; if your chain finalises differently - a fast L2, or one with deeper
   reorgs - that default is a guess, and the conservative direction is *deeper*. The 20-block window is
   deliberately small: it grows over empty ranges, but a long backfill starts slowly. Start it wider
   with `--window` (a sparse contract can often take 50000), which is also the widest range nuthatch
   will then ask for, so keep it within your provider's range cap.
2. **`chain_id` is enforced.** Every endpoint in `rpc_urls` is checked against it at startup and a
   mismatch is refused, because indexing against the wrong chain corrupts state silently. Get the id
   right and the pool stays honest; get it wrong and nuthatch tells you immediately rather than three
   days into a backfill.

If you are running an unlisted chain in anger, say so - a chain with real usage is a candidate for the
built-in registry, which is where the tuned window and finality policy come from.

### Monad: a depth of eight, and why it is not the tag

Monad (chain id `143`) ships with `Depth(8)`: the seal boundary is eight blocks behind tip, about
2.4 s. The `finalized` tag sits one block behind tip and is irreversible without a hard fork, so
this is not a reorg margin - it is an **execution** margin. Monad executes a block up to three blocks
after consensus finalises it, and a probe that reads logs for a block finalised but not yet executed
would get an empty list, indistinguishable from an empty block. Every probe on 2026-09-03 found
receipts complete at `latest`, but eight samples are not an invariant, so eight blocks buys the margin
instead. Do not raise the depth by analogy with an L2 - anything past `finalized` is final - and do not lower
it to the tag by analogy either. The soak RFC-0051's addendum asked for ran on 2026-09-04: 24 hours,
three endpoints, 648,532 reads of `finalized` and its receipts, zero short answers, and the boundary
still stays at eight, because the tail refetch covers two blocks of a three-block execution deferral
and a day of clean reads is evidence about three endpoints rather than a runtime guarantee (RFC-0051
addendum item 16).

Three things to know before a Monad backfill, all measured on 2026-09-03:

- **The shipped window is 100 blocks**, the documented cap on `rpc.monad.xyz`. Monad blocks are
  dense - the busiest contract that day carried 77 logs per block - so on a busy address it is the
  result cap you hit, and `nuthatch doctor --address <it>` recommends 40 across the pool. Alchemy's
  `rpc1.monad.xyz` serves 640 address-filtered on its own.
- **No shipped endpoint keeps historic state.** All three serve logs and blocks from block 1, so a
  from-genesis backfill of events works. A pinned `[[calls]]` at an old block (RFC-0023) fails with
  `Block requested not found` and needs an archive endpoint: `init ... --chain monad --rpc <url>` or
  `dev --rpc <url>`, either of which makes your endpoint the whole pool (the built-in name is still
  used for the seal depth and window; only the chain id is never looked up over `--rpc`).
  `rpc-mainnet.monadinfra.com` keeps state but refuses JSON-RPC batches, so it is not listed.
- **`init` cannot detect a deployment block.** That probe is `eth_getCode` at old heights, which is a
  state read, so on the shipped endpoints it reports `deployment block undetected` and the backfill
  starts from a tip offset. Set `start_block` in `nuthatch.toml`, or pass `--backfill <blocks>`, for
  the history you actually want; at 300 ms a block a day is 288,000 blocks.
- **Alert on tip lag in seconds, not blocks.** At 300 ms a block, twenty blocks behind is six seconds.

### Robinhood Chain: Arbitrum's policy, one endpoint, and a rate limit per second

Robinhood Chain (chain id `4663`) is an Arbitrum Nitro L2 and ships with Arbitrum One's policy:
`FinalizedTag`, sealing at the node's `finalized` tag, which ran about twenty minutes (12,000
blocks) behind tip on 2026-09-04. The `safe` tag is served too and runs about seven minutes closer;
nuthatch has no `safe` policy, so it does not use it, and the difference is latency rather than
safety. The fallback depth, which only runs on an endpoint that stops serving the tag, is 15,000
blocks: this chain does ten blocks a second, so a depth copied from a slower chain would sit inside
the unfinalised window.

Three things to know, measured on 2026-09-04:

- **One shipped endpoint, `rpc.mainnet.chain.robinhood.com`, and it throttles per second.** It
  serves a 640-block address-filtered window on the busiest token and a batch of 5, and it answers
  the archive probe with HTTP 429. Hit it hard and every call is 429 for a while: a `doctor` run
  straight after a sampling pass read a window of 40. The shipped window is 320. For a backfill in
  anger bring `--rpc` at a keyed provider; the two other keyless hosts that answer the chain id
  cannot back a nest (one lacks `eth_blockNumber`, the other wants an archive token).
- **Timestamps are what the throttle bites on.** The endpoint's batch limit is 5, so a 320-block
  window's `block_timestamps` fetch is 64 batch calls, and the per-second limit answers most of
  them 429: a keyless `dev` with timestamps on spent two minutes retrying its first window and
  indexed nothing. The same nest scaffolded with `init --no-timestamps` backfilled 2,000 blocks
  (23,953 USDG transfers) in 16 s with not one 429. So the zero-setup demo on this chain is
  `--no-timestamps`; timestamps want a keyed endpoint, whose batch limit is not 5 - the same
  nest with timestamps on, `dev --rpc <Alchemy>`, did 2,000 blocks in 14 s at 2,286 events/s. One
  thing to know about those timestamps: at ten blocks a second, about ten blocks share each
  one-second `block_timestamp`, so it orders blocks only to the second.
- **The tag policy was exercised, not assumed.** The keyless nest above, left following, sealed
  its first two cuts at the `finalized` tag inside 25 minutes (40,014 rows, `nuthatch_reorgs_total`
  0), the delay being the tag's own lag past the nest's start block plus the 20,000-row batch.
- **Keyless `init` works where Sourcify does.** USDG and WETH, the two busiest contracts, are
  verified through their proxies. The Stock Tokens (`MSTR`, `AMC`, `SPY`, ...) are 283-byte proxies
  that are not, and the explorer's Blockscout API sits behind a Cloudflare challenge, so it is not
  wired as a keyless source. A Stock Token is an ERC-20: `--abi` with the standard ERC-20 ABI
  indexes its transfers, and that is the ABI nobody needs to fetch.
- **The chain is busy.** About 148 logs a block from three thousand emitters, and a window of 320
  blocks on a busy token sits under the endpoint's 10,000-log result cap with room; on a busier one
  the chunker narrows from the refusal, which the endpoint states in words.

### Arbitrum's L1 block: `[extract] l1_blocks`

Every Arbitrum Nitro header (Arbitrum One, Robinhood Chain) carries `l1BlockNumber`, the Ethereum
block the L2 block was sequenced against. A contract that counts in L1 blocks, the Graph's
`EpochManager` being the case that asked for this (#1839), needs it to place an event, and the log
does not carry it.

```toml
[extract]
l1_blocks = true
```

This adds one table, `l1_blocks`: a row per block that carries a row of this nest, with
`block_number`, `block_hash`, `block_timestamp` (when the nest has timestamps) and `l1_block_number`.
A view joins it on `block_number` and `block_hash`:

```sql
SELECT e.*, l.l1_block_number
FROM staking__allocation_created e
JOIN l1_blocks l USING (block_number, block_hash);
```

It costs one header per block that carries a row, the header the timestamp comes from when the logs
do not carry one, and nothing for the blocks in between. `[extract] blocks` keeps the same column on
every block, at a header for every block in the window, and the two are refused together: if a nest
already has `blocks`, read `blocks.l1_block_number`. Off by default, and off changes nothing: no
table, no header, the same segments. It is refused on a registered chain that does not report the
field, and on an unlisted chain a header without it refuses the window rather than storing 0. Like
`blocks`, turning it on for a nest that has already indexed is refused at startup, because the
history it would cover has no rows; index a new nest instead.

---

## The service surface

Per-nest routes. In a runtime they are prefixed: `/<name>/sql`, `/<name>/tables`, and so on.

| Route | Purpose |
|---|---|
| `GET /` | summary: nest identity, heights, table count |
| `GET /health` | liveness. `200 "ok"` while the process serves |
| `GET /ready` | readiness. Per-nest: `503` if quarantined, the source stops answering, the cursor stops advancing (`wedged`), or the seal stops advancing (`tip_seal_stalled`, 3.6.1) or fails on every attempt for 15 minutes (`seal_faulted`), or a quarantined provisional tail has stopped it (`integrity.seals_stopped`) |
| `GET /metrics` | Prometheus text exposition |
| `GET /tables`, `GET /table/{name}` | schema and recent rows, merged hot and cold; `"degraded": true` and the table in `degraded_tables`, as on `/sql`, when the sealed rows could not be read |
| `GET /schema` | the full data model |
| `GET /sql?q=…`, `POST /sql` | read-only analytical SQL over hot and sealed data; `POST` takes `{"q": "…", "max_rows": n}` as its body and answers exactly as `GET` does; `at_block=N` or `at_time=<unix seconds>` answers over the facts as they stood then, placed as `/at` places a time, with authored entities left out because they hold only the present (#2942); the answer carries `cached`, `degraded`, `tip_unavailable` and a `provenance` block (`as_of`, `sealed_through`, `first_indexed`, `history_from_deployment`, `nid`, `registry_hash`; the two lower-bound fields are the ones `/ready` and `GET /` carry). With `Accept: application/vnd.apache.arrow.stream`, or `format=arrow` in the query or the body, the rows come back as an Arrow IPC stream and the rest of that envelope as JSON in the `x-nuthatch-answer` header, under the same caps (RFC-0079); a refusal is JSON either way |
| `GET /explain`, `POST /explain` | binds caller-supplied SQL without running it (`valid`, `note`); guarded like `/sql` |
| `GET /diff` | what happened in a range (`from`, `to`), a `block`, or a `tx` with its `block`: the document `nuthatch diff --format json` prints, or `format=text`/`markdown`; `flow=true` for the token flow. One `/sql` permit per diff, `/sql`'s hot-row ceilings and its 30 s budget; refused on a mount whose `sql` mode is not `open` (RFC-0071). A diff whose read passes 500,000 distinct (token, from, to) edges is refused. An address-history nest under `nuthatch dev` serves the same route over its watched addresses' rows, read from one snapshot of its store, under the same permit count and 30 s budget; a directory of chains serves none |
| `GET /queries`, `GET /q/{name}`, `POST /q/{name}` | the mount's `sql` mode (`open`, `allowlist`, `deny`) and its declared queries (RFC-0034), and one of them by name; `POST` takes the arguments as a JSON object. `Accept: application/vnd.apache.arrow.stream` answers in Arrow as `/sql` does; there is no `format=arrow` here, since the query string carries the query's own parameters |
| `GET /derived`, `GET /derived/{entity}`, `GET /derived/{entity}/{key}` | authored incremental entities (RFC-0041): the list with its head, one relation, one row |
| `GET /ipfs/gave-up?limit=100` | the `[[ipfs]]` documents the nest stopped trying to fetch, in block order |
| `GET /entities`, `GET /entity/{id}` | entity point-reads, transparently across the hot/cold seam |
| `GET /balances`, `GET /balance/{address}` | the derived IVM balance view |
| `GET /exposure/{address}`, `GET /flags` | compliance surfaces (RFC-0008) |
| `GET /at?time=<unix seconds>` | where the nest stood at a time (#2941): `block`, the newest block at or before it the nest holds a timestamp for, and `next_block`, the oldest after it, which proves the nest indexed past it. Its state at the time is its state at `block`; `exact` says the two are adjacent, `final` that `next_block` is sealed. Refused (409) for a time not yet indexed past, or before the first stamped block of a nest whose history does not start at deployment; 422 for a timestamp-free or null-timestamp nest |
| `GET /nest` | nest identity and registry hash, and the `undecoded` block `/ready` also carries |
| `GET /shape` | capability probe: what this nest can answer (drives adaptive MCP) |
| `POST /mcp` | MCP over Streamable HTTP: the query tools of `nuthatch mcp`, never the authoring ones; see [the AI section](#ai-point-a-coding-agent-at-your-data) |
| `POST /rpc` | off by default; see [using a nest as a wallet's node](#using-a-nest-as-a-wallets-node) |
| `GET /_admin/`, `/_admin/events`, `/_admin/config`, `/_admin/storage`, `/_admin/requests` | admin UI (eight tabs since 4.2.1), its event stream, the authored files and limits as JSON with every URL cut to scheme and host and every secret withheld, the sealed catalogue per table (`?table=` for one table's segments), and the last 256 requests served (`?since=<seq>` for those after one): route template, the declared query or entity name when the nest knows it, status, milliseconds and bytes, never SQL text, a query string, a path value or a client address, and not the monitoring reads (`/`, `/health`, `/ready`, `/metrics`, `/_admin*`). Token-gated off-localhost; removable with `--no-admin` |

### Using a nest as a wallet's node

`NUTHATCH_NODE_RPC=1 nuthatch dev` adds `POST /rpc` (`/<route>/rpc` on a runtime), which a wallet app
can be given as an ordinary JSON-RPC node, such as `http://127.0.0.1:8288/rpc`. It is **not an archive
node**: nuthatch holds no EVM state, so calls, balances, transactions and receipts come from your RPC,
and a client that labels the endpoint "archive" is reporting that RPC's answer.

`eth_getLogs` is answered from the nest only when all of these hold. Otherwise the whole request is
forwarded, never answered in part:

- the filter names only addresses listed in `[[contracts]]` (not factory children);
- it has a topic0, and every listed topic0 is a stored event of every listed address;
- `fromBlock` and `toBlock` are numbers (or `earliest`) inside what the nest has indexed. `latest` and
  other tags, an omitted bound and `blockHash` are forwarded;
- the events carry no array or tuple outside an indexed position;
- no log has failed to decode in this store;
- the answer fits the limits `/sql` runs under.

Every other method goes to the nest's RPC unchanged (`dev`'s `--rpc` and `--rpc-fallback` included),
single or batched, up to 100 per batch (in a batch that is partly answered here, the rest are forwarded one at a time). Each request logs `node rpc: local` or `node rpc: forwarded`
with its method and range, and counts in `nuthatch_node_rpc_requests_total{route=...}`.

A local answer has two limits:

- `topics` and `data` are not stored. They are re-encoded from the decoded values in canonical ABI
  form, so a contract that hand-writes a non-canonical log gets the canonical one back.
- `transactionIndex` is present only where the source that was indexed gave one, and omitted otherwise.

A store indexed by an earlier version did not record decode failures. If `/nest` has ever shown an `undecoded`
count for it, re-index it before relying on local answers.

Only loopback peers are served, and a request carrying `Forwarded` or `X-Forwarded-For` is refused
(a proxy that adds neither is not detected). `NUTHATCH_NODE_RPC=all` serves anyone who can reach the port, **which
lets them spend your RPC allowance**, so put your own authentication in front. A request whose `Origin`
is a web page on another host is refused, and a mount whose `sql` mode is not `open` serves no `/rpc`.

**Answers in Arrow** (RFC-0079). JSON is the default and is unchanged; Arrow is asked for:

```sh
curl -G localhost:8288/sql --data-urlencode 'q=SELECT * FROM weth__transfer' \
  -H 'Accept: application/vnd.apache.arrow.stream' -D head.txt -o answer.arrows
```

The body is one Arrow IPC stream (`application/vnd.apache.arrow.stream`): the schema, then the
batches, readable by pyarrow, Polars, DuckDB, DataFusion or Arrow JS. The `x-nuthatch-answer` header
is the JSON envelope less `rows`, escaped to ASCII: `columns`, `count`, `truncated`, `degraded`,
`degraded_tables`, `tip_unavailable`, `cached` and `provenance`, as the JSON answer carries them. The rows are
the JSON answer's, in the same order: decoded and encoded as `/sql` encodes JSON, an Arrow answer
equals the JSON one row for row, and a test holds that over sealed and hot rows on `/sql` and
`/q/{name}`. What differs is type, not value: 256-bit integers are the same decimal text (`Utf8`),
`bool` columns the same `'true'`/`'false'` text, and dates and timestamps keep their Arrow types where
JSON writes them as text. The caps are `/sql`'s: at most `max_rows` rows, `truncated` when another
existed, and the byte cap counts the stream. An Arrow answer neither reads nor fills the answer memo,
so `cached` is always false. On a small answer the schema makes IPC the larger of the two; on an
export of 100,000 rows it encoded about 5 times and decoded about 16 times faster than JSON (RFC-0079
§12).

**Arrow Flight SQL** (RFC-0079) is in the **flight build**, not the default binary. From 5.17.0 each
release attaches `nuthatch-flight-<target>.tar.gz` (with its `.sha256` and a provenance attestation that
`gh attestation verify` checks, as for the default binary) for the same targets, and publishes the image
`ghcr.io/nuthatch-org/nuthatch:<version>-flight`, never tagged `latest`. From source it is
`cargo build --features flight`. In it, `nuthatch dev --flight 127.0.0.1:8815` serves Flight SQL
beside the HTTP API, for a single nest and a runtime alike.

A statement is answered by the same handler as `POST /<route>/sql`, under the same guards, with the
caller's `authorization` passed on (nuthatch checks no credential on `/sql`; a gateway in front of it
may); a client names the mount with the `x-nuthatch-route` request header (absent, `/sql` at the
root, which a runtime does not serve), and the answer's envelope arrives as the `x-nuthatch-answer`
response header. `GetFlightInfo` runs nothing, so its schema is empty and `total_records` is `-1`; the
`DoGet` stream's schema is the answer's. A refusal is a gRPC status whose message is `/sql`'s JSON
error:

| `/sql` answers | Flight SQL status |
|---|---|
| `400`, `422` | `InvalidArgument` |
| `401` | `Unauthenticated` |
| `403` | `PermissionDenied` |
| `404` (no such mount) | `NotFound` |
| `429`, `503` | `ResourceExhausted` |
| `504` | `DeadlineExceeded` |

The catalogue calls `GetCatalogs`, `GetDbSchemas`, `GetTables` (with each table's schema when asked)
and `GetTableTypes` list what `information_schema.tables` holds on that route, through `/sql` like a
statement, so a bounded mount refuses them as it refuses SQL; `GetSqlInfo` names the server and says
it is read-only. Prepared statements, updates and the key and type-info calls answer
`Unimplemented`. It is a second port, so a gateway in front of the node has to route it.

**Proven with** Apache Arrow ADBC's Flight SQL driver (the Go implementation that ADBC's C, Python,
R and Java bindings load) and arrow-flight's Rust client, in CI, against the real binary serving a
runtime of two mounts: a statement's rows equal `/sql`'s value for value, the route header picks the
mount, refusals come back as above, and `GetObjects` lists each table with the columns a statement
returns (`tests/e2e_flight_clients.rs`, `tools/flight-client`). From Go:

```go
db, _ := flightsql.NewDriver(memory.DefaultAllocator).NewDatabase(map[string]string{
    adbc.OptionKeyURI: "grpc://127.0.0.1:8815",
    flightsql.OptionRPCCallHeaderPrefix + "x-nuthatch-route": "usdc",
})
cnxn, _ := db.Open(ctx)
stmt, _ := cnxn.NewStatement()
stmt.SetSqlQuery("SELECT block_number, value FROM usdc__transfer ORDER BY block_number DESC LIMIT 10")
rows, _, _ := stmt.ExecuteQuery(ctx) // an arrow RecordReader
```

Any ADBC binding takes the same two options, and a JDBC client such as DBeaver takes the header as
a URL parameter (`jdbc:arrow-flight-sql://127.0.0.1:8815?useEncryption=false&x-nuthatch-route=usdc`);
neither JDBC nor DBeaver has been run against it.

**Cost header:** a request to `/sql`, `/q/{name}`, GraphQL or a typed route that sends
`Nuthatch-Cost: 1` is answered with a `Nuthatch-Cost` header, a report of what it read and held;
[The cost header](#the-cost-header) has its format. Without the request header nothing is sent.

**Runtime root routes:** `GET /nests` (roster with live per-nest health), `GET /ready` (runtime-wide),
`GET /health`, and `GET /metrics` (the whole runtime's exposition, served before anything is mounted;
each mount's `/metrics` serves the same, except under `isolation = "strict"`, where it carries
only the series labelled with that mount).

**Runtime admin routes** (3.13.0), token-gated off-localhost like the admin UI and removed by
`--no-admin`. The full request and response shapes are in [admin-api.md](admin-api.md).

| Route | Purpose |
|---|---|
| `POST /_admin/nests` | mount `{name, nid}` as a job (`202`); `?wait=true` answers when done, `?dry_run=true` prices it |
| `GET /_admin/mounts`, `GET /_admin/mounts/{name}` | every mount job, or one: `accepted`, `fetching`, `joining`, `live`, `failed` |
| `POST /_admin/suspend/{name}`, `POST /_admin/resume/{name}` | pause a mount behind a `503`, and catch it up again |
| `POST /_admin/move/{name}` | move a name to another `nid` without a gap |
| `DELETE /_admin/nests/{name}` | unmount; `?reclaim=true` also frees the dataset once nothing mounts it |
| `DELETE /_admin/datasets/{nid}` | reclaim a dataset unmounted earlier |

### Address-history nests (RFC-0063)

A nest whose `nuthatch.toml` has an `[address_history]` table and no `[[contracts]]` watches accounts
and serves their history through an Etherscan-shaped `/api`. It runs without a SQL engine or sealing.
It exposes none of the per-nest routes above except `/health`, `/ready`, `/metrics`, `/diff` and `/shape`.
One cursor polls the chain head every five minutes unless `poll_interval` in the table or
`--poll-interval` says otherwise.

```toml
[nest]
name = "wallet"
chain = "mainnet"
chain_id = 1
rpc_urls = ["https://…"]

[address_history]
addresses = []        # seed addresses here or let clients add them through /api/watch
```

- **`GET /api`** answers Etherscan-shaped (`module`, `action`, ...), and takes the same parameters as
  a form `POST`. A range the nest has not covered answers `NUTHATCH_INCOMPLETE`, never an empty
  list, so a client falls through to its next source. A range before `start_block` or past
  `end_block`, which it never will cover, answers `NUTHATCH_UNSUPPORTED`.
  **Addresses discovered mid-run** (a tracer or wallet crawler hopping address to address): an
  address the nest does not watch answers `NUTHATCH_INCOMPLETE: ... not watched: POST /api/watch ...`.
  Watch it from this machine, then ask again; a watched address still backfilling answers
  `NUTHATCH_INCOMPLETE: ... pending: ... retry shortly`, with the block it is covered through when it
  has started. Treat both as "not yet", never as an empty history.
- **`POST /api/watch` and `/api/unwatch`** change the watched set at runtime and are accepted only on
  a loopback bind, as are the RPC-backed actions (balances, the `proxy` module), and there only from
  this machine: a loopback `Host` (or one named by `--local-host`), no proxy header (`Forwarded`,
  `Via`, `X-Forwarded-*`, `X-Real-IP` and the like), and no `Origin` or `Sec-Fetch-Site` naming
  another site. Off loopback, or for a request that is not from this machine,
  `proxy/eth_blockNumber` answers the nest's own head and a watched account's balance is still read;
  everything else that would lend the RPC is refused. Keep it on loopback unless a client needs it.
- **Host names on a loopback bind.** Every route, reads included, answers only a loopback `Host`
  or one you declare, so a page that rebinds a DNS name to 127.0.0.1 reads nothing. Behind a reverse
  proxy that passes the client's `Host`, start the nest with `--public-host <name>` (repeatable):
  that name reads watched data and changes nothing. **A nest already behind such a proxy is
  refused with 403 until it adds the flag**, and the 403 names the `Host` it saw. `--local-host
  <name>` answers a name as this machine, such as `host.docker.internal` for a client in a container on
  Docker Desktop; a browser page cannot choose its `Host`, so declaring one does not let a page in.
  One proxy no header can reveal: one that rewrites `Host` to a loopback address and adds no proxy
  header, as nginx's plain `proxy_pass http://127.0.0.1:PORT` does, is indistinguishable from a
  local process, so its callers can watch, unwatch and borrow the RPC. Configure such a proxy to
  pass the client's `Host` (and give that name to `--public-host`) or to add `X-Forwarded-For`, or,
  when you cannot be sure of the proxy, start the nest with `--write-token-env <VAR>`: the token in
  that environment variable (at least 16 characters, such as `openssl rand -hex 32`) is then needed
  as `Authorization: Bearer <token>` for watch, unwatch, the `proxy` module, tracing by hash and the
  timestamp search, from this machine too, and reads need none. The token only adds a requirement: a
  caller the rules above treat as remote stays remote with it. Without the flag, local clients
  need no token. The flag is refused off a loopback bind, where those actions are refused to
  everyone, and on an event nest or a runtime.
- **`GET /api/coverage`** lists each watched account's covered blocks per action and, between
  `start_block` and the finalized head, the ranges it does not hold, each `pending`, `stalled` (owed, but the account's backfill windows
  or the cursor are failing, with the error), `not_watched` or `never` with why, read in one store
  transaction with its `generation`, finalized head and tip. Before the first finalized head there is
  no `missing`, and `missing_unknown` says why.
  `?address=` asks for one account, watched or not; on a directory of chains the answer is per chain
  under `chains`, or one chain with `?chainid=`. `nuthatch mcp` reads it for its `coverage` tool
  ([recipe](rotki-wallets-with-claude.md)).
- **`/ready`** carries `mode: "address_history"`, `watched`, `stalled`, `stalled_backfill`, and
  `served_through`: per action family, the block up to which every watched account is answered
  without waiting, `null` before any is.
- **A directory of chains**: `--dir` pointing at a directory of address-history nests, one per chain,
  serves them all at one `/api`, routed by `chainid`. Each chain's RPCs come from
  `NUTHATCH_RPC_<chain id>` and `NUTHATCH_TRACE_RPC_<chain id>`, else from its `rpc_urls`, which such a
  nest can leave out. `POST /api/watch` and `/api/unwatch` change every chain, or only the one a
  `"chainid"` in the body names.
- **What leaves the machine**: the RPC provider sees the watched addresses in its filters. History
  stays local; the provider's view of it does not.

The full set of keys and actions, and the backfill and refusal rules, are in the builder's
[config reference](../skills/nuthatch-builder/config-reference.md), under `[address_history]`.

---

### Control-plane endpoints (scaled mode only)

| Route | Purpose |
|---|---|
| `GET /nests` · `POST /nests` · `DELETE /nests/{name}` | declare/inspect/remove desired state |
| `GET /nests/{name}/resolve` · `PUT /nests/{name}/pin` | what an endpoint serves, and pinning it |
| `GET /nests/{name}/secrets` · `PUT` · `DELETE .../{key}` | key **names** only on read; write-only values |
| `GET /workers` | live workers and their budgets |
| `GET /plan` | placement, including what cannot be placed and why |
| `GET /health` | unauthenticated, for load balancers |

The control plane **refuses to start** without `NUTHATCH_CONTROL_TOKEN`, on any bind. This is a
refusal rather than a warning because the endpoint decides what an entire fleet runs, and a localhost
bind cannot tell a local caller from a reverse proxy or tunnel ending on the same box.

## Security posture

**Bind localhost and front it.** The API defaults to `127.0.0.1:8288`. `/sql` is guarded but **not
authenticated** - the guards below bound *how much*, never *who*. Off-localhost binds log a loud
warning at startup. Put TLS and authentication in front, always.

**Host names on a loopback bind (#3002).** On a loopback bind every route answers only a loopback
`Host` (`localhost`, `127.0.0.1`, `[::1]`) or a name you declare, and refuses any other with `403`
naming the `Host` it saw. That covers `/sql`, `/tables`, `/ready`, `/_admin` and every mount's routes
in a runtime, on `dev` and `serve` alike. It keeps out a web page that rebinds its DNS name to
127.0.0.1: the visitor's browser sends the page's own name as `Host` and cannot send another.
Behind a reverse proxy that forwards the public name, as Caddy does by default, start the nest with
`--public-host <name>` (repeatable). `--local-host <name>` answers a name as this machine, such as
`host.docker.internal` for a client in a container. Forwarding headers such as `X-Forwarded-For`
decide nothing here, because a rebinding page is same-origin and may set them itself. Off a loopback
bind, `0.0.0.0` say, every `Host` is answered, as on an address-history nest: the nest is already
open to whatever can reach its address, and the gateway in front decides who that is. The published
Docker image binds `0.0.0.0` inside its container, so this check does not apply there. The
Flight SQL listener of a `flight` build (`--flight`) is not checked: it speaks gRPC, which a browser
page cannot send, so a rebinding page has no way to reach it.

> **Upgrading a loopback nest behind a reverse proxy.** A nest bound to `127.0.0.1` and reached
> through a proxy by a public name now answers that name with `403` and
> `does not answer Host <name>`. Add `--public-host <name>` to its `dev` or `serve` command, once
> per name the proxy forwards, and it answers as before. Nothing else changes: a client on the same
> machine, a nest bound off loopback and the published Docker image need no flag.

**A public nest without an allowlist is an open query engine.** Said plainly because it is the single
decision that matters here: `sql = "open"` is the default and it is the right default for a local
`nuthatch dev`, where exploration is the point - but on an endpoint strangers can reach, it means
anyone may run arbitrary analytical SQL over your disk, bounded only by the guards below. If that is
not what you want, set `sql = "allowlist"` on the mount and declare the queries it answers, or
`sql = "deny"` to close SQL entirely while the typed routes keep serving. In a `graph` build
the GraphQL routes compile a caller's filters to SQL, so either bound refuses them too. A nest whose
author ships a `queries.toml` caps every mount of it: a mount may name fewer of those queries or deny SQL,
an allowlist wider than the author's is refused, and a mount left on `open` answers exactly the
author's queries, never free-form SQL. See
[Bounding what a mount will answer](https://nuthatch-indexer.com/docs/operate/security/#bounding-what-a-mount-will-answer).

**Query guards** - node self-protection against a single runaway query or a burst, not per-caller
quotas (that needs identity a single-tenant node does not have). They bound *how much* one query
costs; they say nothing about *which* queries a nest is willing to answer, which is the allowlist's
job:

| Guard | Default | What it bounds |
|---|---|---|
| statement timeout | 30 s | a runaway (e.g. cartesian) query is interrupted mid-flight |
| max result rows | 50,000 | the Rust-side result buffer, outside the engine's own memory limit |
| max result bytes | 64 MiB | the same buffer measured in bytes, against a wide-cell `SELECT`. Past either cap the answer stops there and carries `truncated: true`, so a caller checks that field rather than trusting a `200` as complete |
| response bytes in flight | 256 MiB per process | `/sql` and `/q` bodies held while slow readers drain them, shared by every nest in the process. Past it a request is refused with `503` and counts as `busy` |
| max concurrent queries | 2 | the real DoS multiplier: a semaphore. A request over the limit waits up to **250 ms** for a permit and only then returns `503`, so a short burst smooths instead of bouncing (#1319); the wait is charged against the statement timeout, so queuing cannot extend a request's total deadline. The permit count still decides how many queries run at once. `sql_permits` in `mounts.toml`, or `NUTHATCH_SQL_MAX_CONCURRENCY`, overrides it, held to the cursor's memory split rather than to a fixed ceiling |
| max queued queries | 256 per nest | the bound that makes the wait above safe: it caps how *many* requests may be parked waiting, where the 250 ms caps how *long* each one waits. Without it a burst parks arrival-rate × 250 ms requests before any time out. Past the cap a request is refused immediately, as every over-limit request was before the wait existed. A parked request holds only its query string (≤ 16 KiB), so the worst case is roughly 4 MB per nest |
| tenant share | a reserve of `max(1, permits / 8)` on each gate for tenants holding none, and half the response bytes and of the hot-tip copies split by weight, reserved | in a runtime, each tenant label's part of its chain's gate and of the response bytes (RFC-0073 FR2). Only tenants with a query queued or running share a gate, and a tenant already holding a permit borrows only while the reserve stays free, so a newly active tenant finds a permit within the 250 ms wait unless more tenants arrive in that wait than the reserve holds (RFC-0076). Past its share a tenant is refused `429` with `"reason": "tenant_share"`; a runtime with one tenant, and a lone nest, are only ever told `busy`. Weights and caps are `[tenants.<tenant>]` in `mounts.toml`, set live by `PUT /_admin/tenants/<tenant>`; see [admin-api.md](admin-api.md#tenant-shares) |
| engine memory / threads | 512 MB / 2 (threads ceiling 16) | `analytics.memory_limit` / `analytics.threads`. Memory times the pools (the smaller of the permit count and the cursor's datasets; the permit count under strict isolation) is refused at startup, and on a live change, if it plus `ingestion_reservation` exceeds the cursor's wall. Threads are refused above 16 |
| max query length | 16 KiB | rejects absurd query strings before the planner |
| max unsealed rows scanned | 2,000,000 | the tip is materialised per query; past this the query is refused with `503` rather than served partially. The same holds past **64 MiB** of stored hot-row JSON, whichever comes first |
| hot-tip copies in flight | 128 MiB per chain gate | the stored hot-row JSON every query on one chain's gate holds copied at once, `/sql`, `/explain`, `/diff`, `/q` and GraphQL alike, measured before a row is parsed and given back when the query ends (RFC-0073 FR5). It is what the two default permits could already hold, so it adds nothing to the 2 GiB budget, and raising the permit count no longer multiplies it. A copy that does not fit now is refused `503` `busy`; one larger than the whole budget is refused as an over-budget tip. In a runtime it is divided between tenants like response bytes, and a tenant past its share is refused `429` `tenant_share` before copying |
| feed queues | 8 MiB per follower, 64 MiB per process | encoded feed bytes a writer holds queued for its followers (RFC-0073 FR1), paid from `ingestion_reservation` beside the hot-tip copies; the two together fit its 256MB floor. A snapshot is encoded in 64 KiB chunks as its read transaction iterates and waits for room, so no whole encoded copy of it exists. A follower whose queue is full when a delta, heartbeat or mount line arrives is dropped, not waited for, and reconnects for fresh snapshots; one that leaves a snapshot without room for 30 s is dropped too, which also ends that snapshot's read transaction |
| declared-query scan bound | 512 MiB | named queries (`/q/{name}`) only: source bytes the plan may read, each Parquet scan charged the widest table it can reach, plus the hot and maintained rows copied for it. Checked on the connection that runs the statement, before it is evaluated. Over the cap, or a plan that can rescan (nested-loop or delim join, recursive CTE), answers `422` |

**Narrowing `/mcp`.** A mount's `/mcp` runs each tool as a request to that mount's own routes, past any
proxy in front of it. `NUTHATCH_MCP_TOOLS`, a comma-separated list of tool names, limits `tools/list`,
`tools/call` and the prompts that name a tool to those. Unset offers every tool; set but empty offers
none. It applies to every mount of the process; `deploy/public-nests` uses it ([public-nests.md](public-nests.md)).

**Lowering the guards.** The statement timeout, row, result-byte, unsealed-row, unsealed-byte,
declared-query and queue limits above are each the ceiling, and each can be lowered for the whole
process by env: `NUTHATCH_SQL_TIMEOUT_MS`, `NUTHATCH_SQL_MAX_ROWS`, `NUTHATCH_SQL_MAX_RESULT_BYTES`,
`NUTHATCH_SQL_MAX_HOT_ROWS`, `NUTHATCH_SQL_MAX_HOT_BYTES`, `NUTHATCH_SQL_MAX_NAMED_SCAN_BYTES` and
`NUTHATCH_SQL_MAX_QUEUED`. A value above the ceiling is clamped to it with a warning; none can be raised.
In a runtime, a mount can lower them further for itself, and cap the analytics memory its statements
may run with, through `[mounts.limits]` in `mounts.toml` or the admin API; [the admin API
guide](admin-api.md#per-mount-limits) lists the fields and says how analytics memory behaves when two
mounts share a dataset. A recorded limit the process has since been lowered past is held to the
process value at boot, with a warning, rather than refusing the boot.

```toml
[[mounts]]
tenant = "acme"
alias = "usdc"
nid = "9f2c…"

[mounts.limits]
statement_timeout_ms = 5000
max_rows = 1000
```

`/sql` is **read-only and single-statement**: a query must open with `SELECT` or `WITH`, filesystem
and network table functions are refused, and `;`-stacking a second statement is rejected outright.
Rejections surface as a `4xx` or `503` and count in the backward-compatible aggregate
`nuthatch_sql_rejections_total`, and in `nuthatch_sql_rejections_total{reason=…}`. The fixed
`reason` values distinguish `busy`, `too_large`, `invalid`, `bounded`, declared-query
`admission`, `timeout`, `out_of_memory` (the engine ran out of its memory budget, still a `400`
to the caller), `tenant_share` (a runtime tenant at its own share, answered `429`), and `internal` (the engine panicked
on the statement, a fault in nuthatch answered `500`); they are the useful series for separating saturation from a caller error. A declared
query refused by its scan bound answers `422` and also counts in
`nuthatch_named_scan_refusals_total`; the bounds of those admitted are the
`nuthatch_named_scan_bytes` histogram.

**`/explain` is guarded identically.** It plans caller-supplied SQL without returning rows, but
planning still materialises the tip, so it carries the same scan cost as the query it is describing
- and therefore the same ceilings, including the unsealed-row one. An over-budget tip answers `503`
with the reason rather than reporting on sealed data alone, which would bind against a narrower
schema than a following `/sql` would see. Anywhere you bound `/sql`, bound `/explain` with it: a
guard on one and not the other leaves the cheaper-looking route as the expensive one.

**Tenants who do not trust each other: `[runtime] isolation = "strict"`** (RFC-0073 FR8). By default
every mount of one dataset shares its SQL session, engine memory pool and memo, which is right when
one operator owns every mount. `strict` gives each tenant its own of all three, holds `/sql` and the
views it reaches to a function allow-list, runs only `CREATE VIEW` from `views/*.sql`, and makes the
boot budget charge one engine pool per SQL permit. What it defends, what it does not (timing, shared
permits and CPU, the engine's own memory safety) and how it is tested are in
[`docs/security/shared-runtime.md`](security/shared-runtime.md). **The guarantee is not claimed** until
the independent review that document describes has run. The internal pass on 2026-10-28 covered
bundle extraction, query errors, engine memory and authored views. Its
[findings](security/shared-runtime.md#findings-from-the-fr8-pre-review) do not establish tenant isolation.
As of 2026-12-17 there is no independent report on record.

**Admin surface.** Every admin request needs the token, on every bind, localhost included (#2132, #2354): `NUTHATCH_ADMIN_TOKEN` when set, else the `.admin-token` file the runtime makes beside the nest. Without it the answer is `401`, whatever the `Host`. Token comparison is constant-time. `--no-admin` removes the routes entirely rather than merely gating them.

**`/metrics` and `/health` are unauthenticated by design.** Scope them to your internal network at the
gateway if you do not want them public.

**Browser front ends: `--cors` (#1318).** By default a nest sends no `Access-Control-Allow-Origin`,
so a page served from another origin cannot call it at all, and the only answer was a reverse proxy
or routing through your own server. Both are correct and both are a wall for anyone who just wants a
page to read a nest. `dev` and `serve` take `--cors <ORIGIN>`, repeatable:

```bash
nuthatch dev --cors https://app.example.com --cors http://localhost:3000
nuthatch serve --cors '*'          # any origin; fine for a public read-only nest
```

It sets allow-origin, allow-methods `GET,POST,OPTIONS` and allow-headers (mirrored, so a page may
send `Nuthatch-Cost: 1`), exposes the [`Nuthatch-Cost`](#the-cost-header) answer, and answers preflight.
`POST` is there for the GraphQL routes (`/graphql`, `/subgraphs/id/{id}`, `/subgraphs/name/…`,
present only in a `--features graph` build), which take their query in a body - a `GET`-only list would leave a browser GraphQL client
preflighting `POST`, being refused, and never sending the query. No `/_admin` path is ever
given the headers, so the flag cannot open a runtime's lifecycle routes to another origin (#1642). Values
must be exact origins **with a scheme and no trailing slash** - `app.example.com` and
`https://app.example.com/` are both refused at startup, because an `Origin` header never looks like
either and the browser-side failure is a generic CORS error that tells an operator nothing. A single
`*` may not be combined with named origins.

**What it does not do.** It grants reach, not resources: every guard in the table above still
applies, and the flag adds no authentication. A nest on a public bind with `--cors '*'` is a public
read-only API, which may be exactly what you want - decide that deliberately. Omit the flag and
nothing about the nest changes.

**Run it unprivileged.** A dedicated service user, `0700` on the nest directory, `MemoryMax` set to
the cursor budget. The binary needs outbound network to your RPC endpoints and webhook sinks, nothing
else.

**Supply chain.** Nest bundles are content-addressed; `nest load` verifies the manifest format, every
file's hash, and that the decode registry regenerated from the inputs matches the manifest. A nest
that does not reproduce its own decode registry is refused. Compliance packs are ed25519-signed
(`nuthatch pack keygen|build|verify`). Licensed `MIT OR Apache-2.0`; `cargo-deny` runs in CI.

**Per-caller rate limiting is the gateway's job, not nuthatch's.** The node cannot rate-limit by caller
because nothing it serves carries a caller identity: the data routes (`/entities`, `/sql`, `/explain`
and the rest) have no accounts and no API keys. `NUTHATCH_ADMIN_TOKEN` above is not a counter-example
- it is one shared operator credential gating `/_admin`, not a per-caller identity you could meter,
and every caller who has it is the same caller as far as the node can tell. The query guards above
bound the cost of a single request and the total concurrent analytical load; they say nothing about
how many requests a given caller may make. The concurrency semaphore releases each permit when its
query finishes. An in-process request-per-second counter with no identity would be worse than
nothing: one caller can exhaust the whole window and block every other caller until it resets,
converting an accidental poller into a service-wide outage.

For operators who need per-caller rate limiting, the right place is the reverse proxy in front:

```caddyfile
# Caddy with mholt/caddy-ratelimit (compile with xcaddy; not in the stock binary)
your-domain.example {
    reverse_proxy localhost:8288

    rate_limit {
        zone api {
            key     {remote_host}
            events  60
            window  1m
        }
    }
}
```

```nginx
# nginx (ngx_http_limit_req_module, standard in most packages)
http {
    limit_req_zone $binary_remote_addr zone=api:10m rate=60r/m;

    server {
        location / {
            limit_req zone=api burst=20 nodelay;
            proxy_pass http://127.0.0.1:8288;
        }
    }
}
```

Neither is a complete security configuration - TLS, authentication, and an allowlist belong in front
too. The rate limit is one layer of a stack, not the stack. See [The division of labour](#the-division-of-labour).

### Enabling remote admin

The admin surface always requires a token. With `NUTHATCH_ADMIN_TOKEN` unset, a localhost bind makes
one on first start (32 random bytes, hex) and keeps it in `.admin-token` in the nest or runtime
directory, readable by its owner alone, reusing it on later starts. The startup log prints
`http://127.0.0.1:8288/_admin/?token=…` for a local browser, and `nuthatch watch --dir <dir>` reads the
file itself. The file is never part of a NID, a bundle or a publish. A request without the token is
refused whatever its `Host`, so the recipes above forward nothing to the admin surface that the caller
did not authenticate. That matters: the admin surface mounts and unmounts nests, so a reachable one
behind a guessable token is full control of what the runtime serves.

To reach it remotely, choose the token yourself. Never copy a literal out of documentation, including
this page:

```sh
openssl rand -hex 32
```

Set it as `NUTHATCH_ADMIN_TOKEN`, keep the published port (Docker) or the bind (systemd) on
`127.0.0.1`, reach it through a reverse proxy with TLS, and treat the value as a credential: not in
shell history, not in a committed compose file, and not in a world-readable unit file (`chmod 600`,
or `EnvironmentFile=` pointing at a root-owned file).

Three things worth knowing first:

- **The token is required on every bind, for every request.** A proxy reaches a localhost bind from
  loopback with whatever `Host` it chooses (nginx's default is `127.0.0.1:8288`), so nothing is
  admitted on where a request appears to come from (#2354). A set `NUTHATCH_ADMIN_TOKEN` wins over
  `.admin-token`.
- **Setting a token also removes a refusal.** `nuthatch` declines to serve the admin routes
  off-localhost *unless* a token is set. So setting one is not purely "adding auth", it also lifts
  the guard that was protecting you. Correct behaviour, but it means the token is the only thing
  between the network and `POST /_admin/nests`.
- **Anything on the same Docker network reaches it** regardless of `-p 127.0.0.1:...`, because the
  publish flag governs the host, not the container network.

### Call audit log (#3095)

Off unless you start `dev` or `serve` with `--audit-log <DIR>`. Without it nothing is written and
nothing is added to the request path. With it, every call to `/sql`, `/explain`, `/diff`, `/q/{name}`, the admin API
(`/_admin…`, a runtime's lifecycle routes included) and `/mcp` gets one JSON line in
`DIR/audit-<first seq>.jsonl`. That includes calls that were refused: a `401`, a `403`, a `413`, a
`503` busy. Monitoring routes and point reads are not recorded. Nothing leaves the host.

```json
{"v":1,"seq":42,"prev":"<sha256 of record 41's line>","ts_ms":1764000000000,"event":"call",
 "identity":"team-a","identity_from":"header","surface":"sql","method":"GET","path":"/lodestar/sql",
 "nest":"lodestar","status":200,"outcome":"ok","us":5120,"statement_sha256":"…",
 "tables":["usdc__transfer"],"rows":20,"cost":{"sealed_bytes":…,"hot_rows":…,"engine_us":…}}
```

- **Identity** is recorded as an opaque string. nuthatch authenticates nobody here. It comes from
  `--audit-log-identity-header <name>`, a header your gateway sets from the verified token and must
  strip from what clients send (the reference gateway does both when `identity_header` is set; a
  gateway that does not lets any caller choose the name its records carry). A call that sends the
  header more than once is refused `400 identity_header_duplicated`. It is marked `"identity_from":"header"`. Without that flag a record has no identity. A
  verified token subject (`"identity_from":"token"`) is not recorded yet: that waits on the token
  check of [#3094](https://github.com/nuthatch-org/nuthatch/issues/3094) calling the audit log's
  `caller()` hook, which nothing does today. A credential header is refused as the identity header:
  `Authorization`, `Proxy-Authorization`, `X-Forwarded-Authorization`, `Cookie`, `Set-Cookie`,
  `Nuthatch-Admin-Token`, `X-Api-Key`, `Api-Key`, `Apikey`, `X-Apikey`, `X-Api-Token`,
  `X-Auth-Token`, `X-Access-Token`, `X-Token`, `X-Csrf-Token`, `X-Goog-Api-Key` and
  `X-Amz-Security-Token`.
- **What is never recorded:** a query string, a header other than the identity header, a bearer or
  admin token, an admin request body. An admin or `/q` body gets a SHA-256 (`arguments_sha256`),
  because a mount's RPC URL may carry a key. A statement is recorded as `statement_sha256`, plus the
  tables it reads. `--audit-log-statements text` adds the statement text and the MCP tool arguments.
  A hash tells you which statement ran if you already have it, and hides it from nobody who can
  guess it.
- **Tamper evidence:** each record's `prev` is the SHA-256 of the line before it, and the chain runs
  across files. `nuthatch audit verify DIR` fails by name on a deleted, edited or reordered record, and
  on a deleted prefix (a log that starts past seq 1 without a `pruned` record that covers at
  least the missing records), and prints the head (`<seq>:<hash>`). No chain can show that its own tail was cut or rewritten, so keep
  the head somewhere this host cannot write, then pass it back with `verify --head`.
- **fsync:** `--audit-log-fsync batch` (the default) has one writer thread that fsyncs after each batch
  it drains, and a response does not wait for it. A crash can lose the records queued or written
  since the last fsync. `per-record` holds each response until its record is fsynced (group commit,
  so concurrent calls share an fsync). Each audited call reserves its place in the queue before its
  handler runs. If it cannot (the writer is gone), `per-record` refuses the call with
  `503 audit_unwritable` and the handler does not run. If the record then fails to fsync, a read is
  answered `503 audit_unwritable`, but an admin call that changes something (a non-`GET` under
  `/_admin`, lifecycle routes included) has already taken effect: it keeps its own response, with a
  `nuthatch-audit: unwritable` header, and the failure is logged, so a client that retries on 503
  never repeats it. Either way the queue is bounded (1024), so a writer that falls behind slows
  calls down at their start rather than dropping their records, including the record of a call whose
  client hung up (it goes on the slot the call already holds). A slot is held until the handler
  returns, so 1024 is also a cap on audited calls in flight, not only on records waiting to be
  written: once 1024 are open, a further audited call, a `POST` to `/_admin` included, waits to
  start until a slot frees. A record torn by a crash is cut at the next start,
  and the cut is recorded as an `"event":"recovered"` record. One process holds a log directory at a
  time; a second is refused.
- **Rotation and retention:** a new file starts once the current one would pass
  `--audit-log-rotate-mb` (64). Files are never deleted unless you set `--audit-log-keep <N>`, which
  keeps the newest N at each rotation. Before deleting, nuthatch writes a `pruned` record
  (`through_seq`) to the newest file and fsyncs it, so the removal is on the chain and a crash cannot
  restart the log at seq 1. `verify` then reports the seq the log starts at. Removing the oldest files by
  hand fails `verify`; rewriting the chain to cover it changes the head, which `--head` sees. A rotated file
  is closed and never written again, so you can ship it off the host with your own tooling (`rclone`,
  `aws s3 sync`). nuthatch makes no network call for it.
- **Not covered yet:** the Arrow Flight SQL listener (`--flight`), the scaled-mode control plane
  (`nuthatch control`) and GraphQL routes.

---

## Observability

### Metrics

Global series (whole process). Chain-height globals are present only for a solo runtime: there is no
honest way to aggregate mainnet and Arbitrum block numbers. In a multi-nest runtime use the labelled
per-nest series below.

| Series | Meaning |
|---|---|
| `nuthatch_tip_height`, `nuthatch_last_block`, `nuthatch_tip_lag_blocks` | is it keeping up |
| `nuthatch_sealed_through` | cold-layer watermark |
| `nuthatch_rows_decoded_total`, `nuthatch_logs_undecoded_total` (logs a declared event claimed that did not decode against its ABI), `nuthatch_rows_sealed_total`, `nuthatch_reorgs_total`, `nuthatch_checkpoints_missed_total` (windows refused because the source gave no hash for the boundary block; indexing is held while it climbs), `nuthatch_ipfs_unreadable_total`, `nuthatch_ipfs_resolved_total`, `nuthatch_ipfs_given_up_total`, `nuthatch_ipfs_unverified_total`, `nuthatch_ipfs_oversize_total`, `nuthatch_ipfs_rows_refused_total`, `nuthatch_ipfs_retries_total` | ingestion |
| `nuthatch_http_requests_total`, `nuthatch_sql_queries_total`, `nuthatch_sql_rejections_total`, `nuthatch_sql_rejections_total{reason=…}` | serving; the unlabelled rejection total is the aggregate, and the fixed `reason` label classifies its refusals |
| `nuthatch_sql_memo_hits_total`, `nuthatch_sql_memo_misses_total`, `nuthatch_sql_memo_bytes` | the analytical memo (#1186): how many `/sql` answers were remembered rather than computed, and what it holds |
| `nuthatch_rpc_requests_total` | outbound HTTP POSTs (one per request or batch envelope, including failover retries) |
| `nuthatch_rpc_endpoint_requests_total{endpoint}`, `nuthatch_rpc_endpoint_failures_total{endpoint}`, `nuthatch_rpc_endpoint_retries_total{endpoint}`, `nuthatch_rpc_request_duration_seconds` | the same traffic per endpoint, host only, and its latency histogram; what the admin page's RPC tab reads |
| `nuthatch_rpc_methods_total{method=…}` | individual JSON-RPC method invocations; a batch of 200 `eth_getBlockByNumber` is 200 here and 1 on `nuthatch_rpc_requests_total`. Multiply by a provider's per-method CU schedule to estimate a bill |
| `nuthatch_start_time_seconds` | unix time the runtime built its first cursor; the counters are since then, so this is what turns `nuthatch_rpc_methods_total` into a monthly figure. Absent on a serve-only process |
| `nuthatch_rss_bytes` | process memory: the number to provision against |
| `nuthatch_analytics_pool_reserved_bytes`, `nuthatch_analytics_pool_peak_bytes`, `nuthatch_analytics_engines` | what `/sql` statements hold against the analytics memory pools (#1778). A statement that runs while the cached engine is busy opens another, and every engine opened over one nest's dataset draws on one pool bounded by `NUTHATCH_BURRMILL_MEMORY_LIMIT` less the eighth kept for the footer cache (#1792). Reserved is what those pools hold now, each counted once; peak is the most any one engine's statements have held since start; engines counts the cached and in-flight ones |
| `nuthatch_jemalloc_allocated_bytes`, `nuthatch_jemalloc_active_bytes`, `nuthatch_jemalloc_resident_bytes`, `nuthatch_jemalloc_retained_bytes` | the allocator's view, Linux glibc builds only, refreshed at each scrape. Allocated is what the program holds; resident less allocated is what jemalloc keeps in RAM for reuse; RSS less resident is memory jemalloc does not manage (C libraries calling glibc malloc, thread stacks, the binary, mapped files). Retained is mapped but already returned to the OS, so not in RSS. The binary sets jemalloc to `thp:never,narenas:8,dirty_decay_ms:1000,background_thread:true`: on a kernel with transparent huge pages set to `always`, pages jemalloc purged otherwise stayed resident inside their huge pages and showed up as RSS above resident, about 500 MiB on the allocations nest (#1773). `_RJEM_MALLOC_CONF` overrides it |
| `nuthatch_entity_state_bytes{nest,entity}` | bytes an authored entity's DBSP circuit holds in memory, from DBSP's own profile (#1834). It covers the circuit's traces, not the served copy of the relation, which `nuthatch_entity_rows` counts. The profile sizes every trace, so it is taken on the circuit's thread after the entity changes, at most once per `NUTHATCH_ENTITY_STATE_SAMPLE_SECS` (default 60, `0` turns it off), and an entity not yet sampled has no line. An entity whose sample passes what admission charged it (8 MB plus 3,200 bytes per declared row) stops, as one crossing `max_rows` does (#2167); with sampling off, nothing checks it. Measured on the ThinkPad against the allocations nest: 0.6 ms for 266 MB of state (309,549 groups), 3.3 ms for 1.37 GB (510,692 groups with a `MAX`) |
| `nuthatch_snapshot_retained_bytes{nest}` | bytes that older versions of a nest's state, still pinned by a request in flight, hold beside the latest (#2494). Each request answers from the snapshot it pinned at its start, so a long `/sql` keeps the versions of `balances`, `exposure`, `velocity` and authored entities it read, and on a follower its copy of the hot tip, alive until it ends; a writer's redb store holds no copy per version and adds nothing. 0 when no request holds an old version. The views' and the hot copy's share is charged to the cursor's `projected_mb` at admission; an entity's is inside its own allowance. `nest` is the nest's name, as on `nuthatch_entity_state_bytes` |
| `nuthatch_last_poll_unixtime` | liveness of the ingest loop itself |
| `nuthatch_fetch_window_blocks` | the block span of the cursor's latest `eth_getLogs` window. A backfill whose window sat at ~10 blocks for three hours after a rate-limited hour (#1170) shows here long before it shows in its ETA; the controller now widens again after four clean windows at the lowered ceiling |
| `nuthatch_seal_direct_fetched` vs `nuthatch_seal_direct_completed` | the seal-direct pass's fetch position against its durable watermark (#1169). A restart resumes from `completed`; the gap is the work it redoes, which on a sparse range can be tens of millions of blocks |
| `nuthatch_alert_outbox_depth` | webhook/alert delivery backlog |
| `nuthatch_audit_ranges_total`, `nuthatch_audit_mismatches_total`, `nuthatch_audit_errors_total` | the sealed-history audit, only with `--audit-rpc` (below): ranges compared, rows that differed, samples that could not finish |

Per-nest series, labelled `{nest="…"}` with the nest's route in a runtime (its alias, or `tenant/alias`)
and its name in a single-nest `dev` (#1415) - the ones that make co-tenancy operable:
`nuthatch_nest_hot_store_bytes` and `nuthatch_nest_sealed_segments_bytes` (the segments this nest's
manifest names; a segment two datasets share is counted under both, so for disk used read the
unlabelled `nuthatch_sealed_segments_bytes`, which counts each store once),
`nuthatch_nest_analytics_pool_reserved_bytes`, `nuthatch_nest_analytics_pool_peak_bytes` and
`nuthatch_nest_analytics_engines` (the global pool series for the engines opened over this nest's
dataset; two mounts of one dataset show the same engines),
`nuthatch_nest_tip_height`, `nuthatch_nest_last_block`, `nuthatch_nest_tip_lag_blocks`,
`nuthatch_nest_sealed_through`, `nuthatch_nest_last_seal_progress_unixtime` (when that watermark last
moved), `nuthatch_nest_seal_fault_seconds` (how long every seal attempt has failed, 0 while one
succeeds; `/ready` names the error), `nuthatch_nest_rows_decoded_total`,
`nuthatch_nest_logs_undecoded_total{nest,contract,topic0}` (logs whose topic0 a declared event claims
and whose topics or data did not decode against its ABI, by contract alias or template name; past 256
pairs a nest counts the rest under `contract="other",topic0="other"`),
`nuthatch_nest_rows_sealed_total`, `nuthatch_nest_reorgs_total`, `nuthatch_nest_last_reorg_depth_blocks` and
`nuthatch_nest_last_reorg_unixtime` (the blocks the last reorg rolled back, to the deepest checkpoint
still canonical, and when; absent until the nest has reorged), `nuthatch_nest_checkpoints_missed_total`,
`nuthatch_nest_ipfs_unreadable_total` (rows an `[[ipfs]]` declaration read that named no usable CID),
`nuthatch_nest_ipfs_pending` (documents named and neither stored nor given up on; sealing holds below
the lowest), `nuthatch_nest_ipfs_resolved_total`, `nuthatch_nest_ipfs_given_up_total`,
`nuthatch_nest_ipfs_unverified_total` (documents fetched that nothing proved against their CID, so no
row), `nuthatch_nest_ipfs_oversize_total` (documents refused past the byte, block or depth cap),
`nuthatch_nest_ipfs_rows_refused_total` (proven documents whose content did not fit their declared typed
rows, so neither the document nor any row was written),
`nuthatch_nest_ipfs_retries_total` (failed document fetches tried again, each also a warn line naming
the CID, block, attempt, error and the wait before the next; a window paused on a gateway shows here),
`nuthatch_nest_seal_direct_fetched`,
`nuthatch_nest_fetch_window_blocks`, `nuthatch_nest_window_seconds` (a histogram from 1 ms to 30 s of
each window's wall time, from its start to its commit or refusal, on either cursor),
`nuthatch_nest_window_overruns_total` (windows abandoned before their commit for outrunning
`window_deadline_ms`), `nuthatch_nest_behind_extraction_blocks` (blocks between the nest's position
and its buffered cursor's extraction; 0 on the shared cursor),
`nuthatch_nest_extraction_wait_seconds_total` (time the nest has waited on its buffered cursor's
extraction with no window to process: at the tip that is most of the time, and while it climbs with
`behind_extraction_blocks` at 0 extraction is the bottleneck), `nuthatch_nest_health` (1 indexing / 0
quarantined; an unmounted or suspended mount has no series),
`nuthatch_nest_quarantine_total`, and `nuthatch_cursor_live{chain}`. A buffered cursor adds
`nuthatch_cursor_buffer_bytes{chain}` and `nuthatch_cursor_buffer_spilled_bytes{chain}`: what its
window buffer holds in memory, bounded by `window_buffer_mb`, and in its scratch directory.

The serving counters are broken down the same way, by the mount a request arrived through (RFC-0073
FR4): `nuthatch_nest_http_requests_total`, `nuthatch_nest_sql_queries_total`,
`nuthatch_nest_sql_rejections_total{nest,reason}` (the same fixed reasons), and
`nuthatch_nest_sql_duration_seconds`, a histogram from 1 ms to 30 s of the wall time of each request
that ran an analytical query (`/sql`, `/q/{name}`, `/diff`, GraphQL), admission wait included. Two
mounts of one dataset are counted apart, and summed over mounts each equals its unlabelled total. A
mount's series go when it is unmounted.

### The cost header

A request to `/sql`, `/q/{name}`, the GraphQL routes or the typed routes (`/table/{name}`,
`/entities`, `/entity/{id}`, the three `/derived` routes, `/balances`, `/balance/{address}`,
`/exposure/{address}`, `/flags`) that sends `Nuthatch-Cost: 1` is answered with a `Nuthatch-Cost`
header saying what that request read and held (RFC-0073 FR4). A gateway that wants it adds the
request header itself. A request without it, or with any other value, gets no header and computes
none of it: the footer pass behind `sealed_bytes` costs a filtered query over 1,500 segments roughly
a sixth more, and most callers never read the answer.

```
GET /sql?q=… HTTP/1.1
Nuthatch-Cost: 1

HTTP/1.1 200 OK
Nuthatch-Cost: sealed_bytes=1409; hot_rows=12; engine_us=3793; peak_mem_bytes=0; queue_us=0; result_bytes=219712; sealed_bytes_read=1409; scan_cpu_us=2140
```

It is a report, not a price. Nuthatch meters and bills nothing; a gateway that wants to charge, cap
or simply log by it does so on its own terms. The fields are always present, in this order,
separated by `; `, each an integer. A new field is only ever added at the end, so a parser that
reads by name, or by position for the fields it knows, keeps working:

| Field | Meaning |
|---|---|
| `sealed_bytes` | Parquet data bytes the request's statements select from sealed segments: the column chunks each scan projects or filters on, in every row group its file and row-group statistics keep, footers excluded. Decided from the footers before the statement runs |
| `hot_rows` | rows read from the hot tip: the tip snapshot a statement was given, or the rows a typed route took from it |
| `engine_us` | wall time of the request's statements in Burrmill, from admission inside the engine to the last batch, encoding the rows included |
| `peak_mem_bytes` | the most any one statement held against the analytics memory pool |
| `queue_us` | time spent waiting for a `/sql` permit |
| `result_bytes` | the serialized body |
| `sealed_bytes_read` | Parquet data bytes the statements actually fetched, footers excluded |
| `scan_cpu_us` | thread CPU the segment scans spent decoding and filtering, read by the thread clock around each scan poll; not the operators above the scans, and not an owned fold |

`sealed_bytes` is the figure to build on. Segments are immutable and the selection is made from
their footers before anything runs, so the same statement over the same sealed segments reports the
same number, in one process or another; tests hold `/sql`, an `ORDER BY … LIMIT`, and the sealed fill
of `/table/{name}` to it. It does not count what a running statement then skips: a page index,
a bloom filter, or the dynamic filter a TopK or a join narrows as it goes.

`sealed_bytes_read` is what was fetched, and it can vary between runs of the same statement. A TopK
(`ORDER BY … LIMIT`, and `/table/{name}`'s sealed fill) prunes by what its other partitions have
found so far, and a plain `LIMIT` stops whichever partitions are behind, so the read follows the race:
up to half as much again from one run to the next in Burrmill's own test. Nor is it bounded by
`sealed_bytes`: a filtered statement in those tests read 19,289 bytes against 17,714 selected.

A remembered answer (the [analytical memo](#the-analytical-memo)) runs nothing and reports `0` for
both. The other fields move with the machine and its load.

`scan_cpu_us` is the scans' CPU, not the whole statement's. Each segment scan's polls are timed by
the thread's own CPU clock, which is where Parquet is decoded and pushed-down filters run. In
Burrmill's own test of a filtered scan it came to 54% of the process CPU in a release build and 70%
in a debug one; planning, the footer pass behind `sealed_bytes` and the operators above the scans
make up the rest. Joins, aggregates and sorts are not in it: DataFusion keeps their compute time in
metrics that can only be read from a plan held to the end, and holding a scan's keeps every
segment's alive (7 KiB a segment outside the memory pool against 1 KiB without, burrmill#86). It
reads 0 on a platform without a per-thread CPU clock. `engine_us` stays wall time.

A route that reads only maintained state, `/balances` or `/derived` for
instance, reads no sealed bytes and no hot rows.

A nest that mirrors itself (RFC-0052, `--publish-target`) also carries, per nest and only then:
`nuthatch_publish_sealed_through` (what the published catalogue covers),
`nuthatch_publish_lag_blocks` (blocks spanned by the final local segments the mirror does not hold, summed over tables; a quiet table's provisional tail is not owed, so a fully published nest reads 0), `nuthatch_publish_pending_segments`,
`nuthatch_publish_bytes_total`, `nuthatch_publish_errors_total` and `nuthatch_publish_dead_letter`.
With failover on (RFC-0078), also: `nuthatch_lease_fence` (the fence the store was taken at),
`nuthatch_lease_held` (1 while held; 0 once lost, lapsed or handed over, which is the one to alert
on), `nuthatch_lease_renewals_total` and `nuthatch_lease_renew_failures_total` (renewals that could
not reach the mirror; a rising count is a writer about to fence itself off).

### What to alert on

| Alert | Condition | Why |
|---|---|---|
| **Nest quarantined** | `nuthatch_nest_health == 0` | something is broken and a human should look |
| **Cursor dead** | `nuthatch_cursor_live == 0` | a whole chain stopped advancing |
| **Tip lag growing** | `nuthatch_tip_lag_blocks` trending up over 15m in solo mode, or `nuthatch_nest_tip_lag_blocks` per nest | RPC trouble or an overloaded box |
| **Ingest stalled** | `time() - nuthatch_last_poll_unixtime > 900`, i.e. three poll intervals at the 5-minute default; scale it with `--poll-interval` | the loop is wedged even if the process is alive; one interval of silence is a healthy cursor waiting, which is why `/ready` also waits three |
| **Outbox backing up** | `nuthatch_alert_outbox_depth` rising | a webhook sink is down or slow |
| **Memory near budget** | `nuthatch_rss_bytes` over ~75% of the cursor ceiling | usually the `/sql` hot-scan |
| **Query rejections spiking** | `rate(nuthatch_sql_rejections_total{reason="busy"}[5m])` | the node is at its analytical concurrency or queue bound; inspect the aggregate too, but do not confuse caller mistakes with saturation |
| **Queries out of memory** | `increase(nuthatch_sql_rejections_total{reason="out_of_memory"}[2m]) > 0` | a query did not fit the engine's memory budget; a release that regressed memory shows here first, as 4.1.1 would have |
| **Logs not decoding** | `increase(nuthatch_nest_logs_undecoded_total[1h]) > 0` | a contract's ABI no longer fits what it emits, usually a proxy upgrade; the nest indexes less and stays ready. `/ready`'s `undecoded` names the pair, the warn line the error |
| **Quarantine flapping** | `increase(nuthatch_nest_quarantine_total[1h]) > 3` | a retryable fault that never settles |
| **Sealed data quarantined** | `nuthatch_quarantined_segments > 0` or `nuthatch_derived_state_stale == 1` | a segment failed its hash and the nest answers reduced; restore it, re-index, or restart to rebuild derived state |
| **Mirror behind** | `nuthatch_publish_lag_blocks` growing across several intervals, or `nuthatch_publish_dead_letter == 1` | the bucket is unreachable or refusing an object, and consumers of the mirror see stale history |
| **Sealed history disagrees** | `increase(nuthatch_audit_mismatches_total[1d]) > 0` | a second endpoint served different logs for a sealed range; one of the two providers is wrong (below) |
| **Audit not running** | `increase(nuthatch_audit_ranges_total[6h]) == 0` for 2h (the series exists only where `--audit-rpc` is set; six hours assumes the default 24 samples a day) | the audit endpoint is unreachable or on the wrong chain; `nuthatch_audit_errors_total` and the log say which |

### Auditing sealed history against a second endpoint

Nothing on the ingest path can see an `eth_getLogs` answer that leaves a log out of the middle of a
range (#1670): the range seals as if whole. No provider has been seen to do it, and the cheap per-block
checks cannot catch it without stalling or false alarms, so the detector is a sample. The audit asks
a **different** endpoint for a sealed range, decodes the answer with the nest's own registry, and
compares it row by row with the sealed segments for those blocks. A difference is reported and
nothing else: sealed segments are immutable, and which side is wrong is for you to decide.

```sh
# One-off: four sampled ranges, exit 1 on any difference.
nuthatch audit sealed --dir . --rpc https://another-provider.example/KEY --samples 4 --seed 7
# Re-check one reported range.
nuthatch audit sealed --dir . --rpc https://another-provider.example/KEY --from 21000000 --to 21000999
# In the background of a running nest: 24 ranges a day, reported on /metrics and in the log.
nuthatch dev --dir . --audit-rpc https://another-provider.example/KEY
```

A keyed URL can come by `NUTHATCH_AUDIT_RPC` instead, which keeps it out of the unit file and `ps`; under systemd,
set it in a 0600 `EnvironmentFile` (`deploy/audit/enable-from-mac.sh` does).

- **Sampling.** Each sample is `--span` (`--audit-span`) blocks, 1,000 by default, between the
  first block a compared table covers (or the contracts' `start_block`) and the nest's
  `sealed_through`, the one boundary the indexer cuts every table at. A stretch past the last
  event segment was sealed empty, and is sampled like any other. `sanction_hit`, which the
  screening command removed on 2026-10-08 sealed over an operator-named range, does not move the
  boundary. The background audit
  reads `sealed_through` from the running nest; `nuthatch audit sealed` reads it from the hot
  store when the nest is stopped, and otherwise uses the furthest sealed segment, which can only
  fall short of it. Even-numbered samples land in a segment picked in proportion to its rows, where an omission
  has something to omit; odd-numbered samples are uniform over the sealed blocks, so a range the first
  endpoint called empty is still asked about. The same seed over the same segments picks the same
  ranges. `--seed` defaults to the current time and is printed; the background audit logs its seed
  and each range.
- **What is compared.** The rows of the nest's contract event tables, every column except
  `block_timestamp`, which comes from a header the audit does not fetch. Factory children's tables,
  `[extract] blocks` rows and `[[calls]]` rows are not compared.
- **Reading a mismatch.** The warning names the range, the endpoint (host only, never the key) and up
  to ten rows of each kind: *endpoint only* is what an omitting indexing endpoint leaves behind,
  *sealed only* is a row the audit endpoint did not serve, and *differing* is one log decoded two ways.
  Ask a third endpoint about the same range with `--from`/`--to` before deciding. To repair a range
  that really is short, re-index the nest from an endpoint that serves it; nothing patches a segment.
- **Which endpoint.** An endpoint in the nest's `rpc_urls` is refused, and for `--audit-rpc` so are
  `dev`'s `--rpc` and `--rpc-fallback`, since an endpoint can only agree with itself. One on the
  same host draws a warning, since one provider may serve both from one backend. The chain id is
  checked before the first comparison.
- **RPC cost.** One `eth_getLogs` per sample, plus the splits a provider forces by refusing the width,
  and one `eth_chainId` when the audit starts. No headers and no tip polls. At the default rate that
  is 24 `eth_getLogs` a day per nest. The background audit's calls are counted in
  `nuthatch_rpc_requests_total` with the nest's own.
- **Memory.** One sample holds at most 20,000 rows on each side, served and sealed, in whole blocks:
  a denser range is compared on both sides up to the last block that fit, and the report says so.
  A single block over the limit is kept and compared whole, as the seal path keeps it, and the
  report says that too. An endpoint that answers a dense range with nothing therefore costs the
  same as one that answers it in full. Sealed segments are read one at a time and filtered a
  record batch at a time, so a small sample inside a large segment holds its own rows and one batch,
  never the segment. For rows the size of an ERC-20 `Transfer` (about 400 bytes of row JSON) that is
  tens of megabytes while a sample runs, nothing between samples, and it does not grow with the nest.
- **Scope.** `--audit-rpc` runs on a single-nest `dev`; a runtime directory refuses it, and
  `nuthatch audit sealed` is run per nest instead. It is off unless set, and talks only to the
  endpoint you name.

### Checking sealed history against the chain (`audit chain`)

> **Since 5.24.2.** `audit chain` ships in 5.24.2 and later (5.24.3 verified). Binaries before 5.24.2 do not have the subcommand.

`audit sealed` compares two providers' `eth_getLogs` answers. `audit chain` (#3096) checks the sealed
rows against what each block commits to, so a row is held to the chain whatever wrote it: an RPC's
`eth_getLogs`, or a history dataset such as `--history-source xatu`, whose log content is otherwise
taken on trust (#3091). It is off unless you run it, and `dev` never runs it.

```sh
nuthatch audit chain --dir . --from 21000000 --to 21000999
nuthatch audit chain --dir . --from 21000000 --to 21000999 --rpc http://127.0.0.1:8545 --json
```

For every block in the range, which must be sealed, it asks the endpoint for the block with its
transactions and for its receipts, and checks, naming the block and the field on any failure:

- `hash`: the header's fields hash to the block's hash. A header that does not is not believed
  further.
- `parent_hash`: each block follows the one before it in the range.
- `transactions_root` and `receipts_root`: the transactions and receipts hash to the header's roots.
- `logs_bloom`: the receipts' logs make the header's logs bloom.
- `block_hash`: the sealed rows for the block came from this block, not from a fork it replaced.
- `logs`: the sealed rows are exactly the receipts' logs, as the nest's registry decodes them, by log
  index: a row that differs, a sealed row no receipt holds, and a receipt log no sealed row holds.
  Transaction hashes are recomputed from the transactions' bytes, never read from the answer.

What is compared is what `audit sealed` compares: the contract event tables, every column except
`block_timestamp` (not checked by this command) and `block_hash` (checked on its own, as the `block_hash`
field above). Factory children, `[extract] blocks` rows and
`[[calls]]` rows are not compared.

- **Trust.** The check shows the sealed rows are what the endpoint's blocks commit to, linked block to
  block. It cannot show the endpoint's chain is the canonical one, so `--rpc` should name an endpoint
  you trust, ideally your own node; without it the nest's own `rpc_urls` are used. Only that endpoint
  is contacted.
- **RPC cost.** Two requests per block (`eth_getBlockByNumber` with transactions, and
  `eth_getBlockReceipts`) plus one `eth_chainId`. Eight blocks are asked for at a time. The endpoint
  must serve `eth_getBlockReceipts`.
- **Memory.** The sealed rows of 100 blocks and the bodies of eight blocks at a time.
- **Time.** Sealed rows are read once per 100-block chunk, and a read decodes every row group of each
  segment overlapping the chunk before dropping rows outside it. A range inside one large segment
  therefore re-reads that segment once per chunk: audit a long range in a few runs of a few thousand
  blocks, not as one run, when the segments are large. Caching reads across chunks is not done yet.
- **Never repairs.** A difference is reported and the command exits 1; sealed segments are immutable.
  To repair a range that really differs, re-index it from an endpoint that serves it.

### Health versus readiness

Get this right in your supervisor and your load balancer:

- **`/health`** is liveness. `200` while the process serves. Restart on failure.
- **`/ready`** is readiness. Runtime root: `200` only when **every** cursor and nest is indexing; `503`
  with a body naming what is quarantined (`quarantined`) **and which nests are stalled, with the terms
  that took each one unready** (`stalled`). Per-nest `/<name>/ready` answers only for that nest.
  Every readiness response also carries `version`, the release version compiled into the running
  binary, so a probe can identify the process it just judged.

  A nest reaches the `stalled` list on exactly the terms its own `/<name>/ready` uses - one function
  computes both, so the two surfaces cannot disagree. Before 3.7.0 the root consulted the quarantine
  set alone, and a runtime answered `{"quarantined":[],"ready":true}` while a nest inside it had not
  sealed in two days (#1204). **A 503 here is advice, not a gate:** every healthy nest carries on
  serving reads to whoever asks for it directly, so wiring a supervisor to this endpoint tells it to
  fetch a human rather than to restart the process. If yours restarts on a failed readiness check,
  point it at `/health` instead.

**A cursor at tip is not the same claim as a seal that is keeping up**, and since 3.6.1 `/ready`
answers both. `lag_blocks` describes *following*; `seal_lag_blocks` is how far the sealed watermark
trails what the cursor has indexed, and `tip_seal_stalled` is the verdict on it. Before 3.6.1 the only
seal fields on this endpoint described the bulk `--seal-direct` backfill, so a nest that had quietly
stopped sealing at tip answered `ready: true` with `lag_blocks: 0` indefinitely - measured at 739,192
blocks behind on a live nest (#1199). `seal_lag_blocks` is `null` for a `serve`-only role, and `null`
before anything has sealed at all, so read `sealed_through: 0` beside it as "nothing sealed yet"
rather than as a caught-up seal. `tip` and `lag_blocks` are likewise `null` for a `serve`-only role and
until the cursor first polls, which a long `--seal-direct` pass can delay by minutes (#2342).

**A seal that fails says so at once.** `tip_seal_stalled` waits twelve hours and twice the seal span,
because a seal holding rows is normal. A seal that errors is not, so from its first failed attempt
`seal_fault` carries the latest `reason` and `since_unixtime`, when the failures began; it is absent
while sealing succeeds. Once it has lasted 15 minutes (or three poll intervals, if longer)
`seal_faulted` turns true and the nest answers `503`, whatever `seal_lag_blocks` says (#2262). Hot
keeps every unsealed row meanwhile, so reads stay complete; the log line at each attempt is the same
error.

**What the integrity passes took is on `/ready`.** Once this process has quarantined a segment the
nest names, `integrity` is `{"quarantined_segments", "reduced_tables", "seals_stopped",
"seals_stopped_tables", "derived_state_stale"}`; it is absent until then. A start derives it again
from what `quarantine/` holds, so a reduction stays reported across restarts until a seal writes the
segment's bytes back, which clears it at once; `/metrics` carries the same as
`nuthatch_quarantined_segments` and `nuthatch_derived_state_stale`. A
quarantined provisional tail stops every later seal, so `seals_stopped` turns true, and once the cursor
holds a block past the sealed watermark the nest answers `503`, without waiting for
`tip_seal_stalled`; the next start records the tail as lost and sealing resumes. `derived_state_stale` means the start rebuilt balances, exposure, velocity and
entities from a segment since quarantined: they stay as built, the nest stays ready, and until a
restart rebuilds them from what remains, `/balances`, `/balance`, `/exposure`, `/flags` and
`/derived` answers carry `"derived_state_stale": true`, and a `/sql` answer naming an entity lists it
in `degraded_tables` (#2898, #2900).

**A log that matches a declared event and does not decode is counted, not dropped unseen.** `undecoded`
is `{"total", "top"}`, `top` the five largest `{"contract", "topic0", "logs"}` pairs since start, and
`GET /nest` carries the same block. It is a fact, not a verdict: a nest whose ABI no longer fits keeps
answering and stays ready. Each window with failures logs one `warn` line with its count and the first
error (RFC-0073 FR14).

**A seal-direct pass reports the concurrency it runs at.** `seal_direct_concurrency` is
`{"requested", "effective", "capped_by"}`, and `null` for a nest not started with `--seal-direct`. It runs
at the `--concurrency` asked for, on one RPC endpoint as on several, so `effective` equals `requested` and
`capped_by` is `null`. Earlier releases capped a single endpoint to one window at a time (#2880).

**One IPFS document holds a seal-direct window for at most five minutes by default.** A window seals
only once every document it names is fetched or given up on. A failed fetch is tried again with a
timeout of 30, then 60, then 120 seconds, each retry a warn line and a count in
`nuthatch_nest_ipfs_retries_total`. Under `--seal-direct` a document not fetched within
`--ipfs-window-deadline` (default `300s`) is given up on, logged and counted as before. It is then
absent from the sealed segment, and nothing fetches it again yet (#1410 keeps that repair open). Every
document either path gives up on is recorded under the store's `ipfs_gave_up:` meta keys with its CID,
block, declaration, last error and time: `/ready` counts them as `ipfs_gave_up_documents`, and
`/ipfs/gave-up?limit=100` lists them in block order. That is the trade the flag sets:
raise it, or pass `0` to give up only once all ten attempts have failed, if you would rather a window
wait than seal without a document. `/ready` reports the setting as
`seal_direct_ipfs_window_deadline_secs`, `0` meaning none. A second `--ipfs` gateway is the remedy for a gateway
that stalls on some documents: on 2026-09-15 The Graph's gateway stopped two QoS documents after 256
to 320 KiB, and Pinata served them whole in 4.6 and 6.1 s.

**What to expect from it.** A healthy nest cuts a segment at least once per the chain's seal span,
about six hours of chain time, so `seal_lag_blocks` should oscillate rather than climb. It trending up
without bound over a day is the shape of the #1199 defect and worth a look even on an older binary,
where the field does not exist and the comparison has to be `last_block` against `sealed_through` by
hand.

Readiness is **advice to a supervisor, not a traffic gate**. A runtime with one quarantined nest reports
`503` at the root while its healthy nests keep serving correct data on their own prefixes. Wire root
readiness to a load balancer and one sick tenant evicts every healthy tenant from rotation. **Route on
per-nest `/<name>/ready`; page on the root.**

### Watching from a terminal: `nuthatch watch`

`nuthatch watch --url http://127.0.0.1:8288` reads `/ready`, `/`, `/metrics`, `/nests` and
`/_admin/requests`, and nothing else (RFC-0069). On a terminal it draws the engine room: THE TIP (tip,
indexed, lag in blocks, the age of the last poll and the countdown to the next), THE PRESS (the seal
and its lag), BOILER (process RSS against 2 GiB per cursor), FEED LINES (each RPC endpoint, with
`FAILOVER` when a retry landed on it), REORG (the count, and the last one's depth and age) and
DISPATCH (the requests the nest served, with their rate and median over the last minute). DISPATCH
sends `NUTHATCH_ADMIN_TOKEN` from the watcher's own environment as a bearer header, and says `NO TOKEN`
when it is refused. A mark appears only when a counter moved between two reads, and a field the nest
did not serve reads `NO SIGNAL`, never 0. `NO_COLOR` removes every colour; below 80 columns the panels
stack.

Pointed at a runtime's root it draws one engine room per cursor: each mount's position under its own
chain's tip, read from its own `/<name>/ready` and never from the process-global gauges. Cursors sit
side by side when each gets 70 columns, and otherwise `n` and `N` step between them. BOILER, FEED LINES
and DISPATCH are the process's and are drawn once, the budget being 2 GiB times the cursors.

`--ssh host` opens an `ssh -N -L` forward in batch mode for a nest bound to loopback on that host,
and reopens it if it drops. `--nest name` takes `url` and `ssh` from
`~/.config/nuthatch/watch.toml`, one table per nest; with no target named and nests configured
there, the screen offers the list first:

```toml
[lodestar]
url = "http://127.0.0.1:8288"
ssh = "helsinki"
```

`--record file` keeps every body read, and `--replay file` draws from it.

Piped, or under `TERM=dumb`, it writes one logfmt line per nest per interval instead:

```
nest=defi-pulse chain=mainnet tip=26249645 lag=0 sealed=26249579 rss=191430656 budget=2147483648 rpc_up=2/2 http_rps=2.0
```

Every number is the one the endpoint served in that pass. `rss` and `budget` are bytes, the budget
being 2 GiB for each cursor in the process; `rpc_up` counts endpoints whose failure counter did not
move since the previous pass; `http_rps` includes the watcher's own requests. A value the nest did
not serve reads `"NO SIGNAL"`, never 0. Pointed at a runtime's root, it writes one line per mount from
that mount's own `/<name>/ready`. It is a log line, not a health check: gate on `/ready`. The line
comes every poll interval of the nest, held between 2 and 30 s, unless `--interval` says otherwise.

### Logs

Structured `tracing` to stdout. Quarantine and re-admission are `warn!` with nest, chain, fault class
and the full error chain. Off-localhost binds warn at startup. Backfill prints a progress line; tip
following is quiet.

---

## The failure model

**The unit that fails alone:**

| Fault | Blast radius |
|---|---|
| One nest's decode, store, seal, view or webhook error | that nest is quarantined; siblings on the same cursor keep indexing |
| One nest's finality violation (reorg below its sealed watermark) | that nest; terminal |
| A cursor's unrecoverable error | that chain's cursor and its nests; other chains' cursors keep running |
| RPC endpoint failure | none. Round-robin failover; the dead endpoint is cooled down |
| Transient RPC errors, tip fetch failures | none. Retried with escalating stall warnings |

**Retry policy.** Retryable faults back off exponentially from 5s, doubling, capped at 5 minutes,
unbounded attempts - so restarting a wedged RPC provider recovers within minutes without anyone
typing anything. Terminal faults do not retry and stay quarantined until restart, with the reason on
`/nests`.

**Re-admission is safe by construction.** A re-admitted nest resumes from its own position, checked
against its own checkpoints first, so no nest re-processes or skips a window. On the shared cursor it
rejoins behind its siblings, pulls the cursor's window position back, and its siblings skip the
windows they already committed; the cost is a re-fetch of the intervening range for the whole
cursor, which is why the backoff cap is minutes rather than seconds. On the buffered cursor (RFC-0076)
it fetches its missed range for itself, by its own filter, until it reaches the oldest window still
in the buffer, and rejoins there: extraction's position never moves back, so no sibling fetches
anything twice.

**The process exits in exactly three cases:** the server stops (bind failure or shutdown signal);
every cursor has been quarantined (nothing will advance again, so dying honestly under a supervisor
beats serving frozen data); or `--fail-fast` is set and anything faults. Otherwise it stays up and
degrades.

**Reorgs** only ever touch the hot store, and only that of the affected chain's cursor. Sealed
segments are written strictly past finality and are immutable, so the columnar layer never rewinds. A
reorg deeper than the sealed watermark is a terminal fault by design: finality was violated, and
silently rewriting sealed history would be worse than stopping.

A reorg of either kind is found by a reorg check, not the instant the chain changes, and until then
the nest answers from what it last indexed, discarded blocks included. There is no fixed bound on that
window. A check runs when a poll sees the tip move; a fork that leaves the tip height unchanged is
re-checked at most every 12 seconds while the cursor is idle; a failing RPC delays it further; and under
`--finality-only` no check runs while the cursor sits inside its finality ceiling. Measured once against
a forked chain at a one-second poll interval, the rows of the abandoned branch were served for about
half a second. For an ordinary reorg this is the near-tip provisionality every indexer has, and sealed
history is untouched. For one below the seal the sealed rows are themselves on the abandoned branch, so
they are served until the check runs and then the nest halts; the only protection is a finality depth
the chain actually honours.

**A sealed segment that stops hashing to its address is quarantined**, moved to `quarantine/` beside
`segments/`, and that table's cold data is reduced, loudly; the node keeps running. At start the pass
rereads only segment files whose length, modification or change time, inode or device differ from
when a pass last hashed them intact (`segments/verified.json`), so a nest serves and ingests at once
after a restart. Every segment is then hashed again in the background, starting a minute after the
nest is built, read at no more than 64 MiB/s across the whole process, one dataset at a time, and
again every 24 hours for as long as the nest runs. So a segment changed through the filesystem
(written over, truncated, replaced, restored) is caught before the nest serves; one that rotted under
unchanged metadata is caught within one background pass of a start, and within 24 hours of the last
pass after that. Until then a corrupted segment that still decodes can answer a query wrongly. The views
and balances rebuilt at start read segments before that pass has verified them, where before 5.21
rot that happened before a restart was caught before the rebuild; and nothing retracts derived state
built from a segment that is later quarantined, so it stays wrong until the next restart, and
`/ready` and the answers drawn from it say so (`derived_state_stale`). A segment
in a runtime's shared store (`<root>/segments/`) is moved to `<root>/quarantine/<hash>.parquet`: its
bytes are wrong for every dataset that names that hash, so every mount of every such nest answers
reduced from then on, and sealing the same rows again in any of them puts it back. A provisional
tail found corrupt in the background stops later seals until the next start records it as lost, and
`/ready` answers `503` with `integrity.seals_stopped` from that moment. Where the quarantine cannot be renamed
into place, as across filesystems when `segments/` is a bind mount of another disk, the segment is copied
there and removed; where it cannot be moved at all, it stays on disk refused, so no read uses it,
until a pass finds it intact or a seal rewrites it. `nuthatch publish` hashes every segment as it
reads it for upload, once, and refuses one that does not match by name, exiting non-zero, so a
corrupted segment is never mirrored. It quarantines the file itself only for a solo nest no running
`dev` holds, and never a provisional tail; a shared segment, or one a running writer holds, is left
for that writer's own pass. A publisher inside the writer's own process (`dev --publish-target`,
or a runtime's `[mounts.publish]`) asks that writer to verify a final segment it refused. It is
hashed within the same 64 MiB/s budget once the verifier is free: during a full pass, after the
segment the pass is reading. Once a segment the mirror never held is quarantined, the next publish goes ahead with its
entry still catalogued and no file behind it, and logs that it did: a follower then refuses a query
that would read it rather than answer short, `nuthatch publish verify` names it, and
`nuthatch seed` refuses, naming the segment and its blocks. `nuthatch doctor --catalogue` checks
the same thing and only reports.

**Restart safety.** SIGTERM and SIGINT drain in-flight requests and exit **0**. Progress is
checkpointed and rows are keyed by `(block, log_index)`, so a restart resumes without gaps or
duplicates.

---

## Runbook

| Symptom | First checks | Action |
|---|---|---|
| Root `/ready` is 503 | `GET /nests` - which nest, what `quarantine.reason`, what `class` | retryable: watch for auto re-admission. terminal: fix the cause, restart |
| Tip lag climbing | `nuthatch_rpc_requests_total` rate, provider status | add or replace endpoints in `rpc_urls`; lower `--concurrency` if rate limited |
| A nest stuck at a block | its `quarantine.reason` on `/nests`; logs | a `getLogs` provider cap on a busy template usually wants a smaller `--window` |
| RSS approaching the ceiling | which nest, via `nuthatch_nest_*`; recent `/sql` traffic | the hot-scan is the usual cause. Restrict `/sql` at the gateway, or move the nest to its own cursor |
| Backfill crawling | `--window` versus contract sparsity; `--concurrency` | a sparse contract wants a *large* window; a dense one wants concurrency against your own node |
| Webhook backlog | `nuthatch_alert_outbox_depth`, sink availability | a drain posts eight deliveries at once with a 10 s timeout each, so one slow sink delays its own alerts, not the others'; past 10,000 undelivered alerts the oldest are shed, loudly. A `[[webhooks]]` subscription stops queueing at 5,000 and holds its cursor until the outbox drains, so its rows arrive late rather than not at all |
| Chain-id mismatch at startup | the startup error names the endpoint | an endpoint in the pool is on the wrong network. Every endpoint is verified at boot, on purpose |
| Suspect data | `nuthatch check --dir <nest>` | runs the nest's committed invariant and parity checks against recorded fixtures |

---

## Data lifecycle

**Backup.** The nest directory is the whole state. Sealed segments are content-addressed and
immutable, so they are safe to copy while the process runs. The hot store (`nuthatch.redb`) is a live
redb file: snapshot it at the filesystem level, or stop the process for a consistent copy. The
hot store is not optional: every resume marker lives in it, so a nest directory restored without it
backfills from its start block again, and with a store older than its segments it re-reads the
difference. Back the two up together.

**Retention and deletion (#2946).** Record-keeping rules ask for five to seven years (MiCA Art 68(9),
TFR Art 26, 31 CFR 1010.430, FATF R.11), and then for personal data to go.

- *How long sealed history lives.* As long as you keep the dataset; nothing expires on a timer. A
  running nest never rewrites or removes a sealed segment, except a provisional tail of under 1,000
  rows, which a later seal folds into a new segment and leaves for `nuthatch prune`. `prune` deletes
  a dataset only once no mount names it, and only with `--yes`. Keep the years by keeping the
  directory and a copy elsewhere: `nuthatch publish sync` mirrors every sealed segment and the
  catalogue, whose segment hashes say whether a copy is still the same bytes. Object lock or bucket
  retention is the bucket's to enforce, not nuthatch's.
- *How an answer is kept.* An evidence bundle (#2944) records one answer with the NID, the
  registry hash and a hash of the rows, and verifying it re-asks any nest of that NID, a
  mirror-seeded one included. A bundle holds whatever its statement selected, so it is yours to
  retain or delete. The NID does not pin a label set, so a bundle whose rows read `labels`, directly
  or through a view, records the set's `labels_sha256` (#2961), and verifying it against a nest
  holding another set, or none, fails as `labels:`; keep chain-only statements in evidence that must
  outlive a deletion. A verifier older than that release refuses such a bundle outright. A bundle
  made before #2946 over a nest that held labels names that nest's old NID, which no current nest
  reports; its rows still reproduce at the same block, so make it again against the upgraded nest
  and keep both.
- *Label sets are not part of the nest.* `labels/` and `labels.manifest.json` count toward neither
  the NID nor the data identity, no sealed byte is derived from them, bundles do not carry them and
  the mirror does not copy them. Exposure is rebuilt from them in memory at start, maintained views
  refuse to read `labels`, and the analytical memo is process-local. To delete a set, remove its
  `labels/<sha256>.json` and its entry in `labels.manifest.json`, then restart: every chain table and
  the NID stay as they were. Until #2946 a label import moved the NID, so a runtime whose mount
  record was written with labels present logs `identity drift` for it after the upgrade, and keeps
  serving the `data/<nid>` the record names. `publish sync` keys the mirror by the data identity, so
  such a nest's next sync writes a full copy under the new key; the old prefix is safe to delete
  once it lands. A bundle packed with labels still loads, as the nest without them.

**Reading sealed data without this binary.** The sealed directory is plain Parquet plus a catalogue.
[Reading Nuthatch segments without Nuthatch](reading-segments.md) is the contract: layout, catalogue
schema, ordering, and the 256-bit encoding (canonical decimal text in `Utf8`; `_dec` / `_overflow`
are view columns the SQL engine adds, not Parquet). Point another engine at the same files. Do not glob
`segments/*.parquet`, and do not expect a narrowed numeric type in the file.

**Mirroring sealed data to a bucket (RFC-0052).** `nuthatch publish sync --target <dir or
s3://bucket/prefix>` copies every non-provisional segment and the catalogue, less its provisional
entries, under `<target>/<data identity>/`, then writes `publish.json`; a second run uploads only
what changed. A provisional segment is a table's tail of under 1,000 rows, held back because the
table's next seal rewrites it. It is final once its oldest row is three hours of chain time older
than the newest row of any seal of the nest (#2084), so a nest that is still sealing publishes every
table within about three hours. An archived nest, which seals nothing more, keeps its tails, as does
a nest whose rows carry no `block_timestamp`, so the mirror never has those rows. When you know the chain
is done with the nest, stop it and run `nuthatch publish finalise --dir <nest>`, which lists the
tails, then again with `--yes`, which marks them final; the next `publish sync` uploads them.
Nothing is rewritten: the files and their hashes are unchanged. It refuses while anything holds the
nest's `nuthatch.redb`. If rows arrive after all, they start a new segment rather than folding into
the finalised one.
`dev` and `serve` do it continuously with `--publish-target`: a pass at start, one after every seal,
and one every `--publish-interval` (60 s) otherwise, with `--publish-parallelism` uploads in flight
(2). The publisher runs on its own thread, so a slow or unreachable bucket delays the mirror and never
a seal. Credentials are the usual `AWS_*` environment variables, never `nuthatch.toml`. The policy
is `s3:PutObject`, `s3:GetObject` and `s3:AbortMultipartUpload` on the prefix (HEAD is authorised
by `GetObject`) and `s3:ListBucket` on the bucket for that prefix, without which a missing object
answers 403 rather than 404. Segments upload in 8 MiB parts, so without `AbortMultipartUpload` a
failed upload leaves its parts billable until a lifecycle rule removes them. Do not grant `s3:DeleteObject`: a credential that cannot delete cannot take a published
segment away, so the mirror is append-only by policy rather than by promise. It can still overwrite
a key, which is what `doctor --publish` below catches, and bucket versioning makes that recoverable.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:AbortMultipartUpload"],
      "Resource": "arn:aws:s3:::my-bucket/nuthatch/*"
    },
    {
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::my-bucket",
      "Condition": { "StringLike": { "s3:prefix": "nuthatch/*" } }
    }
  ]
}
```

Five consecutive failures on the same object set `nuthatch_publish_dead_letter` and slow retries
tenfold until one succeeds. A runtime directory publishes per mount instead, from `[mounts.publish]`
in `mounts.toml`, and refuses `--publish-target`. `nuthatch publish status --target <target>` prints
the target, local and remote `sealed_through`, and the segments and bytes still to upload, and writes
nothing. `nuthatch doctor --publish <target>` checks every object against the local segment, so an
object replaced by hand fails it even at the same size: a filesystem mirror is hashed, and a bucket's
ETags are compared only with `--publish-etag-md5` (`--etag-md5` on `publish verify`), which is right
when the store's ETag is the MD5 of the object, as on AWS S3 without SSE-KMS or SSE-C and on MinIO.
Without it a bucket fails closed as not content-checked, and on any other store
`nuthatch publish verify --deep`, which downloads and re-hashes, is the check. `/_admin/` shows each
publishing nest's target, lag and last success.

**Seeding a nest from a mirror.** `nuthatch seed --from <mirror> --dir <nest>` fills a nest that has
not indexed with a mirror's history, so it never backfills over RPC. `<mirror>` is what `publish sync`
was given as `--target`: a path, `s3://bucket/prefix`, or the `https://` address of a public bucket.
The nest directory must be the one that was published, unedited, because the dataset is found by its
data identity. A file one side holds and the other lacks moves that identity, and so does a
`schema.json` written by a different release, so publish from a clean checkout and commit
`schema.json`. Every file is checked against its hash, a second run resumes a failed one, and the
next `dev` follows the chain from the block after the mirror ends.
Seeding needs more than the reader's mirror holds: the provisional tails, and the block the
publisher's history begins at. Both are in a seed snapshot under `<dataset>/_seed/`, written by a
running nest's `--publish-target` once it has caught up, and by `publish sync` on a stopped nest.
`publish sync` beside a running nest cannot read its store and leaves the snapshot alone. A mirror
whose history begins after the nest's declared start block is refused.
The hashes show every file is the one the mirror's catalogue names. They do not show who wrote that
catalogue or that it is true to the chain, so seed from an operator you would trust to run the nest
for you. A seed that is interrupted leaves the nest marked, and `dev` refuses it until `seed` is run
again.
A runtime seeds a mount over the admin API instead (RFC-0073 FR16): `POST /_admin/nests` with
`"seed": true` reads the mirror the request's `publish` names, else the mount's `[mounts.publish]`,
else `[runtime.publish]`, which also mirrors every dataset whose mounts name none of their own. To
rebuild a lost runtime, keep `[runtime.publish]` pointed at the bucket, and on the new box mount each
NID again with `"seed": true`; every nest comes back from the mirror and follows the chain from where
the mirror ends. The job reports progress and resumes as `docs/admin-api.md` describes.

**Restore.** Put the directory back and start. Progress resumes from the checkpoint.

**Copying a stopped nest to another machine.** Copy the whole directory and start it there. Startup
checks the copy against what its store was indexed under and refuses a store whose data no longer
matches `nuthatch.toml` (#1420): a changed decode (an event, column or `[[ipfs]]` declaration), a
changed `block_timestamps`, or a change to what the data covers, which is the chain, each contract's
address and start block, the factories and the extraction settings. Refused, the store is left
untouched: restore the setting, or remove `nuthatch.redb` and `segments/` to re-index. RPC endpoints
and the nest's name are deliberately not checked, because they cannot change a stored row, so point
the copy at its own endpoints freely. They still move the NID and the data identity, which hash
`nuthatch.toml` as written; `/` and `/nest` show both for a running nest.

**Segment identity across versions.** A segment's hash covers the Parquet file bytes, which include
the `created_by` string stamped by the arrow-rs build. Same binary means identical bytes and identical
hashes, so re-running a backfill or running the same release on two boxes produces byte-identical,
de-duplicating segments. **Across nuthatch versions built on different arrow-rs releases, segment
identity may differ** even when every decoded row is identical. Do not use a segment hash as a
cross-version equality proof; compare decoded rows for that.

**Consistency: entity reads versus derived IVM views** (balances, exposure, velocity - the three
built-in DBSP relations, not authored `views/*.sql`). The entity store and those views
advance independently, so **a read taken during a reorg window can see transient skew between them**:
`/balances` (a view) and `/sql` (over stored rows) may briefly disagree about the same block. Both
converge within a tick; neither is wrong in isolation. This matters if you **join across the two
surfaces**, because the halves may have been taken either side of a rollback. If that skew would be
visible to your users:

- prefer a **single surface** per answer (each is individually consistent), or
- pin the read at or below `sealed_through` (reported on `/ready` and in `/sql` responses' `provenance`
  block) - sealed data is past finality and never moves.

Tip-following data is inherently provisional; this is the same caveat any indexer carries at the tip,
stated explicitly rather than left to be discovered.

**Binary upgrades.** Proven in production across 0.3.0 → 0.6.0 → 0.6.2 → 1.0.0 on a box serving public
traffic throughout: each was a binary swap and a restart, with no data migration and no flag changes.
Every 4.x release since has been the same swap and restart, and so is 5.0.0 for a nest without a
`[screening]` table, which 5.0.0 refuses until it is deleted. Each release's notes carry a
**Compatibility and upgrade** section that says so, or names the migration or re-index if one is
needed.

---

## Nest lifecycle operations

The deploy unit is a **content-addressed bundle**: config, ABIs, views and skills (never label sets), plus a
manifest pinning the expected decode-registry hash.

```sh
nuthatch nest bundle <dir>                        # produce a .bundle, prints its content address
nuthatch nest publish <bundle> --registry <ref>   # publish as name@version, advance latest
nuthatch nest load <ref> --registry <ref>         # pull and install, hash-verified
nuthatch nest load <bundle|url|dir> --expect <h>  # or install directly, asserting the hash
nuthatch nest nid --dir <dir>                     # the NID a runtime stores the nest under
nuthatch nest load <nid> --registry <ref>         # pull by NID, refused unless the bundle computes to it
nuthatch nest inspect <bundle|dir> --json         # describe it without running it (RFC-0073 FR10)
```

`nest inspect` reads a `.bundle`, an unpacked bundle or a nest directory, with no runtime and no
network; a bundle is verified as `nest load` verifies it. The JSON form carries `"schema":
"nuthatch.nest-inspect/1"` and gives the NID, data identity, bundle hash (`null` for a directory),
chain, contracts, templates, factories and entities; the cargo features the nest needs (`graph` for
config schema v3 or `graph/history.toml`, `folds` for `folds/`); extraction that needs more than a
plain RPC (`archive` for `[[calls]]`, `trace` for `[extract] traces` and `[address_history]`, `state`
for `[extract] state`); and every egress: RPC URLs, webhook and alert hosts, `[[ipfs]]` declarations
with the gateways they resolve through, and offchain pull sources. An RPC URL that looks keyed is
reduced to its scheme and host and marked `redacted`; webhooks, alerts and offchain sources are shown
by host only. Without `--json` it prints the same as text. A nest that declares a feature this build
lacks fails to load here as it would anywhere else, with the error naming the feature.

`nest load` warns about the same egress list at install, IPFS gateways and offchain sources included.

A bundle carries `offchain/manifest.json`, the provenance of offchain snapshots, but not
`offchain/segments/`, because the `segments` exclusion matches at any depth: the snapshots' sources
travel with the bundle and their data does not.

The registry is **decoupled** from the binary: a filesystem path or S3-compatible object storage, with
private-nest authentication. nuthatch pulls; it never becomes the registry, and resolution stays
local-first. S3 credentials come only from the environment, through object_store's standard AWS chain:
`AWS_*` variables (static keys, web identity, container credentials), then instance metadata.
`AWS_PROFILE` is not read. The S3 backend was first verified live against Hetzner Object Storage, and
CI's versitygw job now runs it against a private bucket: `nest publish`, a runtime mount by NID through
the admin API, and each failure `code` a mount job reports (`not_found`, `access_denied`,
`verification_failed`; see [admin-api.md](admin-api.md)).

A bundle carries `nuthatch.toml` verbatim, so `nest bundle` refuses one holding a webhook `secret`, or an RPC,
webhook or alert URL that looks keyed (userinfo, a key-named query parameter, or a long token in the
path). That test is a heuristic and cannot recognise every key, so keep credentials out of the file you
bundle: pass RPC endpoints at run time with `--rpc`. `--allow-secrets` bundles anyway, for a bundle that
is never meant to leave the box.

**Upgrading a nest** (RFC-0020 named the goal, "without the resync tax"; what 4.10.1 does is
narrower than that RFC, and is stated here as it is):

```sh
# There is no upgrade command. A pre-2.0 directory is migrated once; migrate classifies the
# change and refuses a breaking one until you accept it.
nuthatch migrate --dir <runtime> --dry-run    # prints the plan, including any BREAKING changes by name
nuthatch migrate --dir <runtime>              # applies it; add --allow-breaking to accept one
```

- **A new version is a new NID**, because the NID is a content address: any edit to the nest's
  inputs, a view or a description included, yields a different NID. Its files must be regular files:
  a symbolic link anywhere in the nest, `nuthatch.redb` and `segments/` included, is refused by
  `init --from` and every command that computes the NID, because the NID cannot see what it points to.
  `dev`, `serve` and a runtime's mounts also refuse a link among the nest's top-level state names (`nuthatch.redb`,
  `segments`, `quarantine`, `maintained`, `checkpoints`, the admin token and the spill directories) and anywhere
  inside `segments/`, `quarantine/`, `maintained/`, `checkpoints/` and the spill directories, checked before anything is opened; the nest directory itself may be reached through a
  link. A runtime's shared `<root>/segments` is the operator's own and is not checked: keep it a real directory too. To keep the store or `segments/` on
  another disk, mount that disk at the path (a bind mount) rather than linking to it. Whether it is indexed again
  depends on what the edit touched. Views, `entities.toml`, `semantic.toml`, `llms.txt`, `AGENTS.md` and the
  scaffolded skill are outside the **data identity**. Label sets are outside both it and the NID (#2946), so
  importing or deleting one changes neither. On a runtime, or through `migrate`, a new NID
  whose data identity and recorded decode (registry hash) both match a dataset that holds data adopts
  that dataset's decoded facts instead of re-indexing, and says so at startup (RFC-0033 §5). An edit
  to the ABIs, contracts or anything else in the data identity is indexed from its start
  block; a single-nest directory whose decode changed refuses to start until you re-index it. Even then
  a sealed segment is content-addressed, so two datasets that decode the same contract over the same
  range hold one copy under the runtime's `segments/`. Per-derivation reuse across an NID change
  (RFC-0033, #357) is not built: entity state is rebuilt from the adopted facts, not carried over.
- **On a runtime the swap is `POST /_admin/move/<name> {"nid": "<new nid>"}`** (3.13.0): the new
  NID is mounted beside the old, caught up, then takes over the name's routes in one step, so a
  reader sees the old answers, then the new, and never an error between. The old dataset is left
  for `nuthatch prune` or `DELETE /_admin/datasets/<nid>`. For a change consumers would observe as
  removed, renamed or retyped, mount the new NID under a second alias instead and move consumers
  on their own clock; nothing in the binary serves two versions of one name.
- **`nuthatch migrate` classifies**, and only for a pre-2.0 directory: its plan names each
  `BREAKING` change per alias, and the run stops before anything moves unless `--allow-breaking`
  accepts it. A directory from 2.0 or later has nothing for it to do.

**Hosting nests on a runtime** (RFC-0027, 3.13.0). A runtime runs its own nests' lifecycle: a caller
hands it a NID and it does the rest, with no restart and no co-tenant interrupted.

- Declare the chains in `mounts.toml` and start with `--registry`. The runtime may start with nothing
  mounted; the first mount onto a chain starts that chain's cursor.
- `POST /_admin/nests {name, nid}` fetches a NID the runtime does not hold, verifies it, installs it
  at `data/<nid>/` and indexes it, reporting progress as a job. A refused mount leaves nothing behind.
- `?dry_run=true` first, to see the backfill, the per-block RPC work and the memory against the
  cursor's ceiling, and whether it would be refused.
- Suspend and resume a mount, move a name to a new NID without a gap, and unmount with
  `?reclaim=true` to free the disk once nothing else mounts the dataset.
- Meter per nest from `/metrics`: `nuthatch_nest_hot_store_bytes` and
  `nuthatch_nest_sealed_segments_bytes`.

Tenants are opaque labels the runtime refcounts; sign-in, plans, billing and per-tenant authorisation
belong to the gateway in front of it. The walkthrough is [admin-api.md](admin-api.md).

**Labels and flags** (RFC-0008):

```sh
nuthatch labels import addrs.csv --dir <nest>   # labeled set, feeds the exposure view
nuthatch audit report --from --to --json        # summarise threshold flags
nuthatch pack build --key <keypair>             # signed manifest of the registry, flags and alerts
```

---

## AI: point a coding agent at your data

The MCP server is compiled in. Wire a client to a running nest in one step - `nuthatch mcp
--print-config` prints exactly what to paste:

```sh
nuthatch dev &                       # the index the agent will query
nuthatch mcp --print-config          # copy-paste config for Claude Code / any MCP client
claude mcp add nuthatch -- nuthatch mcp --url http://127.0.0.1:8288
```

A runtime hosting several nests serves nothing at its root: point `--url` at one mount, `http://127.0.0.1:8288/<alias>` (or `/<tenant>/<alias>`). `GET /nests` lists them.

`nuthatch mcp` is a thin, fully-offline stdio bridge to the local `dev` HTTP API - it never contends
with the single writer and nothing phones home. The client launches it; you ask for your contract's
data in plain English and it writes the SQL. Tool advertisement is adaptive (RFC-0025): a nest only
advertises the tools it can actually answer. An address-history nest gets `coverage`,
`wallet_history`, `wallet_status` and `diff` instead of the event-table tools
([recipe](rotki-wallets-with-claude.md)).

A nest behind a gateway that wants a bearer token: put the token in an environment variable and name
the variable, so the token never appears in `ps` or in the client's config.

```sh
export NEST_TOKEN=…                  # or set NUTHATCH_MCP_TOKEN, which is read by default
claude mcp add nuthatch -- nuthatch mcp --url https://nest.example.com --token-env NEST_TOKEN
```

Every request then carries `Authorization: Bearer <token>`. `--print-config` prints the variable's
name, never its value, and an error body that echoes the token reaches the agent as `[redacted]`.

### Over HTTP: `/mcp`

A client that wants a URL instead of a subprocess (a hosted agent, a directory listing) can use the
nest's own `/mcp`, MCP's Streamable HTTP transport, served by `dev` and `serve` with nothing to turn
on. In a runtime it is per mount, `/<alias>/mcp`, like `/sql`.

```sh
claude mcp add --transport http nuthatch http://127.0.0.1:8288/mcp
```

It answers with the same code as `nuthatch mcp`, and each tool call is made to the mount's own
routes, so a `sql` call is a `/sql` request: read-only, under the same timeout, row cap, concurrency
gate and tenant share, counted in `/metrics`. Only the query tools are offered: `init_nest`,
`start_indexing`, `index_status` and `stop_indexing` manage processes on the host and stay on
stdio. It is stateless (no session id) and answers each POST with one JSON object; a GET is 405.
A request carrying an
`Origin` is refused with 403 unless that origin is loopback, as the MCP transport requires. That
guards `/mcp` alone, not the nest: an event nest checks no `Host`, so a web page that rebinds a DNS
name to 127.0.0.1 can still read `/sql` and the other read routes (#3002). Address-history nests
check `Host` on every route. It also means a browser client served from another origin cannot use `/mcp`
even through a gateway that authenticates it; clients that are not browsers send no `Origin`.

It is on by default because it serves nothing `/sql` and the other read routes do not already
serve, and it carries the same posture: nuthatch checks no credential. Off localhost, the gateway in
front of the node authenticates and rate-limits `/mcp` as it does `/sql`, and an operator who does
not want it offered there simply does not route it.

### Starting from nothing: `--authoring`

With `--authoring`, a client that has no nest yet can make one. The server also offers `init_nest`
(an address, and optionally a chain, alias, RPC, local ABI or start block), `start_indexing` (runs
`nuthatch dev` on that nest at `--url`, optionally with `backfill`, `rpc` and `poll_interval`) and
`index_status` (the nest's `/ready` answer and the indexer's state). They run this binary's own
`init` and `dev`, so what an agent sends is only ever their arguments.

```sh
claude mcp add nuthatch -- nuthatch mcp --authoring --dir ~/nests/usdc
```

The nest is written to `--dir`, `--url` must be a loopback address because the indexer runs on this
machine. The indexer stops when the client closes the server; a server killed outright leaves it
running, and the next server started on the same `--dir` and `--url` adopts it, which `stop_indexing`
then stops. Its log is in the system's temporary directory, named in `start_indexing`'s answer. `init_nest` resolves the ABI from Sourcify
or an explorer and `start_indexing` reads the chain from an RPC, exactly as `init` and `dev` do; the
agent is asking on your behalf, and nothing else leaves the machine.

Every tool carries MCP annotations: the query tools are `readOnlyHint: true` and
`openWorldHint: false`, and those that answer one JSON object (`status`, `tables`, `at`, `diff`,
`balance`, `top_balances`) declare an `outputSchema` and send `structuredContent`.

---

## Stability contract

Nuthatch follows **semantic versioning**, and **5.x is the stable line**. This section is the
commitment, not a description of habits: what a release on the 5.x line may do to you, what waits for
6.0, and what is deliberately outside the promise.

4.x held this promise from 4.0.0 to 4.15.2. 5.0.0 broke it twice, both for the removed WASM layer: a
`[screening]` table no longer loads, and the `screen_status` MCP tool is gone ([notes](releases/v5.0.0.md)).

### The promise, for 5.x

From 5.0.0 to the last 5.x release:

1. **Config keeps working.** A `nuthatch.toml`, `mounts.toml` or `entities.toml` that works on a 5.x
   release works on every later 5.x release, with the same meaning.
2. **Data directories upgrade drop-in.** A later 5.x opens a data directory written by an earlier 5.x
   in place: replace the binary and restart. No re-index, no re-seal, no migration command.
3. **The HTTP, SQL and MCP surfaces do not break.** No route, response field, generated table or
   column, or MCP tool is removed, renamed or retyped.

**Upgrade only.** The promise runs forwards. A later 5.x may update the on-disk format as it opens a
directory, and an earlier 5.x is not promised to read the result. To keep a way back, copy the data
directory before upgrading.

### How releases are cut on 5.x

- **A released 5.x only ever gets patch releases** (5.0.1, 5.0.2, ...), and a patch only fixes.
- **Features wait for the next minor** (5.1, 5.2, ...). A minor may add; it may not break
  anything in the table below.
- **Correctness and security fixes ship immediately**, as a patch, without waiting for a minor.
- **A correctness fix is not a break**, even where an answer changes: a wrong answer made right is
  the fix. Nuthatch never re-decodes stored history, so where rows were stored wrong the notes name
  the affected range to index again (3.13.2's Arbitrum timestamps are the model). Where a config was
  accepted but silently produced wrong data, the fix may refuse it at startup, and the refusal says
  what to change. A security fix with no compatible form may break a surface in a patch. In every one
  of these cases the release notes say so, name the fix, and explain why.

### What a minor may change, and what waits for 6.0

| Surface | A 5.x minor may | Reserved for 6.0 |
|---|---|---|
| `nuthatch.toml`, `mounts.toml`, `entities.toml` keys | add a key; deprecate one with a startup warning | remove or rename a key, or change its type or meaning |
| nest `schema_version` | bump it when the upgrade is in place and automatic | a bump that requires a re-index |
| On-disk layout (redb tables, segment layout, `manifest.json`, `schema.json`, `data/<nid>/`) | change it when the upgrade is in place and automatic | a layout needing a re-seal, a re-index or a migration command |
| HTTP routes and response shapes | add a route; add a field | remove a route, remove a field, or change a field's type or units |
| SQL: generated tables and columns (`{alias}__{event}`, the fixed columns, the event's params), authored views and entities by name | add a table or a column | remove or rename a table or column, or change a column's type |
| MCP tools | add a tool | remove or rename a tool, remove an argument, or make an optional argument required |
| CLI flags | add a flag; deprecate one with a warning | remove or rename a flag on `init`, `dev`, `sql`, `add` or `check` |
| Metric names and labels | add a metric or a label | remove or rename a `nuthatch_*` series, change its unit, or change what a label means |

**MCP tools are advertised per nest** (RFC-0025): a nest lists the tools it can answer, so discover
them with `tools/list` rather than hardcoding the list. The promise is that a tool a nest advertises
on a 5.x release is still advertised, under the same name and with compatible arguments, for that
nest on every later 5.x. Tool descriptions and the layout of result text may change; the data a
result carries does not.

**Deprecation window.** A deprecation is announced in at least one minor before removal, removal
comes **no sooner than 90 days** after that release, and removal itself waits for 6.0. The warning
names the replacement. That is the floor rather than the target: anything an operator wires into a
unit file, a scrape config or a dashboard gets longer.

### Not covered by 5.x, deliberately

Stated because a platform team will ask, and because a vague promise is worse than a narrow one.

- **Downgrades**, above. Upgrade only.
- **Off-by-default cargo features: `graph`, `folds` and `counter`.**
  None is in the default binary or the images; the separately published `nuthatch-graph-*` binaries
  enable `graph`, and with it `folds`. All three are experimental: their config keys, routes,
  on-disk state and behaviour may change or go in any 5.x release. A build that enables one is not
  covered by any line above for what that feature adds. (`graph` is RFC-0053's partial read surface
  and RFC-0060's parked endpoint; `folds` is RFC-0059, parked; `counter` is x402.)
- **The SQL dialect itself.** The tables and columns are nuthatch's and are covered; the functions and
  planner behind `/sql` are the engine's: Burrmill, on DataFusion, since 4.1, and DuckDB before it. An
  engine change that alters a function's behaviour ships in a minor, and its notes say so. The resource guards (timeout, row cap, spill cap) may tighten in a
  patch when that is the security fix.
- **Segment identity across `arrow-rs` releases.** Byte-identical segments are a correctness
  boundary, not an API, and the boundary belongs to a dependency we do not control: a segment's hash
  covers the Parquet bytes including arrow-rs's `created_by` stamp, so identical decoded rows can
  hash differently under a different build. What *is* promised is that sealed segments stay readable
  and are never rewritten; compare decoded rows, not hashes, across versions.
- **`semantic.toml`'s derived half.** Its `[table.*.footguns]` are regenerated from the ABI; your
  authored descriptions are preserved, and that half is covered.
- **Rejecting what was never read.** Since 3.13.2, `nuthatch check` fails on a `nuthatch.toml` key
  nuthatch does not read. A config using a key added in 4.2 is not promised to pass `check` on 4.1.
- **The admin UI's internals.** `/_admin` is a human surface, not an API. Its HTML and internal
  endpoints may change in any release; the JSON admin API (`docs/admin-api.md`) is covered by the
  HTTP row.
- **The `postgres-store` build's internal schema** while scaled mode is young. Scaled mode's external
  surfaces (its HTTP API, its CLI, its config) are covered like everything else.

### How the promise is checked

Partly by tests, partly by release practice, and the difference is stated here rather than left to
be found. What a test enforces in the required CI job:

- **Data directories:** `tests/upgrade_golden.rs` (#1597) copies a runtime directory written by
  v3.13.2 and never regenerated (`tests/fixtures/upgrade/`), opens it with the current build and
  checks exact values: both mount records, the NID recomputed from the stored nest, the sealed
  segment's hash, the hot store's rows and watermarks, `/sql` over sealed and hot rows, `/entity`
  point reads and an authored entity's value. It then indexes two more blocks and seals, and checks
  those too. Renaming a redb table or changing the NID derivation turns it red. The tree holds that
  one data directory and a `config-4.0` beside it; no later release has added a directory of its
  own, and none is ever rewritten.
- **Config:** the same file freezes a `nuthatch.toml`, `mounts.toml` and `entities.toml` as a 4.0
  user writes them, and checks what each key means, not only that it parses. Four more committed
  `nuthatch.toml` files must parse with no unknown key (`only_keys_nothing_reads_are_unknown`).
- **Data identity:** the decoder's registry hash for ERC-20 and tuple ABIs is pinned to the value
  3.6.1 printed (`decode/src/registry.rs`).
- **HTTP and MCP:** the core routes must exist and answer, and the generic MCP tools must be
  advertised by name.

What no test enforces yet: the fixture is one ERC-20 nest, so factories, calls, `[[ipfs]]` and
offchain data have no frozen store behind them; and there is no golden of HTTP response shapes
beyond the fields the upgrade test reads, nor of MCP tool arguments. Until there is, each release's
notes carry a checked compatibility section (what `src/cli.rs`, `src/metrics.rs`, `src/blob.rs` and
the registry did between the two tags), and a release that cannot state it is not tagged.

### History

This table covered `1.x`, then `2.x`, and was retargeted at each major **as part of cutting the
release**. At 3.0 it was not: through the whole 3.x line it still said `2.x`, the same gap #312
recorded at 1.0. The 3.x minors also did what the table reserves for a major more than once, each as
a correctness fix and each named in its notes: a config an earlier 3.x accepted was refused (3.1.0,
3.9.0), a nest had to be re-indexed (3.7.0, 3.8.0), and `POST /_admin/nests` moved from `200` to `202`
(3.13.0). 4.0 retargets the table, adds the release cadence above, and makes the correctness-fix
exception explicit rather than habitual.

---

## Upgrading to 2.0

Written **after** migrating a real deployment, not before. The numbers below are from the two-nest
Lodestar box, not from a fixture - the distinction matters, because a fixture and that box have already
disagreed about this exact behaviour once, and the box was right.

### What it costs

```text
BEFORE   882 MB   504 parquet files
$ nuthatch migrate --dir /opt/verify20
Shared 504 segment(s) into segments/ (504 duplicate copies reclaimed).
real 0m0.259s
AFTER    880 MB   252 parquet files      per-dataset leftovers: 0
```

**A quarter of a second, and nothing re-indexed.** A separate 428 MB single-nest run took 0.144s. The
migration moves files and rewrites a config; it never touches the chain.

Note the disk total barely moved, and that is not a failure: the segments were ~4 MB of that 882 MB,
and the bulk is two 393 MB redb hot stores which are per-dataset by design - mutable, reorg-affected,
and not shareable. **The file count is the measure of the collapse, not `du`.** Nests with a lot of
sealed history will see the byte saving too; these two simply had little.

Rehearse it anyway: `nuthatch migrate --dir <copy> --dry-run` prints the whole plan and changes
nothing.

### What breaks, and where it is in the table above

| Break | Table row |
|---|---|
| `roost.toml` → `mounts.toml`, `[roost]` → `[runtime]` | config keys - *rename, reserved for a major* |
| `nuthatch roost dev` → `nuthatch dev` (one command; the directory decides what runs) | CLI flags/commands |
| `nest diff` and `nest upgrade` removed - the runtime now classifies at the moment identity changes | CLI |
| On-disk layout: `nests/<name>/` → `data/<nid>/`, plus a shared content-addressed `segments/` | on-disk layout - *`nuthatch migrate` performs it* |
| `GET /nests` roster field `roost` → `runtime` | HTTP - *field rename* |
| The Starlark config front-end is gone (retired 2026-07-21, unreachable since) | config |

Every row is a break the contract reserves for a major. Nothing here was a surprise to the table,
which is the point of having written it first.

Additive in the same release, so nothing to do: `provenance` now carries `nid`, naming *which dataset*
answered rather than only how it decoded - which matters once early cutoff lets a result legitimately
come from data a different identity produced.

### A single nest has nothing to migrate

If the service runs `nuthatch dev --dir <nest>` against a directory holding a `nuthatch.toml`, the
upgrade is a **binary swap**: stop, swap, start. The layout change is to *runtime* directories, and a
solo nest does not have one. `nuthatch migrate` is for a directory containing a **`roost.toml`**; no
such file, nothing to run.

Verified on the Lodestar box: two solo nests upgraded 1.0.2 → 2.0.0 by binary swap, every table's row
count identical before and after (422 and 3,491 rows), both back at tip within seconds, no migration
invoked. Before the swap, 2.0.0 was pointed read-only at a copy of one nest's on-disk data and counted
byte-identical rows at a common block ceiling - so the compatibility was measured on real data, not
assumed from the version number.

### The order, for a runtime directory

1. `nuthatch migrate --dir <copy> --dry-run` against a copy. Read the plan.
2. Stop the service. The migration wants no writer.
3. Swap the binary, `nuthatch migrate --dir <runtime>`, start.

A breaking schema change is **named and refused** with nothing moved; add `--allow-breaking` once
consumers are ready, or mount the new version under a different alias and migrate them on their own
clock. The data is safe either way - this is about queries, not bytes.

---

## Known gaps

Stated plainly, because finding them yourself in production would be worse.

**Before exposing `/sql`:**

- **0.6.1 and earlier accept `;`-stacked SQL statements**, which combined with `COPY … TO` / `ATTACH`
  is an arbitrary file-write primitive, bounded by the service user's permissions. **Fixed in 0.6.2**
  (released 2026-07-28). If you are on 0.6.1 or earlier, upgrade before exposing `/sql` to anything -
  authentication in front does not help, because the caller is already past it.

**Operational gaps:**

- **`/sql` materialises the whole tip per query**, now **bounded**: past 2,000,000 unsealed rows the
  query is refused with `503` and the response names `sealed_through` so a caller can narrow to sealed
  data. It refuses rather than truncating, because a partial tip would silently change the answer to an
  aggregate. Generous enough to be invisible on a normal chain; it exists so a deep-finality tip turns
  into a clear error instead of an OOM that takes co-tenants with it.
- **Container images are published** to `ghcr.io/nuthatch-org/nuthatch` - `:<version>` for embedded,
  `:<version>-scaled` for the scaled build. The recipe above still works if you would rather build one.
- **Secrets live in on-disk config *in embedded mode*.** Private RPC URLs and webhook HMAC secrets sit
  in the nest's `nuthatch.toml`, so the mitigation there is filesystem permissions: `0700`, owned by
  the service user. In **scaled** mode they live in the control plane and are injected per nest, per
  worker, scoped to the cursors that worker actually holds (RFC-0022 §5, built) - write-only, so you
  can list which keys exist and never read a value back.
- **Scaled mode is built but young.** The control plane, the writer pool, cursor leases with a
  store-enforced fence, the query-FE tier and the registry pull all exist and are verified across real
  machines (runbook level 5). It has not run a production workload for anyone, and until 0.9.3 the
  writer pool did not index at all (#250) - a defect a suite of ten passing checks did not catch,
  because every one of them tested the control plane rather than the data. Weigh it accordingly.
  DataFusion federation (RFC-0013) was never built and was closed on 2026-09-08; both modes use the
  embedded engine, Burrmill.
- **No ExEx or trace/state extraction.** Colocated-reth ingestion (RFC-0003) and firehose-class
  extraction (RFC-0014) are gated on a synced node - an infrastructure decision, not a coding one.

**Correctness boundaries, documented and accepted:**

- Balances exceeding `i128` base units are omitted from derived views rather than truncated. No real
  token approaches this.
- One malformed log fails its whole `getLogs` window and retries against another endpoint rather than
  being skipped. Deliberate: silently dropping an on-chain event would be a correctness bug.
- That covers a log the endpoint mangled, not one the ABI cannot read. A well-formed log whose topic0
  this nest decodes but whose data does not fit the ABI it holds *is* dropped, logged only at `debug`
  as `decode skipped` and counted nowhere. A proxy upgrade or a wrong vendored ABI looks like this.
  It is not accepted, it is open: [RFC-0049 §2](rfcs/0049-hardening-lessons-from-an-audited-pipeline.md).
  Until it is fixed, a nest missing events it should have is worth a run at `RUST_LOG=nuthatch=debug`.
- An endpoint that leaves a log out of the middle of a `getLogs` answer is not detected at ingest;
  the sealed-history audit above finds it after the fact, by sampling.
- Segment identity may differ across nuthatch versions built on different arrow-rs releases.
- Entity reads and derived views are eventually consistent within the reorg window.

---

## Proving it works

This guide tells you how to *run* nuthatch. [`verification.md`](verification.md) tells you how to
**prove it works** - an acceptance runbook where every step has a command, an expected result, what it
proves, and what a failure means.

Worth walking before go-live, and worth handing to a second operator: a claim someone else confirmed is
worth more than one we assert. It also states which levels **we** have verified and which we have not -
scaled mode's compose stack and any multi-machine run are the honest gaps, and the ones where outside
verification is most valuable.

## Go-live checklist

Before pointing real traffic at a nuthatch deployment:

- [ ] Running a release that includes the `/sql` statement-stacking fix (post-0.6.1).
- [ ] Bound to localhost or an internal interface, with TLS and authentication in front.
- [ ] Admin surface accounted for: bound to localhost, or `--no-admin`, or a generated
      `NUTHATCH_ADMIN_TOKEN` behind TLS.
- [ ] Running as an unprivileged user; nest directory `0700`; `MemoryMax` set to the cursor budget.
- [ ] Prometheus scraping `/metrics`; alerts wired for quarantine, cursor death, tip lag, ingest
      stall and memory.
- [ ] Load balancer routes on **per-nest** `/<name>/ready`; paging on the runtime-root `/ready`.
- [ ] `nuthatch bench backfill` and `nuthatch bench query` run on your hardware and RPC; sizing
      derived from the measurements, not the projection.
- [ ] Every `rpc_urls` pool has at least two endpoints on the correct chain (verified at startup).
- [ ] Backup covering the nest directory, tested by restoring into a clean box.
- [ ] `nuthatch check` passing for each nest, with parity fixtures committed.
- [ ] A restart drill performed: SIGTERM, restart, confirm no gaps or duplicates.
- [ ] A binary upgrade rehearsed on a copy of the data directory: the 5.x promise runs forwards only,
      so the copy is the way back (see [Stability contract](#stability-contract)). A pre-2.0
      directory is rehearsed with `nuthatch migrate --dry-run` on the copy first.
- [ ] Nest onboarding process agreed. *(Adding a nest no longer restarts the runtime - `POST
      /_admin/nests` mounts one live, since 0.7.0. This line said otherwise for two releases.)*
- [ ] **The acceptance runbook walked**, at the levels matching your deployment - see
      [`verification.md`](verification.md). It is falsifiable step by step, which this checklist is
      deliberately not: a checklist records a decision, a runbook produces evidence.

//! nuthatch - be your own indexer.
//!
//! Turn any contract into a local SQL database:
//!   `nuthatch init 0xADDR`                  -> detect the chain, resolve ABI (Sourcify -> Etherscan), scaffold a nest
//!   `nuthatch dev`                          -> backfill + follow the tip -> decode -> serve an API
//!   `nuthatch sql "SELECT …"`               -> query the live tip + sealed history, as a table
//!
//! Generalised event decode over many contracts, content-addressed Parquet sealing past finality with
//! Burrmill analytics (hot ∪ cold SQL), DBSP incremental views, factories, a compliance pack, webhooks,
//! a built-in admin UI, an MCP server, and multi-nest roosts - all from one static binary. This file is
//! just the CLI front door; the engine lives in the library crate.

// glibc's malloc keeps what a large statement freed: after the QoS ingest's four whole-day
// statements the process held 1.72 GB with a 2 GB engine pool and never gave it back, and in a day
// it reached 7 GB and was throttled (2026-10-02). jemalloc peaked at 1.28 GB on the same four and
// was at 0.95 GB twenty seconds later.
#[cfg(all(target_os = "linux", not(target_env = "musl")))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// With transparent huge pages on (Debian's default), pages jemalloc purged stayed resident inside
// their huge pages: the allocations nest peaked at 2435 MiB with jemalloc holding 1527 (#1773).
// `_RJEM_MALLOC_CONF` still overrides any of these.
#[cfg(all(target_os = "linux", not(target_env = "musl")))]
#[export_name = "_rjem_malloc_conf"]
static MALLOC_CONF: &u8 = &b"thp:never,narenas:8,dirty_decay_ms:1000,background_thread:true\0"[0];

use nuthatch::{
    analytics, audit, bench, blob, check, cli, config, distribution, doctor, help, indexer, labels,
    lists, mcp, offchain, pack, project, publish, runtime, store,
};

use anyhow::{Context, Result};
use clap::CommandFactory;
use nuthatch::cli_error::Code;
use std::io::{IsTerminal as _, Write as _};

#[tokio::main]
async fn main() -> Result<()> {
    // The bare top-level help invocations (clap treats `-h`/`--help`/`help` as equivalent here) get
    // the grouped `Commands:` listing (#674) instead of clap's flat one. Anything else - subcommand
    // help, parse errors, `-V` - still goes through `Cli::parse()` untouched.
    //
    // **Typing `nuthatch` with no arguments counts** (#693). It did not, because the guard tested
    // `argv.len() == 2` and a bare invocation is length one - so the grouping shipped in 2.6.2 was
    // absent from the shortest way to ask for it, which is also the first thing a stranger types.
    //
    // It is not the same output, though, and pretending otherwise would be its own bug. A bare
    // invocation is a *usage error* - there is no subcommand - so clap writes to stderr and exits 2.
    // That is right, and it stays: a shell script running `nuthatch` by mistake must not see success.
    // Only the listing changes.
    let argv: Vec<String> = std::env::args().collect();
    let asked_for_help = argv.len() == 2 && matches!(argv[1].as_str(), "-h" | "--help" | "help");
    if asked_for_help || argv.len() == 1 {
        // `print!` panics on EPIPE (e.g. `--help | head`); clap's own help path never did
        // (`Error::exit()` swallows the io error), so match that behaviour here instead of
        // introducing a new crash on the one thing this PR touches. NIG-286.
        let rendered = help::render_top_level_help(cli::Cli::command())
            + &help::quickstart_help(nuthatch::launcher::program());
        if asked_for_help {
            let _ = std::io::stdout().write_all(rendered.as_bytes());
            return Ok(());
        }
        let _ = std::io::stderr().write_all(rendered.as_bytes());
        std::process::exit(2);
    }

    let cli = match cli::Cli::try_parse_marking_env(&argv) {
        Ok(cli) => cli,
        Err(e) => nuthatch::cli_error::refuse_usage(e, &argv),
    };
    let (reaches, json_errors) = nuthatch::cli_error::for_command(&cli.command);

    let filter = || {
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| "nuthatch=info".into())
    };
    // `init` and `add` print prose - `→`, `✓`, `·` - and a raw log line through the middle of it is
    // the one blemish on the part of the product a stranger sees first (#695). Same filter, same
    // messages, different presentation: see `help::PrettyLine`.
    let pretty = matches!(cli.command, cli::Command::Init(_) | cli::Command::Add(_));
    // `fold read` and `fold bench` print data on stdout, so their log lines go to stderr.
    #[cfg(feature = "folds")]
    let data_on_stdout = matches!(cli.command, cli::Command::Fold(_));
    #[cfg(not(feature = "folds"))]
    let data_on_stdout = false;
    // So do the logs of a command printing JSON there.
    let data_on_stdout = data_on_stdout || json_errors;
    let writer = || {
        if data_on_stdout {
            tracing_subscriber::fmt::writer::BoxMakeWriter::new(std::io::stderr)
        } else {
            tracing_subscriber::fmt::writer::BoxMakeWriter::new(std::io::stdout)
        }
    };
    match cli.log_format {
        cli::LogFormat::Text if pretty => tracing_subscriber::fmt()
            .with_env_filter(filter())
            .with_writer(writer())
            .with_target(false)
            .with_ansi(false)
            .event_format(help::PrettyLine)
            .init(),
        // Text stays exactly as it was: no target (the crate is the only binary running), env-filter
        // default `nuthatch=info`.
        cli::LogFormat::Text => tracing_subscriber::fmt()
            .with_env_filter(filter())
            .with_writer(writer())
            .with_target(false)
            .with_ansi(log_ansi(
                if data_on_stdout {
                    std::io::stderr().is_terminal()
                } else {
                    std::io::stdout().is_terminal()
                },
                std::env::var_os("NO_COLOR").as_deref(),
            ))
            .init(),
        // One JSON object per line for a log aggregator. Every `tracing::info!(block = .., tip = ..,
        // "…")` field (the at-tip heartbeat, RFC #302) lands as its own JSON key instead of being
        // interpolated into a message string, so it's queryable without a text parser.
        cli::LogFormat::Json => tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter())
            .with_writer(writer())
            .init(),
    }

    nuthatch::count::alive(&cli.command); // RFC-0054 hook
    if let Err(e) = run(cli.command).await {
        std::process::exit(nuthatch::cli_error::report(&e, reaches, json_errors));
    }
    Ok(())
}

async fn run(command: cli::Command) -> Result<()> {
    match command {
        cli::Command::Init(args) => {
            let (json, began) = (args.json, std::time::Instant::now());
            let result = project::init(args).await;
            // Before main reports an error, so the line follows the outcome either way.
            nuthatch::feedback::print("init", began.elapsed(), json);
            result
        }
        cli::Command::Count(a) => nuthatch::count::run(a).await, // RFC-0054 hook
        cli::Command::Add(args) => project::add(args).await,
        // **One command for 1..N nests** (RFC-0032). The runtime hosts a single nest or many; which
        // one you get is a property of the directory, not a decision an operator has to make before
        // they know which they want. A `mounts.toml` means a multi-nest runtime, a `nuthatch.toml`
        // means one nest, and the pre-2.0 `mounts dev` split is gone.
        cli::Command::Dev(args) => {
            if args.detach {
                let began = std::time::Instant::now();
                let result = nuthatch::detach::start(
                    &args.dir,
                    &args.listen,
                    args.json,
                    args.wait_rows
                        .then(|| std::time::Duration::from_secs(args.wait_timeout)),
                )
                .await;
                nuthatch::feedback::print("dev", began.elapsed(), args.json);
                return result;
            }
            run_dev_foreground(args).await
        }
        cli::Command::Serve(args) if args.runtime.is_some() || args.follow.is_some() => {
            nuthatch::audit_log::install(&args.audit)?;
            nuthatch::reader::serve(args).await
        }
        cli::Command::Serve(args) => {
            nuthatch::audit_log::install(&args.audit)?;
            indexer::serve_role(args).await
        }
        #[cfg(feature = "postgres-store")]
        cli::Command::Worker(args) => {
            let id = match args.id {
                Some(id) => id,
                None => hostname_or_bail()?,
            };
            let cp = nuthatch::controlplane::ControlPlane::connect(&args.control_db)?;
            let hosts = nuthatch::worker::Hosts::from_chains(&args.hot_store, &args.chains)?;
            nuthatch::worker::run(
                cp,
                hosts,
                &id,
                args.budget_mb,
                !args.no_secrets,
                nuthatch::worker::NestPaths {
                    root: std::path::PathBuf::from(&args.nest_root),
                    cache: std::path::PathBuf::from(&args.nest_cache),
                    registry: args.registry.clone(),
                },
            )
            .await
        }
        #[cfg(not(feature = "postgres-store"))]
        cli::Command::Worker(_) => anyhow::bail!(
            "`nuthatch worker` is part of the scaled build, which this embedded binary is not. Use \
             the `nuthatch-scaled-<target>.tar.gz` attached to the release, or the \
             `ghcr.io/nuthatch-org/nuthatch:<version>-scaled` image."
        ),
        #[cfg(feature = "postgres-store")]
        cli::Command::Control(args) => nuthatch::control_api::run(&args.listen, &args.db).await,
        #[cfg(not(feature = "postgres-store"))]
        cli::Command::Control(_) => anyhow::bail!(
            "`nuthatch control` is part of the scaled build, which this embedded binary is not. Use \
             the `nuthatch-scaled-<target>.tar.gz` attached to the release, or the \
             `ghcr.io/nuthatch-org/nuthatch:<version>-scaled` image."
        ),
        cli::Command::Sql(args) => run_sql(args).await,
        #[cfg(feature = "watch")]
        cli::Command::Watch(args) => nuthatch::watch::run(args).await,
        #[cfg(feature = "verifiable")]
        cli::Command::Repro(args) => nuthatch::repro::run(args),
        cli::Command::Diff(args) => run_diff(args).await,
        cli::Command::Stop(a) => nuthatch::detach::stop(&a.dir, a.json).await,
        cli::Command::Offchain(args) => match args.what {
            cli::OffchainWhat::Drop(args) => offchain::drop_file(
                std::path::Path::new(&args.dir),
                std::path::Path::new(&args.file),
                &args.table,
            ),
            cli::OffchainWhat::Pull(args) => {
                let cli::PullFormat::Json = args.format;
                let opts = offchain::PullOptions {
                    max_bytes: args.max_bytes,
                    timeout: std::time::Duration::from_secs(args.timeout_secs),
                    attempts: args.attempts,
                    headers: offchain::resolve_header_env(&args.header_env)?,
                    allow_loopback_http: args.allow_loopback_http,
                    stale_after_secs: args.stale_after_secs,
                    ..Default::default()
                };
                offchain::pull_json(
                    std::path::Path::new(&args.dir),
                    &args.source,
                    &args.table,
                    &opts,
                )
                .await
            }
        },
        cli::Command::Publish(args) => match args.what {
            cli::PublishWhat::Sync(a) => {
                publish::run_sync(std::path::Path::new(&a.dir), &a.target, a.dry_run).await
            }
            cli::PublishWhat::Verify(a) => {
                publish::run_verify(std::path::Path::new(&a.dir), &a.target, a.deep, a.etag_md5)
                    .await
            }
            cli::PublishWhat::Status(a) => {
                publish::run_status(std::path::Path::new(&a.dir), &a.target).await
            }
            cli::PublishWhat::Finalise(a) => {
                publish::run_finalise(std::path::Path::new(&a.dir), a.yes)
            }
        },
        cli::Command::Seed(a) => nuthatch::seed::run(std::path::Path::new(&a.dir), &a.from).await,
        cli::Command::Partitions(a) => nuthatch::address_partitions::run(&a).await,
        cli::Command::Mcp(args) => {
            // A client launches the server from a directory of its choosing, so the nest's is fixed now.
            let authoring = args
                .authoring
                .then(|| std::path::absolute(&args.dir))
                .transpose()?;
            if args.print_config {
                match args.client {
                    Some(client) => mcp::print_one_client_config(
                        client,
                        &args.url,
                        args.token_env.as_deref(),
                        authoring.as_deref(),
                    ),
                    None => mcp::print_client_config(
                        &args.url,
                        args.token_env.as_deref(),
                        authoring.as_deref(),
                    ),
                }
                Ok(())
            } else {
                mcp::serve(args.url, args.token_env, authoring).await
            }
        }
        cli::Command::Settle(args) => {
            #[cfg(feature = "counter")]
            {
                nuthatch::settle::run(args)
            }
            #[cfg(not(feature = "counter"))]
            {
                let _ = args;
                anyhow::bail!(
                    "nuthatch settle needs a source build with the `counter` feature (no release carries it)"
                )
            }
        }
        cli::Command::Check(args) => check::check(args),
        cli::Command::Schema(args) => project::regen(args).await,
        cli::Command::Bench(args) => match args.what {
            cli::BenchWhat::Backfill(a) => bench::backfill(a).await,
            cli::BenchWhat::Query(a) => bench::query(a),
        },
        cli::Command::Doctor(args) => doctor::run(args).await,
        cli::Command::Labels(args) => run_labels(args),
        cli::Command::Lists(args) => run_lists(args).await,
        cli::Command::Pack(args) => pack::run(args, &now_stamp()),
        cli::Command::Audit(args) => audit::run(args).await,
        cli::Command::Evidence(args) => nuthatch::evidence::run(args).await,
        cli::Command::Nest(args) => match args.what {
            cli::NestWhat::Bundle(a) => blob::bundle(
                std::path::Path::new(&a.dir),
                a.out.as_deref().map(std::path::Path::new),
                a.as_dir,
                a.allow_secrets,
            ),
            cli::NestWhat::Load(a) => match a.registry.as_deref() {
                Some(registry) => {
                    distribution::load_from_registry(
                        registry,
                        &a.bundle,
                        a.dir.as_deref().map(std::path::Path::new),
                    )
                    .await
                }
                None => {
                    blob::load(
                        &a.bundle,
                        a.dir.as_deref().map(std::path::Path::new),
                        a.expect.as_deref(),
                    )
                    .await
                }
            },
            cli::NestWhat::Publish(a) => {
                distribution::publish_cli(
                    &a.registry,
                    std::path::Path::new(&a.bundle),
                    a.as_ref.as_deref(),
                )
                .await
            }
            cli::NestWhat::Nid(a) => {
                println!("{}", nuthatch::migrate::nid_of(std::path::Path::new(&a.dir))?);
                Ok(())
            }
            cli::NestWhat::Inspect(a) => {
                nuthatch::inspect::run(std::path::Path::new(&a.target), a.json)
            }
            cli::NestWhat::RenameAlias(a) => {
                project::rename_alias(std::path::Path::new(&a.dir), &a.old, &a.new)
            }
        },
        cli::Command::SkillRefs => {
            nuthatch::skill::write_refs(std::path::Path::new("."))?;
            println!(
                "✓ regenerated {}/cli-reference.md",
                nuthatch::skill::SKILL_DIR
            );
            Ok(())
        }
        cli::Command::PortReport(a) => {
            nuthatch::port_report::print_report(std::path::Path::new(&a.dir))
        }
        cli::Command::PortEmit(a) => nuthatch::port_emit::run(a),
        cli::Command::GraphValidate(a) => nuthatch::graph_validate::run(a).await,
        #[cfg(feature = "folds")]
        cli::Command::Fold(cmd) => nuthatch::folds::run(cmd),
        cli::Command::Migrate(a) => nuthatch::migrate::run(std::path::Path::new(&a.dir), a.dry_run, a.allow_breaking),
        cli::Command::Prune(a) => {
            nuthatch::prune::run(std::path::Path::new(&a.dir), a.yes)
        }
        cli::Command::Recipe(args) => match args.what {
            cli::RecipeWhat::List => {
                nuthatch::recipes::list_cli();
                Ok(())
            }
            cli::RecipeWhat::Add(a) => nuthatch::recipes::add_cli(
                std::path::Path::new(&a.dir),
                &a.name,
                a.alias.as_deref(),
                a.fiat().as_ref(),
            ),
        },
        cli::Command::Metadata(args) => match args.what {
            cli::MetadataWhat::Fetch(a) => {
                nuthatch::metadata::fetch_cli(std::path::Path::new(&a.dir), a.rpc).await
            }
        },
    }
}

/// A coarse wall-clock stamp for the `created` field of a manifest (provenance, not a correctness path).
fn now_stamp() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    format!("unix:{secs}")
}

/// `nuthatch lists …` - manage sanctions/watch lists as content-addressed snapshots (RFC-0008 C2).
async fn run_lists(args: cli::ListsArgs) -> Result<()> {
    use std::path::{Path, PathBuf};
    match args.what {
        cli::ListsWhat::Fetch(a) => {
            let dir = PathBuf::from(&a.dir);
            let (hash, count) = lists::fetch(
                &dir,
                &a.list,
                a.url.as_deref(),
                a.file.as_deref().map(Path::new),
            )
            .await?;
            println!(
                "✓ fetched {count} sanctioned address(es) → lists/{}.json",
                &hash[..16]
            );
            Ok(())
        }
        cli::ListsWhat::List(a) => {
            let dir = PathBuf::from(&a.dir);
            for (hash, count) in lists::snapshots(&dir) {
                println!("{hash}  {count} address(es)");
            }
            Ok(())
        }
    }
}

/// `nuthatch labels …` - manage the compliance annotation substrate (RFC-0008 C1).
fn run_labels(args: cli::LabelsArgs) -> Result<()> {
    use std::path::{Path, PathBuf};
    match args.what {
        cli::LabelsWhat::Import(a) => {
            let dir = PathBuf::from(&a.dir);
            let (hash, count) = labels::import(&dir, Path::new(&a.file))?;
            println!(
                "✓ imported {count} labeled address(es) → labels/{}.json",
                &hash[..16]
            );
            println!("  (content-addressed: re-importing the same set is idempotent)");
            Ok(())
        }
        cli::LabelsWhat::List(a) => {
            let dir = PathBuf::from(&a.dir);
            let set = labels::load(&dir);
            println!(
                "{} labeled address(es) loaded from {}/labels/",
                set.len(),
                a.dir
            );
            Ok(())
        }
    }
}

/// `nuthatch diff` (RFC-0071): the range story, or with `--flow` the token flow. A local store is read
/// through the same pipeline `GET /diff` runs; a running instance's story is asked of that route, so
/// both answer with one document.
async fn run_diff(args: cli::DiffArgs) -> Result<()> {
    use nuthatch::diff;
    let mode = if args.flow {
        diff::Mode::Flow
    } else {
        diff::Mode::Story
    };
    let top = diff::Ask::top_or_default(mode, args.top)?;
    let tx = match &args.tx {
        Some(t) => {
            let t = t.to_ascii_lowercase();
            let hex = t.strip_prefix("0x").unwrap_or("");
            if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                anyhow::bail!("--tx {t} is not a transaction hash (0x and 64 hex digits)");
            }
            Some(t)
        }
        None => None,
    };
    let dir = std::path::PathBuf::from(&args.dir);
    let local_config = config::Config::load(&dir).ok();
    let explicit = match (args.since_last, args.block, args.from, args.to, &tx) {
        (true, ..) => None,
        (_, Some(b), ..) => Some((b, b)),
        (_, None, Some(f), Some(t), _) => Some((f, t)),
        (_, None, _, _, Some(hash)) => {
            let configured = local_config
                .as_ref()
                .map(|c| c.nest.rpc_urls.clone())
                .unwrap_or_default();
            let urls = nuthatch::rpc::select_rpcs(&args.rpc, configured);
            if urls.is_empty() {
                anyhow::bail!(
                    "--tx needs its block: pass --block N, or --rpc for one receipt lookup"
                );
            }
            let rpc = nuthatch::rpc::RpcClient::new(urls)?;
            let block = rpc.transaction_block(hash).await.with_context(|| {
                "looking up the transaction's block; pass --block N to skip the lookup".to_string()
            })?;
            let Some(b) = block else {
                anyhow::bail!("no receipt for {hash} at the RPC: it is not mined on this chain");
            };
            Some((b, b))
        }
        _ => anyhow::bail!("name what to diff: --tx, --block, --from with --to, or --since-last"),
    };

    let backend = SqlBackend::open(&args.dir, &args.url).await?;
    let mut history_nest = local_config
        .as_ref()
        .is_some_and(|c| c.address_history.is_some());
    // With no config here, the instance says what it is: an address-history nest has no /sql.
    if !history_nest && mode == diff::Mode::Flow && matches!(backend, SqlBackend::Http { .. }) {
        history_nest = backend
            .get_json("/ready")
            .await
            .is_ok_and(|r| r["mode"] == "address_history");
    }
    if let (true, SqlBackend::Local { dir, .. }) = (history_nest, &backend) {
        let dir = dir.clone();
        // Reopened with address history's page cache, not the event store's gigabyte.
        drop(backend);
        let cfg = local_config
            .as_ref()
            .expect("an address-history config was read");
        return diff_history_local(&dir, cfg, explicit, tx, mode, top, &args).await;
    }
    // The running instance tells the story itself, and an address-history nest its flow too, since
    // it has no /sql; an event nest's flow is still drawn here from /sql.
    if matches!(backend, SqlBackend::Http { .. }) && (mode == diff::Mode::Story || history_nest) {
        let (from, to, cursor) = match explicit {
            Some((f, t)) => (f, t, None),
            None if history_nest => anyhow::bail!(
                "--since-last over --url needs the nest's store; give --from and --to, or stop \
                 `dev` and run it against the directory"
            ),
            None => {
                let ready = backend.get_json("/ready").await?;
                let nest = backend.get_json("/nest").await?;
                let summary = backend.get_json("/").await?;
                let sealed = ready["sealed_through"].as_u64().unwrap_or(0);
                let start = summary["start_block"].as_str().and_then(|s| s.parse().ok());
                let id = nest["data_identity"].as_str().map(str::to_string);
                match next_since_last(id.as_deref(), start, sealed)? {
                    Some(x) => x,
                    None => return Ok(()),
                }
            }
        };
        let format = match (args.format, mode) {
            (diff::Format::Text, _) => "text",
            (diff::Format::Markdown, _) => "markdown",
            (diff::Format::Json, _) => "json",
            (diff::Format::Dot, diff::Mode::Flow) => "dot",
            (diff::Format::Mermaid, diff::Mode::Flow) => "mermaid",
            (diff::Format::Dot | diff::Format::Mermaid, _) => anyhow::bail!(
                "--format dot and mermaid draw the flow: add --flow, or use text, markdown or json"
            ),
        };
        // The route takes a transaction with its block, and a range as from and to.
        let mut q: Vec<(&str, String)> = match &tx {
            Some(_) => vec![("block", from.to_string())],
            None => vec![("from", from.to_string()), ("to", to.to_string())],
        };
        q.push(("top", top.to_string()));
        q.push(("format", format.to_string()));
        if mode == diff::Mode::Flow {
            q.push(("flow", "true".into()));
        }
        if let Some(t) = &tx {
            q.push(("tx", t.clone()));
        }
        if args.final_only {
            q.push(("final_only", "true".into()));
        }
        print!("{}", backend.get_text("/diff", &q).await?);
        if let Some((path, block)) = cursor {
            diff::write_cursor(&path, block)?;
        }
        return Ok(());
    }

    let tables: Vec<nuthatch::registry::TableSchema>;
    let ctx = match &backend {
        SqlBackend::Local { dir, store } => {
            let data_identity = blob::build_manifest(dir, None)
                .ok()
                .map(|m| m.data_identity());
            let facts = match &local_config {
                Some(cfg) => diff::Facts::from_config(cfg, data_identity),
                None => diff::Facts {
                    data_identity,
                    ..Default::default()
                },
            };
            tables = match &local_config {
                Some(cfg) => {
                    let reg = nuthatch::registry::from_nest(dir, cfg)?;
                    indexer::full_schema(&reg, indexer::call_registry(dir, cfg)?.as_ref(), cfg)
                }
                None => {
                    let raw =
                        std::fs::read_to_string(dir.join("schema.json")).with_context(|| {
                            format!(
                                "{} has neither nuthatch.toml nor schema.json",
                                dir.display()
                            )
                        })?;
                    let v: serde_json::Value = serde_json::from_str(&raw)?;
                    serde_json::from_value(v["tables"].clone()).context("reading schema.json")?
                }
            };
            diff::NestContext::gather(dir, store, facts)?
        }
        SqlBackend::Http { .. } => {
            let mut ctx = diff::NestContext {
                version: env!("CARGO_PKG_VERSION").to_string(),
                ..Default::default()
            };
            let ready = backend.get_json("/ready").await?;
            let summary = backend.get_json("/").await?;
            let nest = backend.get_json("/nest").await?;
            ctx.indexed_head = ready["last_block"].as_u64();
            ctx.sealed_through = ready["sealed_through"].as_u64().unwrap_or(0);
            ctx.start_block = summary["start_block"].as_str().and_then(|s| s.parse().ok());
            ctx.data_identity = nest["data_identity"].as_str().map(str::to_string);
            ctx.name = nest["name"].as_str().unwrap_or_default().to_string();
            ctx.chain = nest["chain"].as_str().unwrap_or_default().to_string();
            ctx.chain_id = nest["chain_id"].as_u64();
            for c in nest["contracts"].as_array().into_iter().flatten() {
                if let (Some(a), Some(alias)) = (c["address"].as_str(), c["alias"].as_str()) {
                    ctx.aliases
                        .insert(a.to_ascii_lowercase(), alias.to_string());
                }
            }
            if let Some(cfg) = &local_config {
                ctx.name = cfg.nest.name.clone();
                ctx.chain = cfg.nest.chain.clone();
                ctx.chain_id = Some(cfg.nest.chain_id);
                for c in &cfg.contracts {
                    ctx.aliases
                        .insert(c.address.to_ascii_lowercase(), c.alias.clone());
                }
            }
            ctx.add_files(&dir);
            let t = backend.get_json("/tables").await?;
            tables = serde_json::from_value(t["tables"].clone()).context("reading /tables")?;
            ctx
        }
    };
    let (from, to, cursor) = match explicit {
        Some((f, t)) => (f, t, None),
        None => match next_since_last(
            ctx.data_identity.as_deref(),
            ctx.start_block,
            ctx.sealed_through,
        )? {
            Some(x) => x,
            None => return Ok(()),
        },
    };
    let (stories, warnings) = diff::stories(&dir, &tables)?;
    for w in &warnings {
        eprintln!("semantic.toml: {w}");
    }
    let ask = diff::Ask {
        req: diff::Request { from, to, tx },
        mode,
        top,
        final_only: args.final_only,
    };
    let inputs = diff::Inputs {
        tables: &tables,
        ctx: &ctx,
        stories: &stories,
        warnings,
        history: None,
    };
    let produced = diff::produce(&backend, inputs, &ask).await?;
    print!("{}", produced.render(args.format, top)?);
    if let Some((path, block)) = cursor {
        diff::write_cursor(&path, block)?;
    }
    Ok(())
}

/// `nuthatch diff` over an address-history nest's own store (RFC-0071 §15 step 4). The store is only
/// read: nothing is seeded or migrated, so the nest is as it was after.
#[allow(clippy::too_many_arguments)]
async fn diff_history_local(
    dir: &std::path::Path,
    cfg: &config::Config,
    explicit: Option<(u64, u64)>,
    tx: Option<String>,
    mode: nuthatch::diff::Mode,
    top: usize,
    args: &cli::DiffArgs,
) -> Result<()> {
    use nuthatch::{address_history::AddressHistory, diff, diff_history};
    let store = store::Store::open_with_cache(
        &dir.join(config::DB_FILE),
        nuthatch::address_mode::STORE_CACHE_BYTES,
    )?;
    let history = AddressHistory::reader(store, cfg.nest.chain_id);
    let data_identity = diff_history::data_identity(dir);
    let facts = diff_history::facts(cfg, data_identity.clone());
    let (from, to, cursor) = match explicit {
        Some((f, t)) => (f, t, None),
        None => match next_since_last(
            data_identity.as_deref(),
            facts.start_block,
            history.head()?.unwrap_or(0),
        )? {
            Some(x) => x,
            None => return Ok(()),
        },
    };
    let rows = history.diff_snapshot((from, to))?;
    let ask = diff::Ask {
        req: diff::Request { from, to, tx },
        mode,
        top,
        final_only: args.final_only,
    };
    let produced = diff_history::produce(dir, facts, &rows, &ask).await?;
    print!("{}", produced.render(args.format, top)?);
    if let Some((path, block)) = cursor {
        diff::write_cursor(&path, block)?;
    }
    Ok(())
}

/// The `--since-last` range and where its cursor goes once the diff is printed, or `None`, said on
/// stderr, when nothing new is sealed.
#[allow(clippy::type_complexity)]
fn next_since_last(
    data_identity: Option<&str>,
    start: Option<u64>,
    sealed_through: u64,
) -> Result<Option<(u64, u64, Option<(std::path::PathBuf, u64)>)>> {
    let Some(id) = data_identity else {
        anyhow::bail!(
            "--since-last keys its cursor by the nest's data identity, and none could be computed \
             for this nest"
        );
    };
    let Some(path) = nuthatch::diff::cursor_path(id) else {
        anyhow::bail!("--since-last needs $XDG_STATE_HOME or $HOME to keep its cursor in");
    };
    let cursor = nuthatch::diff::read_cursor(&path)?;
    match nuthatch::diff::since_last(cursor, start, sealed_through) {
        Some((from, to)) => Ok(Some((from, to, Some((path, to))))),
        None => {
            eprintln!(
                "Nothing sealed since the last diff: it ended at block {}, and the nest is sealed \
                 through {}.",
                cursor
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "none".into()),
                sealed_through
            );
            Ok(None)
        }
    }
}

impl nuthatch::diff::Source for SqlBackend {
    async fn query(&self, sql: &str) -> Result<analytics::QueryOutput> {
        SqlBackend::query(self, sql).await
    }
}

/// `nuthatch sql [query]` - read-only SQL over the nest's data (live tip ∪ sealed history). With a
/// query, one-shot to a table (`--json` to pipe). Without, an interactive REPL. The terminal-native
/// front door to querying, so a user never needs curl to poke at their own data (RFC-0015).
async fn run_sql(args: cli::SqlArgs) -> Result<()> {
    let backend = SqlBackend::open(&args.dir, &args.url).await?;
    match args.query.clone() {
        Some(query) => {
            let (out, behind) = backend.query_noting_lag(&query).await?;
            if args.json {
                for row in &out.rows {
                    println!("{row}");
                }
            } else {
                print_table(&out);
            }
            report_caveats(&out);
            if let Some(line) = behind {
                eprintln!("{line}");
            }
            Ok(())
        }
        None => repl(backend).await,
    }
}

/// Everything about a result that the rows themselves do not say. To **stderr**, so `--json` stays a
/// clean pipe and the caveat still reaches a human watching the terminal.
///
/// The degraded line is the one that matters (#435). `nuthatch sql`'s default rendering is a table of
/// rows, and a `degraded` field the CLI declined to print would be exactly the invisible signal the
/// issue is about - the whole point is that a caller who ignores the flag still gets told. A reduced
/// table looks identical to a small one from here, so absent the line the operator sums a column and
/// gets a confident wrong number off their own machine.
/// A maintained entity is folded in memory by the running node and never written to disk, so a query
/// with no node running cannot see it (#1577). Say that, rather than leave "does not exist" standing.
fn offline_entity_hint(dir: &std::path::Path, raw: &str) -> Option<String> {
    let marker = "Table with name ";
    let name = raw[raw.find(marker)? + marker.len()..]
        .split_whitespace()
        .next()?;
    let declared = nuthatch::entities::load(dir).ok()?;
    declared
        .iter()
        .any(|e| e.name.eq_ignore_ascii_case(name))
        .then(|| {
            format!(
                "`{name}` is a maintained entity: the running node keeps it in memory and it is not \
                 stored on disk, so it cannot be read with no node running. Start `nuthatch dev` and \
                 run this again (`nuthatch sql` then goes through it), or GET /derived/{name}."
            )
        })
}

fn report_caveats(out: &analytics::QueryOutput) {
    for line in caveats(out) {
        eprintln!("{line}");
    }
}

/// The caveat lines themselves, split out from the printing so they can be asserted. A test that had
/// to capture stderr would be asserting the plumbing; this asserts the decision.
fn caveats(out: &analytics::QueryOutput) -> Vec<String> {
    let mut lines = Vec::new();
    if out.truncated {
        lines.push("(result truncated at 50000 rows)".to_string());
    }
    if out.tip_unavailable {
        // Whole-answer, not per-table (#472): the live tip could not be scanned at all, so this result
        // is sealed history only and misses everything since the last seal, on every table.
        lines.push(
            "warning: the hot tip could not be scanned. This result is sealed history only and \
             misses everything indexed since the last seal. Check the node's logs for the cause."
                .to_string(),
        );
    }
    if out.degraded() {
        // Phrased about the *nest*, not about this result, and it has to be. `define_views` builds
        // its table set from schema ∪ manifest ∪ hot and never sees the SQL, so `degraded_tables` is
        // a property of the nest - on a two-table nest with one bad segment, a query over the healthy
        // table is complete and correct, and "these rows are INCOMPLETE" would be a false statement
        // about a true flag. `SELECT 1` and `.tables` make it plainer: neither has rows drawn from any
        // of these tables, and neither has a total to understate.
        //
        // Cause-neutral for the same reason. The degraded set also carries the view whose whole-table
        // DDL failed with every segment binding fine (issue #434's shape), so "could not be read"
        // sends the operator hunting a corrupt file that provably is not there.
        lines.push(format!(
            "warning: this nest could not serve complete cold data for {}. Any result drawing on {} \
             is INCOMPLETE and totals over {} are understated. Check the node's logs for the cause.",
            out.degraded_tables
                .iter()
                .cloned()
                .collect::<Vec<_>>()
                .join(", "),
            if out.degraded_tables.len() == 1 {
                "it"
            } else {
                "them"
            },
            if out.degraded_tables.len() == 1 {
                "it"
            } else {
                "them"
            }
        ));
    }
    lines
}

/// Foreground `dev`. The feedback line is printed once, at the first of: the first indexed row (the
/// moment the operator can tell it worked), or the command ending (failure, or a clean stop before
/// any row). It is never repeated; a signal that kills the process outright prints nothing more.
async fn run_dev_foreground(args: Box<cli::DevArgs>) -> Result<()> {
    let (listen, json, began) = (args.listen.clone(), args.json, std::time::Instant::now());
    let watch =
        nuthatch::feedback::enabled(json, std::env::var("NUTHATCH_NO_FEEDBACK").ok().as_deref());
    let inner = dev_foreground_inner(args);
    tokio::pin!(inner);
    let mut printed = !watch;
    let landed = nuthatch::detach::rows_landed(&listen);
    tokio::pin!(landed);
    loop {
        tokio::select! {
            result = &mut inner => {
                if !printed {
                    nuthatch::feedback::print("dev", began.elapsed(), json);
                }
                return result;
            }
            () = &mut landed, if !printed => {
                printed = true;
                nuthatch::feedback::print("dev", began.elapsed(), json);
            }
        }
    }
}

async fn dev_foreground_inner(args: Box<cli::DevArgs>) -> Result<()> {
    // Before anything binds, so every listener this process opens is recorded (#3095).
    nuthatch::audit_log::install(&args.audit)?;
    nuthatch::analytics::check_engine_choice(
        std::env::var(nuthatch::analytics::ENV_ENGINE)
            .ok()
            .as_deref(),
    )?;
    let dir = std::path::PathBuf::from(&args.dir);
    if dir.join(nuthatch::runtime::MOUNTS_FILE).exists()
        || dir.join(nuthatch::runtime::LEGACY_ROOST_FILE).exists()
    {
        if args.publish_target.is_some() {
            anyhow::bail!(
                "--publish-target mirrors a single nest; a runtime directory publishes per \
                 mount, from `[mounts.publish]` in mounts.toml (RFC-0052 S2)"
            );
        }
        if args.audit_rpc.is_some() {
            anyhow::bail!(
                "--audit-rpc audits a single nest; for a runtime directory run `nuthatch \
                 audit sealed --dir <nest>` against each nest instead"
            );
        }
        if args.bloom_check.is_some() {
            anyhow::bail!(
                "--bloom-check is read by a single nest's `dev`, not by a runtime directory"
            );
        }
        if args.history_source.is_some() {
            anyhow::bail!(
                "--history-source backfills a single nest; a runtime directory reads every \
                 mount's history from its chain's RPC (docs/history-from-xatu.md)"
            );
        }
        for (flag, set) in [
            ("--trace-rpc", !args.trace_rpc.is_empty()),
            ("--write-token-env", args.write_token_env.is_some()),
        ] {
            if set {
                anyhow::bail!(
                    "{flag} serves an address-history nest, which runs alone, not in a runtime"
                );
            }
        }
        let flight = args.flight();
        let hosts = nuthatch::host_names::HostNames::declared(&args.local_host, &args.public_host)?;
        runtime::dev(
            dir,
            args.listen,
            args.rpc,
            args.rpc_fallback,
            args.backfill,
            args.seal_direct,
            args.concurrency,
            args.ipfs_window_deadline,
            args.ipfs,
            args.state_rpc,
            args.window,
            args.no_admin,
            args.fail_fast,
            nuthatch::freshness::Freshness::from_flags(args.poll_interval, args.finality_only),
            args.cors,
            args.registry,
            args.max_bundle_mb,
            flight,
            hosts,
        )
        .await
    } else {
        indexer::dev(*args).await
    }
}

/// Whether text logs may carry colour codes: only to a terminal, and never when `NO_COLOR` is set
/// to anything non-empty (no-color.org). A redirected log with escapes in it defeats `grep`.
fn log_ansi(is_terminal: bool, no_color: Option<&std::ffi::OsStr>) -> bool {
    is_terminal && no_color.is_none_or(|v| v.is_empty())
}

/// A failed `nuthatch sql` query as the terminal shows it: the hint first, then one line of the
/// engine's own words, with DataFusion's bug-report request dropped, and the hint's pointers at the
/// REPL's dot-commands.
fn sql_failure_message(raw: &str) -> String {
    const BUG_REPORT: &str = "This issue was likely caused by a bug in DataFusion";
    let (engine, hint) = match raw.split_once("\n\nhint: ") {
        Some((engine, hint)) => (engine, Some(hint)),
        None => (raw, None),
    };
    let engine = match engine.find(BUG_REPORT) {
        Some(at) => {
            let end = engine[at..].find('\n').map_or(engine.len(), |n| at + n);
            format!("{}{}", &engine[..at], &engine[end..])
        }
        None => engine.to_string(),
    };
    let engine = engine.trim();
    let Some(hint) = hint else {
        return engine.to_string();
    };
    let hint = nuthatch::sql_errors::for_surface(hint, nuthatch::sql_errors::Surface::Repl);
    let first = engine.lines().next().unwrap_or_default();
    format!("{hint}\n\n{first}")
}

/// Source bytes of unsealed rows `nuthatch sql` reads locally. Twice the server's 64 MiB `/sql` cap:
/// the CLI is one process with `dev` stopped. Rows cost ~8.6 KB of RSS per event once materialised
/// (measured, #3315), so 128 MiB is about 1.6 GB, inside the per-cursor budget.
const SQL_CLI_MAX_HOT_BYTES: u64 = 128 * 1024 * 1024;

/// Rows of unsealed tip `nuthatch sql` materialises. The byte cap alone does not bound memory: rows are
/// ~8.6 KB of RSS each once materialised regardless of their source size, so 2M small rows would pass
/// 128 MiB of source and still need ~16 GiB. 200k rows is ~1.7 GB, the same allowance the byte cap
/// gives; the effective cap is the lower of this and the server's row cap.
const SQL_CLI_MAX_HOT_ROWS: usize = 200_000;

/// What a hot-only store can actually do about a refused scan; the cap itself cannot be raised.
const SQL_CLI_HOT_HINT: &str = "\n\nhint: re-run the backfill with --seal-direct";

/// A refused query as [`sql_failure_message`] prints it, tagged `sql_invalid` with its hint as the
/// next step when the query itself was at fault.
fn sql_refusal(raw: &str, invalid: bool) -> anyhow::Error {
    let err = anyhow::anyhow!("{}", sql_failure_message(raw));
    if !invalid {
        return err;
    }
    match raw.split_once("\n\nhint: ") {
        Some((_, hint)) => nuthatch::cli_error::tag_with_next(
            Code::SqlInvalid,
            nuthatch::sql_errors::for_surface(hint, nuthatch::sql_errors::Surface::Http),
            err,
        ),
        None => nuthatch::cli_error::tag(Code::SqlInvalid, err),
    }
}

/// A local query stopped by a limit, which says nothing about the SQL.
fn query_was_cut_short(e: &anyhow::Error) -> bool {
    e.downcast_ref::<analytics::QueryBudgetExceeded>().is_some()
        || e.downcast_ref::<analytics::QuerySpillExceeded>().is_some()
        || e.downcast_ref::<analytics::QueryMemoryExceeded>().is_some()
        || e.downcast_ref::<analytics::QueryEngineFault>().is_some()
}

/// Where `nuthatch sql` queries run: the local store (when `dev` is stopped) or the running instance's
/// HTTP API (when `dev` holds the single-writer redb). Opened once, so a REPL reuses one connection.
enum SqlBackend {
    Local {
        dir: std::path::PathBuf,
        store: store::Store,
    },
    Http {
        url: String,
        /// The route prefix a `mounts.toml` runtime serves this nest under, e.g. `/lbtc` - empty for a
        /// solo (`nuthatch.toml`) runtime, which serves `/sql` at the root (#509). Resolved once in
        /// `open`, from the live instance's own roster rather than a local `mounts.toml` read, so it is
        /// right even when `--dir` is a bare `data/<nid>` the CLI has no other context for.
        prefix: String,
        client: reqwest::Client,
        /// Why we are not local. `None` when a store is there but held by `dev` - the ordinary case,
        /// and not worth mentioning. `Some(path)` when there is no store at all, which is the case
        /// that used to be silently invented (#413) and the one a failed connection needs to name:
        /// "no instance running" is only half the truth when the directory has no nest in it either.
        absent_store: Option<std::path::PathBuf>,
    },
}

/// Best-effort: map `--dir data/<nid>` to the alias a `mounts.toml` runtime serves it under, so the
/// HTTP fallback asks for the route that actually exists (#509) rather than the bare `/sql` a
/// multi-nest runtime never mounts (RFC-0032 §7 nests each mount under `/<alias>`).
///
/// Resolved against the *live instance's* own roster (`GET /nests`), not a local `mounts.toml` read -
/// `--dir` is a `data/<nid>` the CLI has no runtime root for, and the roster is the one place that
/// already knows the nid → route mapping (`runtime.rs`'s `route_key`), tenant segment included.
///
/// Anything short of an unambiguous match leaves the request unprefixed, exactly as before #509: no
/// `/nests` route at all (a solo `nuthatch.toml` runtime), no entry for this nid, more than one (two
/// mounts sharing a dataset - `--url .../<alias>` disambiguates by hand), or a `--url` that already
/// carries a path of its own. The real connectivity error, if any, surfaces from the query itself, not
/// from this probe.
async fn resolve_mount_prefix(
    client: &reqwest::Client,
    url: &str,
    dir: &std::path::Path,
) -> String {
    let Ok(parsed) = reqwest::Url::parse(url) else {
        return String::new();
    };
    if !matches!(parsed.path(), "" | "/") {
        return String::new();
    }
    let Some(nid) = dir.file_name().and_then(|n| n.to_str()) else {
        return String::new();
    };
    let Ok(resp) = client.get(format!("{url}/nests")).send().await else {
        return String::new();
    };
    if !resp.status().is_success() {
        return String::new();
    }
    let Ok(body) = resp.json::<serde_json::Value>().await else {
        return String::new();
    };
    let Some(nests) = body.get("nests").and_then(|n| n.as_array()) else {
        return String::new();
    };
    let mut matches = nests
        .iter()
        .filter(|n| n.get("nid").and_then(|v| v.as_str()) == Some(nid))
        .filter_map(|n| n.get("base_path").and_then(|v| v.as_str()));
    match (matches.next(), matches.next()) {
        (Some(only), None) => only.to_string(),
        _ => String::new(),
    }
}

/// A contract address can be shared across chains or nests with different inputs.
/// Require the configured nest's content identity before sending SQL over HTTP.
async fn confirm_served_nest(
    client: &reqwest::Client,
    url: &str,
    prefix: &str,
    dir: &std::path::Path,
) -> Result<()> {
    // Skip the identity check only when there is no nuthatch.toml (a bare `data/<nid>`
    // directory, or a mounts.toml root). A present but unloadable config used to return
    // Ok and fall through to `/sql` on a foreign instance.
    if !dir.join(config::CONFIG_FILE).try_exists()? {
        return Ok(());
    }
    let cfg = config::Config::load(dir)?;
    let local_nid = nuthatch::blob::nest_nid(dir)?;
    let resp = client
        .get(format!("{url}{prefix}/"))
        .send()
        .await
        .with_context(|| {
            let db = dir.join(config::DB_FILE);
            if db.exists() {
                format!("querying {url} - is `nuthatch dev` running?")
            } else {
                format!(
                    "querying {url} - no store at {} and nothing answering there. \
                     Is `nuthatch dev` running, and is --dir the nest directory?",
                    db.display()
                )
            }
        })
        .map_err(|e| nuthatch::cli_error::tag(Code::NestNotRunning, e))?;
    let success = resp.status().is_success();
    let body: serde_json::Value = resp.json().await.unwrap_or(serde_json::Value::Null);
    let served_nid = body["nid"].as_str().unwrap_or("");
    let served_addr = body["address"].as_str().unwrap_or("");
    let mine: Vec<String> = cfg
        .contracts
        .iter()
        .map(|c| c.address.to_ascii_lowercase())
        .collect();
    if success && local_nid == served_nid {
        return Ok(());
    }
    let describe = |nid: &str, addr: &str| match (nid.is_empty(), addr.is_empty()) {
        (true, true) => "an unidentified nest".to_string(),
        (false, true) => format!("nid {nid}"),
        (true, false) => format!("address {addr}"),
        (false, false) => format!("nid {nid}, address {addr}"),
    };
    Err(nuthatch::cli_error::tag(
        Code::NestNotRunning,
        anyhow::anyhow!(
            "the nest in {} ({}) is not running at {url}{prefix}: what answers there is {}",
            dir.display(),
            describe(&local_nid, &mine.join(",")),
            describe(served_nid, served_addr),
        ),
    ))
}

impl SqlBackend {
    async fn open(dir: &str, url: &str) -> Result<Self> {
        let dir = std::path::PathBuf::from(dir);
        let db = dir.join(config::DB_FILE);
        // Prefer local files; redb is single-writer, so if `dev` holds the store the open fails and we
        // fall back to the running instance's API - the same command works either way.
        //
        // The open is **non-creating** (#413). `Store::open` is `Database::create`, so this probe used
        // to answer its own question: in any directory without a nest it created an empty store,
        // reported `local nest at .`, returned no rows from the store it had just made, and never
        // reached the running instance that had the data. `--dir` defaults to `.`, so running one
        // directory up from the nest was enough. Non-creating, the three cases separate: absent →
        // HTTP, locked by `dev` → HTTP, present and free → local.
        match store::Store::open_existing(&db) {
            Ok(store) => Ok(SqlBackend::Local { dir, store }),
            Err(_) => {
                // #3144 / #3229: a directory with a `nuthatch.toml` is checked against what answers
                // (`confirm_served_nest`). A directory that is not a nest at all (no config, no mounts
                // root, no store) has nothing to check, so `--url` is honoured as given; if nothing
                // answers there, `query` reports `no_nest`.
                let url = url.trim_end_matches('/').to_string();
                let client = reqwest::Client::new();
                let prefix = resolve_mount_prefix(&client, &url, &dir).await;
                confirm_served_nest(&client, &url, &prefix, &dir).await?;
                Ok(SqlBackend::Http {
                    url,
                    prefix,
                    client,
                    absent_store: (!db.exists()).then_some(db),
                })
            }
        }
    }

    /// A JSON route of the running instance, under the mount prefix. Local backends have none.
    async fn get_json(&self, path: &str) -> Result<serde_json::Value> {
        let SqlBackend::Http {
            url,
            prefix,
            client,
            ..
        } = self
        else {
            anyhow::bail!("{path} is a route of a running instance, and this nest is local");
        };
        let resp = client
            .get(format!("{url}{prefix}{path}"))
            .send()
            .await
            .with_context(|| {
                format!(
                    "asking {url}{prefix}{path} - is `{}` running?",
                    nuthatch::launcher::command("dev")
                )
            })?;
        if !resp.status().is_success() {
            anyhow::bail!("{url}{prefix}{path} answered {}", resp.status());
        }
        resp.json().await.context("reading the API response")
    }

    /// A route's body as sent, so a document the instance rendered is printed byte for byte.
    async fn get_text(&self, path: &str, query: &[(&str, String)]) -> Result<String> {
        let SqlBackend::Http {
            url,
            prefix,
            client,
            ..
        } = self
        else {
            anyhow::bail!("{path} is a route of a running instance, and this nest is local");
        };
        let resp = client
            .get(format!("{url}{prefix}{path}"))
            .query(query)
            .send()
            .await
            .with_context(|| {
                format!(
                    "asking {url}{prefix}{path} - is `{}` running?",
                    nuthatch::launcher::command("dev")
                )
            })?;
        let status = resp.status();
        let body = resp.text().await.context("reading the API response")?;
        if !status.is_success() {
            let why = serde_json::from_str::<serde_json::Value>(&body)
                .ok()
                .and_then(|v| v["error"].as_str().map(str::to_string))
                .unwrap_or(body);
            anyhow::bail!("{why}");
        }
        Ok(body)
    }

    fn describe(&self) -> String {
        match self {
            SqlBackend::Local { dir, .. } => format!("local nest at {}", dir.display()),
            SqlBackend::Http { url, .. } => format!("running nuthatch at {url}"),
        }
    }

    /// Both backends answer in the same shape, so the caveats a result carries (`truncated`,
    /// `degraded_tables`) survive the local/HTTP split instead of being flattened away at the boundary
    /// - the HTTP branch reconstructs them from the JSON the node already sends.
    async fn query(&self, sql: &str) -> Result<analytics::QueryOutput> {
        Ok(self.query_noting_lag(sql).await?.0)
    }

    /// [`Self::query`], with the line to print when the running node says it is still behind. A
    /// local store has no tip to compare against, so it says nothing.
    async fn query_noting_lag(
        &self,
        sql: &str,
    ) -> Result<(analytics::QueryOutput, Option<String>)> {
        match self {
            SqlBackend::Local { dir, store } => {
                // Live tip ∪ sealed history, disjoint by the sealed watermark (COR-1).
                // Same silent-degradation shape as `serve.rs::run_sql_query` (#472): a hot-scan error
                // here used to fall back to cold-only with nothing said, indistinguishable from a
                // complete answer.
                //
                // Bounded like the server's `/sql` (#3315): the unbounded scan materialised every
                // unsealed row as JSON (then copied it again into the engine), so a 2.2M-row tip held
                // ~9.6 GB and never finished. An over-size tip is refused, never served cold-only: a
                // short answer to an aggregate is a wrong one.
                // The row cap is the lower of the server's and the CLI's own (rows cost the same RSS however small); the byte cap is the CLI's own (one process, `dev`
                // stopped, no concurrent requests to share it with), so a young nest stays queryable.
                let caps = nuthatch::limits::Limits::ceilings();
                let (hot, tip_unavailable) = match store.hot_rows_by_table_bounded_with_bytes(
                    caps.max_hot_rows.min(SQL_CLI_MAX_HOT_ROWS),
                    SQL_CLI_MAX_HOT_BYTES,
                ) {
                    Ok(snapshot) => (snapshot.rows, false),
                    Err(e)
                        if e.downcast_ref::<store::HotScanTooLarge>().is_some()
                            || e.downcast_ref::<store::HotScanBudgetExceeded>().is_some() =>
                    {
                        return Err(sql_refusal(&format!("{e:#}{SQL_CLI_HOT_HINT}"), false));
                    }
                    Err(e) => {
                        tracing::error!(
                            "hot-tip scan failed - serving cold-only for this query: {e:#}"
                        );
                        (Default::default(), true)
                    }
                };
                // The live, registry-derived schema (config + vendored ABIs) - every table this nest
                // declares, whether or not it has populated yet. `schema.json` on disk can lag it (a
                // hand-edit, an out-of-band checkout); this is the same source `dev` builds `served`
                // from, so a declared-but-never-fired event resolves here too, not only over HTTP
                // (#663). Best-effort: a bare `data/<nid>` directory has no `nuthatch.toml` to load,
                // and the query still runs - just without the extra empty-table coverage.
                let declared = config::Config::load(dir)
                    .ok()
                    .and_then(|cfg| {
                        let reg = nuthatch::registry::from_nest(dir, &cfg).ok()?;
                        let calls = nuthatch::indexer::call_registry(dir, &cfg).ok()?;
                        Some(nuthatch::indexer::full_schema(&reg, calls.as_ref(), &cfg))
                    })
                    .unwrap_or_default();
                let sealed_through = store.sealed_through();
                match analytics::query_hot_cold(
                    dir,
                    sql,
                    analytics::QueryGuard {
                        timeout: std::time::Duration::from_secs(30),
                        max_rows: 50_000,
                        ..Default::default()
                    },
                    &hot,
                    sealed_through,
                    &declared,
                ) {
                    Ok(mut out) => {
                        out.tip_unavailable = tip_unavailable;
                        Ok((out, None))
                    }
                    Err(e) => {
                        // Errors as prompts (RFC-0016 §3), same as the HTTP path: classify against the
                        // nest's schema and append a fix hint.
                        let raw = format!("{e:#}");
                        let hint = offline_entity_hint(dir, &raw).or_else(|| {
                            nuthatch::analytics::enrich_query_error(dir, &raw, sql, &declared)
                        });
                        let full = match hint {
                            Some(h) => format!("{raw}\n\nhint: {h}"),
                            None => raw,
                        };
                        Err(sql_refusal(&full, !query_was_cut_short(&e)))
                    }
                }
            }
            SqlBackend::Http {
                url,
                prefix,
                client,
                absent_store,
            } => {
                let resp = client
                    .get(format!("{url}{prefix}/sql"))
                    .query(&[("q", sql)])
                    .send()
                    .await
                    .with_context(|| match absent_store {
                        // Both halves are missing, so name both. Previously this said only "is dev
                        // running?" for a user whose real mistake was the directory (#413).
                        Some(db)
                            if !db.parent().is_some_and(|d| {
                                d.join(config::CONFIG_FILE).exists()
                                    || d.join(nuthatch::runtime::MOUNTS_FILE).exists()
                            }) =>
                        {
                            format!(
                                "no nest here (no store at {}) and nothing is listening at {url}. \
                                 Is `nuthatch dev` running, and is --dir the nest directory?",
                                db.display()
                            )
                        }
                        Some(db) => format!(
                            "querying {url} - no store at {} and nothing answering there. \
                             Is `nuthatch dev` running, and is --dir the nest directory?",
                            db.display()
                        ),
                        None => format!(
                            "querying {url} - is `{}` running?",
                            nuthatch::launcher::command("dev")
                        ),
                    })
                    .map_err(|e| {
                        // No store, no config and nothing answering at --url: not a nest at all.
                        let no_nest = absent_store.as_ref().is_some_and(|db| {
                            db.parent().is_some_and(|d| {
                                !d.join(config::CONFIG_FILE).exists()
                                    && !d.join(nuthatch::runtime::MOUNTS_FILE).exists()
                            })
                        });
                        let code = if no_nest {
                            Code::NoNest
                        } else {
                            Code::NestNotRunning
                        };
                        nuthatch::cli_error::tag(code, e)
                    })?;
                let status = resp.status();
                let body: serde_json::Value =
                    resp.json().await.context("reading the API response")?;
                if !status.is_success() {
                    let raw = body
                        .get("error")
                        .and_then(|e| e.as_str())
                        .unwrap_or("query failed");
                    return Err(sql_refusal(raw, status == reqwest::StatusCode::BAD_REQUEST));
                }
                let rows = body
                    .get("rows")
                    .and_then(|r| r.as_array())
                    .cloned()
                    .unwrap_or_default();
                let truncated = body
                    .get("truncated")
                    .and_then(|t| t.as_bool())
                    .unwrap_or(false);
                // Absent (an older node) reads as healthy, which is the only safe default here: this
                // branch cannot distinguish "no degradation" from "does not report it", and inventing
                // a warning on every query against an older node would train the operator to ignore
                // the one that matters.
                let degraded_tables = body
                    .get("degraded_tables")
                    .and_then(|t| t.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                // Same absent-reads-healthy default as `degraded_tables` above, for the same reason: an
                // older node that predates #472 simply never sends the field.
                let tip_unavailable = body
                    .get("tip_unavailable")
                    .and_then(|t| t.as_bool())
                    .unwrap_or(false);
                let columns = body
                    .get("columns")
                    .and_then(|c| c.as_array())
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                let behind = body.get("indexing").map(|i| {
                    format!(
                        "warning: indexing is still behind. This answer covers blocks through {}, {} \
                         behind the tip; rows and totals may be incomplete.",
                        i["through_block"], i["lag_blocks"]
                    )
                });
                let out = analytics::QueryOutput {
                    rows,
                    columns,
                    truncated,
                    degraded_tables,
                    tip_unavailable,
                    // This backend did not parse the SQL - a remote node did - and the response
                    // does not carry the set. `None` says "not known" rather than "none".
                    referenced_tables: None,
                    offchain: None,
                    labels: None,
                    segments: None,
                    scan_bound: None,
                    ipc: None,
                };
                Ok((out, behind))
            }
        }
    }
}

/// The interactive `nuthatch sql` REPL: readline with history, dot-commands, and a table per query.
async fn repl(backend: SqlBackend) -> Result<()> {
    use rustyline::error::ReadlineError;
    println!("nuthatch sql - querying {}.", backend.describe());
    println!("Type SQL, or .help for commands. .exit (or Ctrl-D) to quit.");
    let mut rl = rustyline::DefaultEditor::new().context("starting the REPL")?;
    loop {
        match rl.readline("nuthatch> ") {
            Ok(line) => {
                let line = line.trim();
                if line.is_empty() {
                    continue;
                }
                let _ = rl.add_history_entry(line);
                if line.starts_with('.') {
                    if repl_meta(line, &backend).await {
                        break; // .exit / .quit
                    }
                    continue;
                }
                // A query error is printed, never fatal - the session stays open.
                match backend.query_noting_lag(line).await {
                    Ok((out, behind)) => {
                        print_table(&out);
                        report_caveats(&out);
                        if let Some(line) = behind {
                            eprintln!("{line}");
                        }
                    }
                    Err(e) => eprintln!("error: {e:#}"),
                }
            }
            Err(ReadlineError::Interrupted) => continue, // Ctrl-C clears the line
            Err(ReadlineError::Eof) => break,            // Ctrl-D exits
            Err(e) => {
                eprintln!("{e}");
                break;
            }
        }
    }
    Ok(())
}

/// Handle a REPL dot-command. Returns `true` when the session should exit.
async fn repl_meta(line: &str, backend: &SqlBackend) -> bool {
    let mut parts = line.split_whitespace();
    match parts.next() {
        Some(".exit") | Some(".quit") | Some(".q") => return true,
        Some(".help") => {
            println!(".tables            list the queryable tables");
            println!(".schema <table>    show a table's columns");
            println!(".exit / .quit      leave the REPL (or Ctrl-D)");
            println!("anything else is run as SQL (SELECT/WITH only).");
        }
        Some(".tables") => {
            run_meta_query(
                backend,
                "SELECT table_name FROM information_schema.tables \
                 WHERE NOT starts_with(table_name, '__hot_') ORDER BY table_name",
            )
            .await;
        }
        Some(".schema") => match parts.next() {
            Some(t) => {
                let q = format!(
                    "SELECT column_name, data_type FROM information_schema.columns \
                     WHERE table_name = '{}' ORDER BY ordinal_position",
                    t.replace('\'', "''")
                );
                run_meta_query(backend, &q).await;
            }
            None => eprintln!("usage: .schema <table>"),
        },
        _ => eprintln!("unknown command {line:?} - try .help"),
    }
    false
}

async fn run_meta_query(backend: &SqlBackend, sql: &str) {
    match backend.query(sql).await {
        Ok(out) => {
            print_table(&out);
            // The dot-commands get the caveats too. `.tables` is the sharpest case: a table whose
            // view could not be defined is simply *absent* from the catalogue listing, which is the
            // naming-fault misread of #419 in its purest form - the warning names it.
            report_caveats(&out);
        }
        Err(e) => eprintln!("error: {e:#}"),
    }
}

/// Render query rows as a simple aligned ASCII table.
fn print_table(out: &analytics::QueryOutput) {
    use serde_json::Value;
    let rows = &out.rows;
    if rows.is_empty() {
        println!("(0 rows)");
        return;
    }
    // Keys as a fallback only, for a node older than #1609 that sends no `columns`: they are sorted.
    let mut cols = out.columns.clone();
    if cols.is_empty() {
        for r in rows {
            if let Some(o) = r.as_object() {
                for k in o.keys() {
                    if !cols.iter().any(|c| c == k) {
                        cols.push(k.clone());
                    }
                }
            }
        }
    }
    let cell = |v: Option<&Value>| -> String {
        match v {
            Some(Value::String(s)) => s.clone(),
            None | Some(Value::Null) => String::new(),
            Some(other) => other.to_string(),
        }
    };
    let table: Vec<Vec<String>> = rows
        .iter()
        .map(|r| cols.iter().map(|c| cell(r.get(c))).collect())
        .collect();
    let mut widths: Vec<usize> = cols.iter().map(|c| c.chars().count()).collect();
    for row in &table {
        for (i, s) in row.iter().enumerate() {
            widths[i] = widths[i].max(s.chars().count());
        }
    }
    let line = |cells: &[String]| -> String {
        cells
            .iter()
            .enumerate()
            .map(|(i, s)| format!(" {:<w$} ", s, w = widths[i]))
            .collect::<Vec<_>>()
            .join("|")
    };
    println!("{}", line(&cols));
    println!(
        "{}",
        widths
            .iter()
            .map(|w| "-".repeat(w + 2))
            .collect::<Vec<_>>()
            .join("+")
    );
    for row in &table {
        println!("{}", line(row));
    }
    let n = rows.len();
    println!("({n} row{})", if n == 1 { "" } else { "s" });
}

/// A worker's identity, from the hostname.
///
/// Bails rather than inventing one: two workers sharing an id look like a single worker to the
/// registry and could each hold what it believes is its own lease - which is the one failure the whole
/// lease mechanism exists to prevent. Better to refuse to start than to guess.
#[cfg(feature = "postgres-store")]
fn hostname_or_bail() -> anyhow::Result<String> {
    std::fs::read_to_string("/etc/hostname")
        .ok()
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty())
        .or_else(|| std::env::var("HOSTNAME").ok().filter(|h| !h.is_empty()))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "cannot determine this worker's identity - pass --id explicitly. Two workers sharing \
                 an id would each believe they hold their own lease."
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(all(target_os = "linux", not(target_env = "musl")))]
    #[test]
    fn jemalloc_keeps_huge_pages_off_its_heap() {
        let thp = unsafe {
            std::ffi::CStr::from_ptr(
                tikv_jemalloc_ctl::raw::read::<*const std::ffi::c_char>(b"opt.thp\0").unwrap(),
            )
        };
        assert_eq!(thp.to_str().unwrap(), "never");
        assert_eq!(tikv_jemalloc_ctl::opt::narenas::read().unwrap(), 8);
        assert!(tikv_jemalloc_ctl::opt::background_thread::read().unwrap());
        let dirty = unsafe { tikv_jemalloc_ctl::raw::read::<isize>(b"opt.dirty_decay_ms\0") };
        assert_eq!(dirty.unwrap(), 1000);
    }

    #[test]
    fn text_logs_are_coloured_only_on_a_terminal_without_no_color() {
        use std::ffi::OsStr;
        assert!(log_ansi(true, None));
        assert!(log_ansi(true, Some(OsStr::new(""))));
        assert!(!log_ansi(false, None));
        assert!(!log_ansi(true, Some(OsStr::new("1"))));
    }

    #[test]
    fn no_help_page_exposes_clap_wiring_or_an_internal_document() {
        fn walk(cmd: &clap::Command, path: &str, out: &mut Vec<String>) {
            let help = cmd.clone().render_long_help().to_string();
            for bad in [
                "[default: \"\"]",
                "global = true",
                "CLAUDE.md",
                "--features ",
            ] {
                if help.contains(bad) {
                    out.push(format!("`{path}` help contains {bad:?}"));
                }
            }
            for sub in cmd.get_subcommands() {
                walk(sub, &format!("{path} {}", sub.get_name()), out);
            }
        }
        let mut found = Vec::new();
        walk(&cli::Cli::command(), "nuthatch", &mut found);
        assert!(found.is_empty(), "{}", found.join("\n"));
    }

    #[test]
    fn a_sql_failure_leads_with_its_hint_and_points_at_the_repl() {
        let raw = "no segments: Catalog Error: Table with name transfer does not exist!\nError during planning: no table transfer\n\nhint: no table `transfer`; the closest is `weth__transfer`. `SELECT table_name FROM information_schema.tables` lists the tables.";
        let out = sql_failure_message(raw);
        assert!(
            out.starts_with("no table `transfer`; the closest is `weth__transfer`."),
            "{out}"
        );
        assert!(
            out.contains("`.tables`") && !out.contains("information_schema"),
            "{out}"
        );
        assert_eq!(out.lines().count(), 3, "{out}");
    }

    #[test]
    fn a_sql_failure_drops_the_datafusion_bug_report_request() {
        let raw = "plan error: Internal error: Function 'sum' failed to match.\nThis issue was likely caused by a bug in DataFusion's code. Please help us to resolve this by filing a bug report in our issue tracker: https://github.com/apache/datafusion/issues\n\nhint: wad is an exact-text big integer; use wad_dec";
        let out = sql_failure_message(raw);
        assert!(
            !out.contains("bug report") && !out.contains("datafusion/issues"),
            "{out}"
        );
        assert!(out.starts_with("wad is an exact-text big integer"), "{out}");
        let bare = sql_failure_message(
            "Internal error: x.\nThis issue was likely caused by a bug in DataFusion's code. Please file.",
        );
        assert_eq!(bare, "Internal error: x.");
    }

    #[test]
    fn an_offline_query_of_an_entity_says_it_needs_the_node() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("entities")).unwrap();
        std::fs::write(
            dir.path().join("entities/totals.sql"),
            "SELECT \"to\" AS recipient, count(*) AS n FROM usdc__transfer GROUP BY \"to\"",
        )
        .unwrap();
        std::fs::write(
            dir.path().join("entities.toml"),
            "[[entities]]\nname = \"totals\"\nsql = \"entities/totals.sql\"\nkey = [\"recipient\"]\nmax_rows = 100\n",
        )
        .unwrap();
        let raw = "failed to prepare query: Catalog Error: Table with name totals does not exist!";
        let hint = offline_entity_hint(dir.path(), raw).expect("an entity is named");
        assert!(hint.contains("maintained entity"), "{hint}");
        let other = "Catalog Error: Table with name usdc__nothing does not exist!";
        assert_eq!(offline_entity_hint(dir.path(), other), None);
    }

    fn out(truncated: bool, degraded: &[&str]) -> analytics::QueryOutput {
        analytics::QueryOutput {
            rows: vec![],
            columns: vec![],
            truncated,
            degraded_tables: degraded.iter().map(|s| s.to_string()).collect(),
            tip_unavailable: false,
            referenced_tables: None,
            offchain: None,
            labels: None,
            segments: None,
            scan_bound: None,
            ipc: None,
        }
    }

    /// **Issue #435, on the terminal.** `nuthatch sql`'s default rendering is a table of rows, and a
    /// `degraded` field the CLI declined to print is exactly the invisible signal the issue is about -
    /// a reduced table looks identical to a small one from here, so the operator sums a column on
    /// their own machine and gets a confident wrong number.
    #[test]
    fn a_reduced_result_warns_on_the_terminal_and_names_the_table() {
        let lines = caveats(&out(false, &["usdc__transfer"]));
        assert_eq!(lines.len(), 1, "one caveat, the degraded one: {lines:?}");
        assert!(
            lines[0].contains("INCOMPLETE") && lines[0].contains("usdc__transfer"),
            "the warning must name what is short: {lines:?}"
        );
    }

    /// The control. A CLI that warns on every query is a CLI whose warnings are ignored, and the
    /// assertion above would pass just as well against an unconditional `eprintln!`.
    #[test]
    fn a_healthy_result_prints_no_caveats() {
        assert!(
            caveats(&out(false, &[])).is_empty(),
            "an intact nest must print nothing"
        );
    }

    /// Truncation and degradation are independent, and a result can be both: the caller capped the
    /// rows *and* the cold data behind them was short. Reporting only the first would hide the one
    /// they cannot fix by re-querying.
    #[test]
    fn truncation_and_degradation_are_reported_independently() {
        assert_eq!(caveats(&out(true, &[])).len(), 1);
        assert_eq!(caveats(&out(true, &["a", "b"])).len(), 2);
        assert!(caveats(&out(true, &["a", "b"]))[1].contains("a, b"));
    }

    /// **Issue #472.** A tip failure is not per-table the way `degraded_tables` is, so it gets its own
    /// caveat rather than being folded in - and, same as #435, a caller who ignores the field must
    /// still be told on the terminal.
    #[test]
    fn a_lost_tip_warns_on_the_terminal_and_is_not_a_degraded_table() {
        let mut result = out(false, &[]);
        result.tip_unavailable = true;
        let lines = caveats(&result);
        assert_eq!(lines.len(), 1, "one caveat, the tip one: {lines:?}");
        assert!(
            lines[0].contains("hot tip"),
            "the warning must say what went missing: {lines:?}"
        );
        assert!(
            !lines[0].contains("INCOMPLETE"),
            "must not read as the degraded_tables wording - different cause, different remedy: {lines:?}"
        );
    }
}

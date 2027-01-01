//! `nuthatch init` - resolve each contract's ABI and scaffold a nest (RFC-0001: N contracts).
//! `nuthatch add` - resolve one more contract's ABI and grow a nest that has not indexed yet.

use anyhow::{bail, Context, Result};
use std::path::{Path, PathBuf};

use crate::abi;
use crate::chains;
use crate::cli::{AddArgs, InitArgs};
use crate::cli_error::{Code, CodeExt as _};
use crate::config::{Config, Contract, Extract, Nest};
use crate::rpc::RpcClient;
#[cfg(test)]
use nuthatch_scaffold::resolve::slugify_alias;
use nuthatch_scaffold::resolve::{
    contract_name_from_abi, impl_from_slot, is_valid_alias, normalise_address, pick_alias,
    IMPLEMENTATION_SELECTOR, PROXY_BEACON_SLOT, PROXY_IMPL_SLOTS,
};

const DISCORD: &str = "https://discord.gg/p9Xc45txWa";

/// Set by `--json`, whose object is then the only thing on stdout.
static PROSE_ON_STDERR: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// A line of `init`/`add`/`schema` prose: stdout, or stderr under `--json`.
pub(crate) fn say(line: std::fmt::Arguments) {
    if PROSE_ON_STDERR.load(std::sync::atomic::Ordering::Relaxed) {
        eprintln!("{line}");
    } else {
        println!("{line}");
    }
}

macro_rules! say {
    () => {
        say(format_args!(""))
    };
    ($($arg:tt)*) => {
        say(format_args!($($arg)*))
    };
}

fn prose_on_stderr(json: bool) {
    PROSE_ON_STDERR.store(json, std::sync::atomic::Ordering::Relaxed);
}

/// What `init` or `add` learned that the files it wrote do not record.
#[derive(Debug, Default)]
struct Scaffolded {
    next: Vec<String>,
    /// The proxy history check per alias this run made: `Some` warning, or `None` for clean. An alias
    /// absent here was not checked, and the nest records nothing that would say.
    proxy_checks: std::collections::BTreeMap<String, Option<String>>,
    /// Files the scaffold would have written that were already there, relative to the nest, so were
    /// left as they were (or, for `AGENTS.md` and `.gitignore`, had a delimited section appended).
    skipped: Vec<String>,
    /// Existing files a delimited nuthatch section was appended to this run, as absolute paths.
    appended: Vec<PathBuf>,
    /// Existing files whose nuthatch section was already there and was rewritten this run (#3157).
    updated: Vec<PathBuf>,
    /// `--dir` was not given and the current directory is a repository with its own agent or ignore
    /// file, so the nest went to `./nest`.
    dir_defaulted: bool,
}

impl Scaffolded {
    fn next(command: String) -> Self {
        Scaffolded {
            next: vec![command],
            ..Default::default()
        }
    }

    /// The `--json` object, read back from the nest as written.
    fn report(&self, dir: &Path, before: &Files) -> Result<serde_json::Value> {
        let config = Config::load(dir)?;
        // From the config and ABIs, as schema.json is written: a nest from `init --from` need not
        // carry one, and writing it there would move the NID of the nest just copied.
        let (_, schema) = nest_tables(dir, &config)?;
        let mut tables: Vec<&str> = schema.iter().map(|t| t.table.as_str()).collect();
        tables.sort_unstable();
        let contracts: Vec<serde_json::Value> = config
            .contracts
            .iter()
            .map(|c| {
                serde_json::json!({
                    "address": c.address,
                    "alias": c.alias,
                    "deployment_block": c.start_block,
                    "proxy_checked": self.proxy_checks.contains_key(&c.alias),
                    "proxy_warning": self.proxy_checks.get(&c.alias).cloned().flatten(),
                })
            })
            .collect();
        Ok(serde_json::json!({
            "nest_dir": std::fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf()),
            "name": config.nest.name,
            "chain": config.nest.chain,
            "chain_id": config.nest.chain_id,
            "contracts": contracts,
            "tables": tables,
            "files_written": before.written_since(dir),
            "files_skipped": self.skipped,
            "files_appended": self.appended,
            "files_updated": self.updated,
            "dir_defaulted": self.dir_defaulted,
            "next": self.next,
        }))
    }
}

/// Each file under a nest directory with its length and modification time, so a later look can say
/// which were written. The store and sealed data are not the scaffold's.
struct Files(std::collections::BTreeMap<String, (u64, Option<std::time::SystemTime>)>);

impl Files {
    /// Only `--json` reports what was written, so only `--json` pays for the walk.
    fn when(json: bool, dir: &Path) -> Option<Self> {
        json.then(|| Files::under(dir))
    }

    fn under(dir: &Path) -> Self {
        fn walk(
            root: &Path,
            at: &Path,
            out: &mut std::collections::BTreeMap<String, (u64, Option<std::time::SystemTime>)>,
        ) {
            let Ok(entries) = std::fs::read_dir(at) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let Ok(meta) = entry.metadata() else {
                    continue;
                };
                let rel = path
                    .strip_prefix(root)
                    .unwrap_or(&path)
                    .to_string_lossy()
                    .replace('\\', "/");
                if matches!(
                    rel.as_str(),
                    "segments" | "data" | ".git" | crate::config::DB_FILE
                ) {
                    continue;
                }
                if meta.is_dir() {
                    walk(root, &path, out);
                } else {
                    out.insert(rel, (meta.len(), meta.modified().ok()));
                }
            }
        }
        let mut files = std::collections::BTreeMap::new();
        walk(dir, dir, &mut files);
        Files(files)
    }

    fn written_since(&self, dir: &Path) -> Vec<String> {
        Files::under(dir)
            .0
            .into_iter()
            .filter(|(path, seen)| self.0.get(path) != Some(seen))
            .map(|(path, _)| path)
            .collect()
    }
}

pub async fn init(mut args: InitArgs) -> Result<()> {
    let implicit_dir = args.dir.is_empty();
    let defaulted = resolve_dir(&mut args, Path::new("."));
    let dir = target_dir(&args);
    if dir.join(".npm").is_dir() {
        bail!(
            "Refusing to initialize '{}' because it contains .npm. The npx cache can contain \
             symbolic links. Use a separate directory with --dir nest.",
            dir.display()
        );
    }
    if defaulted {
        say_early(args.json);
    } else if implicit_dir && args.from.is_none() {
        warn_about_cwd();
    }
    let count = crate::count::Pending::of(&args); // RFC-0054 hook
    prose_on_stderr(args.json);
    let before = Files::when(args.json, &dir);
    let mut done = scaffold(args).await?;
    if defaulted {
        done.dir_defaulted = true;
        let more = adopt_host_files(Path::new("."), "nest")?;
        for path in &more.appended {
            say!("note:  appended a nuthatch section to {} (between `{SECTION_BEGIN}` and `{SECTION_END}`; re-running refreshes it)", path.display());
        }
        for path in &more.updated {
            say!(
                "note:  refreshed the nuthatch section in {}",
                path.display()
            );
        }
        done.appended.extend(more.appended);
        done.updated.extend(more.updated);
    }
    say!("help:  {DISCORD}   (stuck, or something missing? say so here)");
    count.ask(before.is_some()).await; // RFC-0054 hook
    if let Some(before) = &before {
        println!("{}", done.report(&dir, before)?);
    }
    Ok(())
}

async fn scaffold(args: InitArgs) -> Result<Scaffolded> {
    refuse_inapplicable(&args)?;
    // Three ways to start a nest: clone/copy a published one (`--from`), port a subgraph
    // (`--from-subgraph`), or resolve from addresses.
    if let Some(source) = args.from.clone() {
        let target = target_dir(&args);
        init_from(&source, &target)?;
        let step = next_step_for(&target.display().to_string(), &target, &args.rpc).await?;
        print_next(&step);
        return Ok(Scaffolded::next(step.command));
    }
    if let Some(source) = args.from_subgraph.clone() {
        init_from_subgraph(&source, &args).await?;
        let step = next_step_for(&args.dir, Path::new(&args.dir), &args.rpc).await?;
        say!();
        print_next(&step);
        return Ok(Scaffolded::next(step.command));
    }
    if args.addresses.is_empty() {
        bail!("provide one or more contract addresses, --from <git-url|dir>, or --from-subgraph <cid>");
    }
    refuse_existing_nest(Path::new(&args.dir))?;
    let existing = existing_scaffold_files(Path::new(&args.dir));
    // Chain identity: honour an explicit `--chain`, otherwise detect it. The first-run friction we
    // most want to delete is making the user know (and correctly spell) which chain their contract
    // is on - so when they don't say, we go and find out.
    let chain = match &args.chain {
        Some(name) => chains::resolve(name, &args.rpc).await?,
        None if args.rpc.is_empty() => detect_chain(&args.addresses).await?.into(),
        None => detect_chain_on_rpc(&args.addresses, &args.rpc).await?,
    };
    let dir = PathBuf::from(&args.dir);

    let addresses: Vec<String> = args
        .addresses
        .iter()
        .map(|a| normalise_address(a))
        .collect::<Result<_>>()?;
    if !args.alias.is_empty() && args.alias.len() != addresses.len() {
        bail!(
            "{} aliases for {} address(es) - provide one alias per address or none",
            args.alias.len(),
            addresses.len()
        );
    }

    // An explicit `--rpc` is the whole endpoint pool, both for first-run resolution and in the
    // persisted config. Otherwise use the chain defaults.
    let rpc_urls = crate::rpc::select_rpcs(&args.rpc, chain.rpc_urls.iter().map(|s| s.to_string()));
    let persisted_rpcs = persistable_rpcs(
        &args.rpc,
        &chain
            .rpc_urls
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>(),
    );

    // One RPC client for best-effort deployment-block detection. Verified first, which cools an
    // endpoint that does not answer before its 20 s timeout lands on the tip lookup.
    let rpc = RpcClient::new(rpc_urls.clone())?;
    rpc.verify_chain_ids(chain.chain_id).await?;
    let rpc = SetupRpc::new(rpc);
    let tip = match rpc.block_number().await {
        Ok(t) => Some(t),
        // #3248: credentials the operator supplied were refused. Scaffolding on would end with exit 0
        // and a hint about the bundled public RPCs, which this run is not using.
        Err(e)
            if !args.rpc.is_empty()
                && matches!(
                    crate::rpc::class_of(&e),
                    Some(crate::rpc::FailureClass::Terminal)
                ) =>
        {
            return Err(e)
                .context("the supplied RPC endpoint refused us (HTTP 401/403); check its credentials or plan")
                .code(Code::RpcRefused);
        }
        Err(_) => None,
    };

    let overrides = resolve_abi_overrides(&args.abi, addresses.len())?;
    let start_blocks = resolve_start_blocks(&args.start_block, addresses.len())?;

    let mut contracts = Vec::with_capacity(addresses.len());
    let mut aliases: Vec<String> = Vec::with_capacity(addresses.len());
    let mut undetected: Vec<String> = Vec::new();
    let used: std::collections::HashSet<&str> = std::collections::HashSet::new();
    let mut done = Scaffolded::default();
    for (i, address) in addresses.iter().enumerate() {
        let (abi_json, implementation, contract_name, proxy_known) = match &overrides[i] {
            Some(path) => {
                say!("→ using local ABI {path} for {address}");
                let (abi, name) = read_local_abi(path)?;
                (abi, None, name, false)
            }
            None => {
                say!("→ resolving ABI for {address} on {}…", chain.name);
                let resolved =
                    resolve_abi(&rpc, chain.chain_id, address, args.explorer.as_deref()).await?;
                (
                    resolved.abi,
                    resolved.implementation,
                    resolved.contract_name,
                    resolved.proxy_known,
                )
            }
        };
        let provided = args.alias.get(i).map(|s| s.as_str());
        let name = contract_name
            .as_deref()
            .or_else(|| contract_name_from_abi(&abi_json));
        let alias = pick_alias(provided, name, &used, &aliases)?;
        say!("  · alias {alias}");
        aliases.push(alias);
        let alias = aliases.last().unwrap();

        let start_block =
            resolve_contract_start(&rpc, address, tip, start_blocks[i], &mut undetected).await;

        // A local ABI, a failed slot read or an unresolved implementation ABI leave nothing to compare.
        if proxy_known {
            if let Some(check) =
                report_proxy_history_gap(&rpc, implementation.as_deref(), start_block, tip, alias)
                    .await
            {
                done.proxy_checks.insert(alias.clone(), check);
            }
        }

        // Does the ABI we just vendored actually decode what this address emits? Best-effort and
        // never fatal - but loud when the answer is no, because the alternative is a nest that
        // indexes nothing and says nothing about it.
        report_abi_fit(
            check_abi_fits(&rpc, address, &abi_json, tip, start_block, chain.log_window).await,
            alias,
            address,
        );

        contracts.push(nuthatch_scaffold::Contract {
            alias: alias.clone(),
            address: address.clone(),
            start_block,
            abi: abi_json,
        });
    }

    let nest = nuthatch_scaffold::Nest {
        name: nest_name(&dir),
        chain: chain.name.clone(),
        chain_id: chain.chain_id,
        rpc_urls: persisted_rpcs,
        block_timestamps: !args.no_timestamps,
        null_timestamps: args.null_timestamps,
        contracts,
    };
    refuse_overwriting(&dir, &nest)?;
    std::fs::create_dir_all(dir.join("abis"))
        .with_context(|| format!("cannot create {}", dir.display()))?;
    // The config and ABIs come from the scaffold as a tab gets them; the rest is written by
    // `write_nest_artifacts`, which leaves an author's existing views and semantics alone.
    for (path, bytes) in nuthatch_scaffold::files(&nest)? {
        if path == crate::config::CONFIG_FILE || path.starts_with("abis/") {
            std::fs::write(dir.join(&path), bytes)
                .with_context(|| format!("failed to write {path}"))?;
        }
    }
    let config = Config::load(&dir)?;

    // Build the registry from the vendored ABIs to generate the schema artifact + AI surface (one
    // source of truth: schema.json, llms.txt, the skill, and `/tables` all come from here).
    let table_count = write_nest_artifacts(&dir, &chain.name, &config, AgentDocs::Rewrite)?;
    let skipped = crate::registry::from_nest(&dir, &config)
        .map(|r| r.skipped_anonymous())
        .unwrap_or(0);
    done.skipped = existing.clone();
    let adopted = adopt_existing_files(&dir, &chain.name, &config, &existing)?;
    done.appended = adopted.appended;
    done.updated = adopted.updated;

    say!(
        "{}",
        scaffold_summary(
            &config.nest.name,
            config.contracts.len(),
            table_count,
            skipped,
            &dir.display().to_string(),
        )
    );
    say!("    nuthatch.toml              config");
    say!("    abis/                      resolved ABIs");
    say!("    schema.json                decoded tables + columns");
    say!("    semantic.toml              what the data means (edit freely)");
    say!("    views/                     authored SQL derivations (a commented starter to uncomment)");
    say!("    llms.txt                   how an AI agent queries this index");
    say!("    AGENTS.md                  how a coding agent runs, queries and wires up this nest");
    say!("    .claude/skills/nuthatch/   Claude Code skill (offline, no phone-home)");
    report_adoption(&done);
    say!();
    // The line a person copies. On a long history (#1607) it is the last fifteen windows, which
    // the bundled public RPCs can serve.
    let step = next_step(
        &args.dir,
        config.contracts.iter().filter_map(|c| c.start_block).min(),
        tip,
        chain.log_window,
    );
    print_next(&step);
    say!("       (--wait-rows waits up to 300s for the first row, then exits 11 with the nest still running)");
    say!(
        "       {}   (expose this index to a coding agent over MCP)",
        crate::launcher::command("mcp")
    );
    print_undetected_start_blocks(&undetected);
    if let Some(note) = chains::keyless_caveat(
        &chain.name,
        &config.nest.rpc_urls,
        config.nest.block_timestamps == crate::config::TimestampPolicy::Eager,
    ) {
        say!();
        say!("note:  {note}");
    }
    done.next = vec![step.command, crate::launcher::command("mcp")];
    Ok(done)
}

/// The `[nest] block_timestamps` an `init` declares from its flags.
fn timestamp_policy(args: &InitArgs) -> crate::config::TimestampPolicy {
    use crate::config::TimestampPolicy;
    match (args.no_timestamps, args.null_timestamps) {
        (true, _) => TimestampPolicy::Omitted,
        (false, true) => TimestampPolicy::Null,
        (false, false) => TimestampPolicy::Eager,
    }
}

/// `nuthatch add 0xAnother` - grow an existing nest with more contracts without re-`init`. This is
/// the natural "one or many contracts" flow (RFC-0001): the chain, RPC endpoints and the rest of the
/// config are already settled by `init`, so `add` only resolves each new contract's ABI, vendors it,
/// appends it to `nuthatch.toml`, and regenerates the derived artifacts (schema.json + the AI
/// surface). A new contract changes the decode registry, so `add` refuses a nest that has already
/// indexed rather than leave `dev` to refuse its data (#2685).
pub async fn add(args: AddArgs) -> Result<()> {
    let dir = PathBuf::from(&args.dir);
    prose_on_stderr(args.json);
    let before = Files::when(args.json, &dir);
    let mut done = Scaffolded::default();
    let mut config = Config::load(&dir).with_context(|| {
        format!(
            "no nest at '{}' (run `nuthatch init` first, or pass --dir)",
            dir.display()
        )
    })?;
    // The chain is the nest's, already chosen at init - never re-detected. Adding a contract that
    // lives on a different chain is a different nest (one cursor, one chain - non-negotiable).
    let chain = chains::from_config(&config.nest.chain, config.nest.chain_id);

    let new_addresses: Vec<String> = args
        .addresses
        .iter()
        .map(|a| normalise_address(a))
        .collect::<Result<_>>()?;
    // Refuse duplicates: a contract already in the nest must not be added twice (it would collide on
    // the alias/ABI and double-register decoders).
    for addr in &new_addresses {
        if config
            .contracts
            .iter()
            .any(|c| c.address.eq_ignore_ascii_case(addr))
        {
            bail!("{addr} is already in this nest");
        }
    }
    if !args.alias.is_empty() && args.alias.len() != new_addresses.len() {
        bail!(
            "{} aliases for {} address(es) - provide one alias per address or none",
            args.alias.len(),
            new_addresses.len()
        );
    }
    refuse_an_indexed_nest(&dir, &config, &args.addresses)?;

    let rpc_urls = crate::rpc::select_rpcs(&args.rpc, config.nest.rpc_urls.iter().cloned());
    let rpc = SetupRpc::new(RpcClient::new(rpc_urls)?);
    let tip = rpc.block_number().await.ok();

    std::fs::create_dir_all(dir.join("abis"))
        .with_context(|| format!("cannot create {}", dir.join("abis").display()))?;

    let overrides = resolve_abi_overrides(&args.abi, new_addresses.len())?;
    let start_blocks = resolve_start_blocks(&args.start_block, new_addresses.len())?;

    let mut new_aliases: Vec<String> = Vec::with_capacity(new_addresses.len());
    let mut undetected: Vec<String> = Vec::new();
    for (i, address) in new_addresses.iter().enumerate() {
        let (abi_json, implementation, contract_name, proxy_known) = match &overrides[i] {
            Some(path) => {
                say!("→ using local ABI {path} for {address}");
                let (abi, name) = read_local_abi(path)?;
                (abi, None, name, false)
            }
            None => {
                say!("→ resolving ABI for {address} on {}…", chain.name);
                let resolved =
                    resolve_abi(&rpc, chain.chain_id, address, args.explorer.as_deref()).await?;
                (
                    resolved.abi,
                    resolved.implementation,
                    resolved.contract_name,
                    resolved.proxy_known,
                )
            }
        };
        let used: std::collections::HashSet<&str> =
            config.contracts.iter().map(|c| c.alias.as_str()).collect();
        let provided = args.alias.get(i).map(|s| s.as_str());
        let name = contract_name
            .as_deref()
            .or_else(|| contract_name_from_abi(&abi_json));
        let alias = pick_alias(provided, name, &used, &new_aliases)?;
        say!("  · alias {alias}");
        new_aliases.push(alias);
        let alias = new_aliases.last().unwrap();
        let abi_path = format!("abis/{alias}.json");
        std::fs::write(
            dir.join(&abi_path),
            serde_json::to_string_pretty(&abi_json).context("failed to serialise ABI")?,
        )
        .with_context(|| format!("failed to write {abi_path}"))?;

        let start_block =
            resolve_contract_start(&rpc, address, tip, start_blocks[i], &mut undetected).await;

        // A local ABI, a failed slot read or an unresolved implementation ABI leave nothing to compare.
        if proxy_known {
            if let Some(check) =
                report_proxy_history_gap(&rpc, implementation.as_deref(), start_block, tip, alias)
                    .await
            {
                done.proxy_checks.insert(alias.clone(), check);
            }
        }

        report_abi_fit(
            check_abi_fits(&rpc, address, &abi_json, tip, start_block, chain.log_window).await,
            alias,
            address,
        );

        config.contracts.push(Contract {
            alias: alias.clone(),
            address: address.clone(),
            start_block,
            abi: abi_path,
            events: Vec::new(),
        });
    }

    config.save(&dir)?;
    let table_count = write_nest_artifacts(&dir, &chain.name, &config, AgentDocs::Rewrite)?;

    say!(
        "✓ added {} contract(s); nest '{}' now has {} contract(s), {} table(s)",
        new_addresses.len(),
        config.nest.name,
        config.contracts.len(),
        table_count,
    );
    let step = next_step(
        &args.dir,
        config.contracts.iter().filter_map(|c| c.start_block).min(),
        tip,
        chain.log_window,
    );
    print_next(&step);
    print_undetected_start_blocks(&undetected);
    if let Some(before) = &before {
        done.next = vec![step.command];
        println!("{}", done.report(&dir, before)?);
    }
    Ok(())
}

fn refuse_an_indexed_nest(dir: &Path, config: &Config, addresses: &[String]) -> Result<()> {
    let db = dir.join(crate::config::DB_FILE);
    if !db.exists() {
        return Ok(());
    }
    let store = crate::store::Store::open_existing(&db)
        .with_context(|| format!("is `nuthatch dev` running on {}?", dir.display()))?;
    if store.get_meta(crate::store::REGISTRY_KEY)?.is_none() {
        return Ok(());
    }
    bail!(
        "this nest has already indexed, and a new contract changes what it decodes, so `nuthatch \
         dev` would refuse the stored data. Either re-index every contract: remove `{db}` and \
         `segments/` from {dir}, then run `add` again. Or index the new contract as a nest of its \
         own: `nuthatch init {addrs} --chain {chain} --dir <new dir>`.",
        db = crate::config::DB_FILE,
        dir = dir.display(),
        addrs = addresses.join(" "),
        chain = config.nest.chain,
    )
}

/// `nuthatch schema` - regenerate the derived artifacts (`schema.json`, `llms.txt`, `semantic.toml`
/// footguns) from the current `nuthatch.toml`. The manual counterpart to what `init`/`add` do
/// automatically: run it after hand-editing the config - notably adding a factory `[[templates]]` /
/// `[[factories]]`, which introduces the `{template}__{event}` tables and their `*_dec` columns that
/// the auto path never saw. Idempotent: authored views and semantic descriptions are preserved.
pub async fn regen(args: crate::cli::SchemaArgs) -> Result<()> {
    let dir = PathBuf::from(&args.dir);
    prose_on_stderr(args.json);
    let before = Files::when(args.json, &dir);
    regen_artifacts(&dir)?;
    if let Some(before) = &before {
        let step = next_step_for(&args.dir, &dir, &[]).await?;
        let done = Scaffolded::next(step.command);
        println!("{}", done.report(&dir, before)?);
    }
    Ok(())
}

/// The files half of `schema`, without a next step: `port` runs it on a nest it has just written.
pub fn regen_artifacts(dir: &Path) -> Result<()> {
    let config = Config::load(dir)
        .with_context(|| format!("no nest at '{}' (need a nuthatch.toml)", dir.display()))?;
    let n = write_nest_artifacts(dir, &config.nest.chain, &config, AgentDocs::Rewrite)?;
    say!("✓ regenerated schema.json + AI surface from nuthatch.toml - {n} table(s)");
    Ok(())
}

/// `nuthatch nest rename-alias <old> <new>` (#671). Declared, not inferred: `merge` still will not
/// guess a rename, because it cannot tell one from a removal.
pub fn rename_alias(dir: &Path, old: &str, new: &str) -> Result<()> {
    if !is_valid_alias(new) {
        bail!("alias '{new}' must match [a-z][a-z0-9_]*");
    }
    if old == new {
        bail!("old and new alias are the same");
    }
    let mut config = Config::load(dir)
        .with_context(|| format!("no nest at '{}' (need a nuthatch.toml)", dir.display()))?;
    let idx = config
        .contracts
        .iter()
        .position(|c| c.alias == old)
        .ok_or_else(|| anyhow::anyhow!("no contract with alias '{old}' in this nest"))?;
    if config.contracts.iter().any(|c| c.alias == new) {
        bail!("alias '{new}' is already used in this nest");
    }
    let old_abi = dir.join(&config.contracts[idx].abi);
    let new_rel = format!("abis/{new}.json");
    let new_abi = dir.join(&new_rel);
    let moved = old_abi.exists() && old_abi != new_abi;
    if moved {
        std::fs::rename(&old_abi, &new_abi)
            .with_context(|| format!("moving {} → {}", old_abi.display(), new_abi.display()))?;
    }
    config.contracts[idx].alias = new.to_string();
    config.contracts[idx].abi = new_rel;
    if let Err(e) = config.save(dir) {
        if moved {
            if let Err(back) = std::fs::rename(&new_abi, &old_abi) {
                return Err(e.context(format!(
                    "and moving the ABI back failed ({back}): it is at {}, the config still names {}",
                    new_abi.display(),
                    old_abi.display()
                )));
            }
        }
        return Err(e);
    }
    if let Some(mut sem) = crate::semantic::load(dir)? {
        crate::semantic::rekey_alias(&mut sem, old, new);
        crate::semantic::save(dir, &sem)?;
    }
    write_nest_artifacts(dir, &config.nest.chain, &config, AgentDocs::Rewrite)?;
    say!("✓ renamed alias {old} → {new}");
    Ok(())
}

/// Regenerate the derived artifacts **if they are missing or older than `nuthatch.toml`**, returning
/// what it did so the caller can say so.
///
/// A hand-written `nuthatch.toml` has no `schema.json`, and the consequence is worse than a missing
/// file: `schema.json` is what creates the derived `{col}_dec` columns, while the *advice* to use them
/// comes from the live registry. So the schema tool confidently recommended `delta → delta_dec` on 196
/// lines while **zero** `_dec` columns existed, and an agent following that advice got
/// `Binder Error: Referenced column "delta_dec" not found` (issue #241 item 2).
///
/// The AI surface being confidently wrong is the most expensive place to be wrong, so this does not
/// warn - it fixes. Regenerating is cheap, idempotent, and preserves authored views and semantic
/// descriptions; `dev` already rebuilds the child registry on startup for the same reason.
pub fn refresh_stale_artifacts(dir: &Path, config: &Config) -> Result<Option<String>> {
    let schema = dir.join("schema.json");
    let toml = dir.join(crate::config::CONFIG_FILE);
    let why = if !schema.exists() {
        "schema.json was missing"
    } else {
        // Compare mtimes. An unreadable timestamp on either side means "cannot prove it is fresh",
        // and regenerating costs milliseconds - so the doubt resolves toward correctness.
        let stale = match (
            std::fs::metadata(&schema).and_then(|m| m.modified()),
            std::fs::metadata(&toml).and_then(|m| m.modified()),
        ) {
            (Ok(s), Ok(t)) => s < t,
            _ => true,
        };
        if !stale {
            return Ok(None);
        }
        "schema.json was older than nuthatch.toml"
    };
    // The agent docs are part of the NID, and a timestamp must not move it: they stay as they are,
    // and `nuthatch schema` regenerates them when someone asks.
    let n = write_nest_artifacts(dir, &config.nest.chain, config, AgentDocs::KeepExisting)?;
    Ok(Some(format!(
        "{why} - regenerated schema.json ({n} table(s)); llms.txt, AGENTS.md and SKILL.md are left as they \
         are, `nuthatch schema` regenerates them. The `{{col}}_dec` companions the schema tool \
         recommends come from schema.json."
    )))
}

/// Build the registry from the vendored ABIs and (re)write the derived artifacts - `schema.json` and
/// the AI surface (`llms.txt` + the scaffolded skill). One source of truth: `init` and `add` both
/// call this so the artifacts never drift from `nuthatch.toml`. Returns the table count.
/// `nuthatch init --from-subgraph <cid|url>` (#241 item 5).
///
/// Ports a subgraph manifest into a nest: `dataSources` become `[[contracts]]`,
/// `templates` become `[[templates]]`, ABIs are vendored from the CIDs the
/// manifest pins, and `startBlock` carries across so the backfill starts where
/// the subgraph did rather than at genesis.
///
/// The report at the end is the point as much as the config is. A manifest
/// cannot say which template a factory creates — that lives in the mapping
/// WASM — so this states plainly what it mapped, what it skipped, and which
/// templates still need a creating event, rather than emitting a config that
/// looks complete and indexes nothing.
async fn init_from_subgraph(source: &str, args: &InitArgs) -> Result<()> {
    use crate::subgraph_import as sg;
    use std::collections::BTreeMap;

    refuse_existing_nest(Path::new(&args.dir))?;
    let gateways: Vec<String> = if args.ipfs.is_empty() {
        sg::DEFAULT_IPFS_GATEWAYS
            .iter()
            .map(|s| s.to_string())
            .collect()
    } else {
        args.ipfs.clone()
    };

    // A path that exists is read from disk; anything else goes to the gateways (#1321). The home it
    // returns is threaded to every ABI read, because whether a `file:` reference means anything is a
    // property of where the manifest came from, not of the reference.
    let (raw, home) = sg::read_manifest(source, &gateways).await?;
    match &home {
        sg::ManifestHome::Local(dir) => {
            say!(
                "→ reading subgraph manifest {source} (local, ABIs resolve under {})…",
                dir.display()
            )
        }
        sg::ManifestHome::Remote => say!("→ fetching subgraph manifest {source}…"),
    }
    let manifest = sg::parse_manifest(&raw)?;

    let network = manifest.network()?;
    // `--chain` wins if given: a manifest's network name and ours can disagree
    // (and a user porting to a fork needs the override).
    let chain = match &args.chain {
        Some(name) => chains::resolve(name, &args.rpc).await?,
        None => chains::lookup(&network)
            .with_context(|| {
                let known = chains::all()
                    .iter()
                    .map(|c| c.name)
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "the manifest indexes '{network}', which nuthatch has no built-in chain for \
                     (built-in: {known}). Re-run with --chain <name> --rpc <url> to point at it \
                     yourself, exactly: {} init --from-subgraph {source} --chain {network} \
                     --rpc <url>",
                    crate::launcher::program()
                )
            })?
            .into(),
    };

    let dir = PathBuf::from(&args.dir);
    std::fs::create_dir_all(dir.join("abis"))
        .with_context(|| format!("cannot create {}", dir.display()))?;

    let mut notes: Vec<String> = Vec::new();
    let mut taken: BTreeMap<String, u32> = BTreeMap::new();
    // CID -> ABI body, so a shared ABI is downloaded once however many sources pin it.
    let mut fetched: BTreeMap<String, serde_json::Value> = BTreeMap::new();
    let mut contracts: Vec<Contract> = Vec::new();
    let mut address_params: Vec<sg::AddressParam> = Vec::new();
    // Sources whose only handlers are block handlers: no event of theirs was ever decoded (#1941).
    let mut block_only: Vec<&sg::ManifestSource> = Vec::new();

    // ── dataSources → [[contracts]] ──────────────────────────────────────
    for ds in &manifest.data_sources {
        if !ds.is_evm() {
            notes.push(format!(
                "skipped `{}` (kind `{}`) - nuthatch indexes EVM logs, and stores a content \
                 hash as a column value rather than fetching what it points at",
                ds.name, ds.kind
            ));
            continue;
        }
        if ds.events.is_empty() && ds.has_block_handlers && !ds.has_call_handlers {
            block_only.push(ds);
            continue;
        }
        let Some(address) = ds.address.clone() else {
            notes.push(format!(
                "skipped `{}` - an EVM dataSource with no `source.address`",
                ds.name
            ));
            continue;
        };
        // A subgraph may legitimately declare a placeholder it never indexes.
        if address
            .trim_start_matches("0x")
            .trim_matches('0')
            .is_empty()
        {
            notes.push(format!("skipped `{}` - address is {address}", ds.name));
            continue;
        }
        // Normalise before anything is fetched or written. This is the one check that used to
        // abort the whole import, and it fired after the ABI was already on disk and the alias
        // already consumed - a malformed address is the manifest's mistake, and every other
        // malformed field here is a note and a `continue`.
        let address = match normalise_address(&address) {
            Ok(a) => a,
            Err(e) => {
                notes.push(format!("skipped `{}` - {e}", ds.name));
                continue;
            }
        };
        let Some(abi_ref) = ds.own_abi().cloned() else {
            notes.push(format!(
                "skipped `{}` - the manifest pins no ABI for it, so there is nothing to decode",
                ds.name
            ));
            continue;
        };
        if ds.abi_is_fallback() {
            notes.push(format!(
                "`{}` asks for ABI `{}`, which `mapping.abis` does not contain - vendored `{}` \
                 instead; check it decodes what you expect",
                ds.name,
                ds.abi_name.as_deref().unwrap_or("?"),
                abi_ref.name
            ));
        }

        let alias = sg::dedupe_alias(&sg::to_alias(&ds.name), &mut taken);
        let abi_json = fetch_and_vendor_abi(
            &dir,
            &alias,
            &abi_ref,
            &gateways,
            &home,
            &mut notes,
            &mut fetched,
        )
        .await?;
        notes.extend(sg::topic_filter_notes(ds, &abi_json));
        address_params.extend(
            sg::address_params(&alias, &abi_json)
                .into_iter()
                .filter(|p| {
                    ds.events.is_empty()
                        || ds.events.iter().any(|sig| sg::event_name(sig) == p.event)
                }),
        );

        // Carry the manifest's event allowlist: a subgraph that handles only
        // `Transfer` should not silently grow every other event's table.
        let events: Vec<String> = ds
            .events
            .iter()
            .map(|sig| sg::event_name(sig).to_string())
            .collect();
        // An empty allowlist means "every event in the ABI" (see `config::Contract::events`),
        // so a source whose handlers are all block/call handlers lands in exactly the state the
        // comment above says it should not - silently, unless we say so.
        if events.is_empty() && ds.has_call_handlers {
            notes.push(format!(
                "`{}` declares only block/call handlers. A block handler's nearest equivalent is \
                 `[extract] blocks = true`; a call handler is `[extract] top_level_calls = true`. \
                 This contract will index **every** event its ABI defines; narrow it with \
                 `events = [...]` in nuthatch.toml if that is not what you want",
                ds.name
            ));
        }
        if let Some(end) = ds.end_block {
            notes.push(format!(
                "`{}` stops at block {end} in the subgraph; a nest has no end block, so it will \
                 keep indexing past it",
                ds.name
            ));
        }

        say!(
            "  ✓ {alias:<28} {address}  start={}  {} event(s)",
            ds.start_block
                .map(|b| b.to_string())
                .unwrap_or_else(|| "-".into()),
            events.len()
        );
        contracts.push(Contract {
            alias,
            address,
            start_block: ds.start_block,
            abi: String::new(), // filled below, once the alias is final
            events,
        });
        // `abi` path mirrors the alias; set it now that the alias is settled.
        let last = contracts.last_mut().expect("just pushed");
        last.abi = format!("abis/{}.json", last.alias);
    }

    // A subgraph made only of block handlers gets block rows, the one thing such a handler can be
    // reading from the manifest's point of view. Beside event sources it is dropped instead: block
    // rows cost a header per block, which the rest of the nest did not ask for.
    let blocks = contracts.is_empty() && !block_only.is_empty();
    for ds in &block_only {
        let start = ds
            .start_block
            .map(|b| format!(" from block {b}"))
            .unwrap_or_default();
        notes.push(if blocks {
            format!(
                "`{}` has only block handlers, so this nest indexes block rows (`[extract] blocks \
                 = true`) rather than its ABI's events. The subgraph ran{start}; with no contract \
                 there is no start block, so give `dev --backfill <blocks>` to reach back",
                ds.name
            )
        } else {
            format!(
                "skipped `{}` - it has only block handlers, and what they read lives in the \
                 mapping. `[extract] blocks = true` adds a row per block{start} if the header \
                 fields are what it needs",
                ds.name
            )
        });
    }

    if contracts.is_empty() && !blocks {
        bail!(
            "no indexable dataSources in this manifest - {} source(s) were all skipped:\n  {}",
            manifest.data_sources.len(),
            notes.join("\n  ")
        );
    }

    // ── templates → [[templates]] ────────────────────────────────────────
    let mut templates: Vec<crate::config::Template> = Vec::new();
    // `file/ipfs` templates, reported separately because their remedy is `[[ipfs]]`, not `[[factories]]`.
    let mut ipfs_templates: Vec<String> = Vec::new();
    // Manifest name → the alias it actually settled on, so factory rules can be emitted
    // against the same name the `[[templates]]` entry carries.
    let mut template_alias: BTreeMap<String, String> = BTreeMap::new();
    for t in &manifest.templates {
        if !t.is_evm() {
            // A `file/ipfs` template is not an unportable thing any more (RFC-0037): it is a
            // resolution nuthatch can express, once somebody says which column carries the CID.
            // Which column that is lives in the mapping WASM - same reason a factory's rule does -
            // so the manifest cannot tell us, but "we cannot do this" is now the wrong answer.
            if t.kind.starts_with("file/ipfs") {
                ipfs_templates.push(t.name.clone());
            } else {
                notes.push(format!("skipped template `{}` (kind `{}`)", t.name, t.kind));
            }
            continue;
        }
        let Some(abi_ref) = t.own_abi().cloned() else {
            notes.push(format!("skipped template `{}` - no ABI pinned", t.name));
            continue;
        };
        let alias = sg::dedupe_alias(&sg::to_alias(&t.name), &mut taken);
        let abi_json = fetch_and_vendor_abi(
            &dir,
            &alias,
            &abi_ref,
            &gateways,
            &home,
            &mut notes,
            &mut fetched,
        )
        .await?;
        notes.extend(sg::topic_filter_notes(t, &abi_json));
        // Both the entry and its ABI path must use the *settled* alias. Recomputing
        // `to_alias(&t.name)` here would name the file the template was never written to:
        // a dataSource `Vault` plus a template `Vault` — the canonical factory shape — makes
        // the template point at the dataSource's ABI. Nothing errors, because that file
        // exists; every discovered child is just decoded against the wrong contract.
        template_alias.insert(t.name.clone(), alias.clone());
        // Carry the manifest's own allowlist, exactly as the `[[contracts]]` loop does. A subgraph
        // declares `eventHandlers` per template, so the manifest already says which of the ABI's
        // events the author cared about - dropping it here made an imported nest decode a superset
        // of what the subgraph decoded, which is the one thing this import must not do.
        let events: Vec<String> = t
            .events
            .iter()
            .map(|sig| sg::event_name(sig).to_string())
            .collect();
        // The gap is worth saying out loud at init: it is the difference between the workload the
        // subgraph ran and the one this nest will run, and it is invisible until a row count
        // surprises someone.
        if !events.is_empty() {
            let defined = abi_json
                .as_array()
                .map(|a| a.iter().filter(|e| e["type"] == "event").count())
                .unwrap_or(0);
            if defined > events.len() {
                notes.push(format!(
                    "template `{alias}` handles {} of the {defined} events its ABI defines - \
                     the rest are not indexed",
                    events.len()
                ));
            }
        }
        templates.push(crate::config::Template {
            name: alias.clone(),
            abi: format!("abis/{alias}.json"),
            filter: None,
            events,
        });
    }

    // ── factory inference ────────────────────────────────────────────────
    // Inference runs on the manifest's own names, so the rules it returns have to be mapped
    // back through the same settled aliases before they are written out.
    let template_names: Vec<String> = template_alias.keys().cloned().collect();
    let (inferred, unresolved) = sg::infer_factories(&template_names, &address_params);

    let factories: Vec<crate::config::Factory> = inferred
        .iter()
        .map(|f| crate::config::Factory {
            watch: f.watch.clone(),
            event: f.event.clone(),
            child_param: f.child_param.clone(),
            // The settled alias, not a fresh `to_alias` of the manifest name — see the
            // template loop above. A recomputed alias names a template that may not exist.
            template: template_alias
                .get(&f.template)
                .cloned()
                .unwrap_or_else(|| sg::to_alias(&f.template)),
            start: None,
        })
        .collect();

    let rpc_urls = persistable_rpcs(
        &args.rpc,
        &chain
            .rpc_urls
            .iter()
            .map(|s| s.to_string())
            .collect::<Vec<_>>(),
    );
    let config = Config {
        state_rpc_urls: Vec::new(),
        read_only_role: false,
        freshness: Default::default(),
        ipfs_window_deadline: crate::ipfs_resolve::WINDOW_DEADLINE,
        route: None,
        chain_policy: Default::default(),
        cursor_max_rss_mb: None,
        window_deadline: None,
        runtime_dir: None,
        cursor_sql_permits: None,
        strict_isolation: false,
        ipfs_gateways: Vec::new(),
        ipfs: Vec::new(),
        nest: Nest {
            name: nest_name(&dir),
            chain: chain.name.clone(),
            chain_id: chain.chain_id,
            rpc_urls,
            schema_version: crate::config::required_schema_version(timestamp_policy(args)),
            block_timestamps: timestamp_policy(args),
        },
        contracts,
        flags: crate::config::Flags::default(),
        alerts: Vec::new(),
        templates,
        factories,
        webhooks: Vec::new(),
        extract: Extract {
            blocks,
            ..Extract::default()
        },
        calls: Vec::new(),
        address_history: None,
    };
    config.save(&dir)?;
    let table_count = write_nest_artifacts(&dir, &chain.name, &config, AgentDocs::Rewrite)?;

    // ── the honest report ────────────────────────────────────────────────
    say!(
        "\n✓ scaffolded nest '{}' from subgraph {source}",
        config.nest.name
    );
    say!(
        "    {} contract(s), {} template(s), {} table(s) on {}",
        config.contracts.len(),
        config.templates.len(),
        table_count,
        chain.name
    );
    for f in &inferred {
        say!(
            "  ✓ factory: {}.{} → {} via `{}` ({})",
            f.watch,
            f.event,
            f.template,
            f.child_param,
            f.because
        );
    }
    for u in &unresolved {
        // Say the name `[[factories]] template =` takes: the settled alias in nuthatch.toml, not the
        // manifest's own spelling (`AToken` vs `a_token`).
        let template_name = template_alias.get(&u.template).unwrap_or(&u.template);
        if u.candidates.is_empty() {
            say!(
                "  ⚠ template `{}` has no creating event in this manifest - it will index \
                 nothing until you add a [[factories]] rule",
                template_name
            );
        } else {
            say!(
                "  ⚠ template `{}` needs a creating event; candidates:\n      {}",
                template_name,
                u.candidates.join("\n      ")
            );
        }
    }
    for n in &notes {
        say!("  ⚠ {n}");
    }
    if !unresolved.is_empty() || !notes.is_empty() {
        say!(
            "\n  The warnings above are work the manifest cannot do for us: which template a \
             factory creates lives in the mapping WASM, not in the manifest. Resolve them by \
             adding [[factories]] rules to nuthatch.toml."
        );
    }
    if !ipfs_templates.is_empty() {
        // Deliberately *not* filed with the warnings above, and deliberately not called "skipped":
        // the remedy is a different config block, and telling someone to write `[[factories]]` for a
        // file template sends them to a rule that cannot express it.
        say!(
            "\n  {} `file/ipfs` template(s) - {} - index the *content* behind a CID. nuthatch \
             resolves those (RFC-0037), but which column carries the CID lives in the mapping WASM \
             rather than the manifest, so it needs one line each:\n\n    \
             [[ipfs]]\n    name = \"token_metadata\"     # the table to put documents in\n    \
             on = \"<table>\"                # the table whose rows carry the CID\n    \
             cid_column = \"<column>\"       # which column that is\n\n  \
             Then run with --ipfs <gateway-or-your-own-node>. Every document is verified against its \
             CID before it is stored, and one that will not resolve leaves no row rather than a wrong \
             one.",
            ipfs_templates.len(),
            ipfs_templates.join(", ")
        );
    }
    Ok(())
}

/// Fetch one ABI by CID and vendor it into `abis/<alias>.json`.
async fn fetch_and_vendor_abi(
    dir: &Path,
    alias: &str,
    abi_ref: &crate::subgraph_import::AbiRef,
    gateways: &[String],
    home: &crate::subgraph_import::ManifestHome,
    notes: &mut Vec<String>,
    fetched: &mut std::collections::BTreeMap<String, serde_json::Value>,
) -> Result<serde_json::Value> {
    use crate::subgraph_import::{AbiLink, Origin};

    // One link, one read. Sharing an ABI across dataSources is the normal shape - every proxy in a
    // beacon codebase pins the same implementation ABI - and re-fetching it per source multiplies
    // gateway load by a factor the manifest chooses. Each source still gets its own file, because
    // the alias is what the config points at. A local path caches on the same key for the same
    // reason: one read, one parse, however many sources name it.
    // The rendered string is not an identity: a repository can quite legitimately contain a
    // `file: Qm...` beside a deployed reference to `/ipfs/Qm...`. Those are different sources,
    // even though the human-facing spelling is the same. Collapsing them here vendors whichever
    // happened to be visited first for both declarations.
    let key = match &abi_ref.link {
        AbiLink::Cid(cid) => format!("cid:{cid}"),
        AbiLink::Path(path) => format!("path:{path}"),
    };
    if let Some(cached) = fetched.get(&key) {
        write_abi(dir, alias, cached)?;
        return Ok(cached.clone());
    }
    let raw = match &abi_ref.link {
        // From the manifest, so CID only - see `subgraph_import::Origin`.
        AbiLink::Cid(cid) => crate::subgraph_import::fetch_ipfs(cid, gateways, Origin::Manifest)
            .await
            .with_context(|| format!("fetching ABI `{}` ({cid})", abi_ref.name))?,
        // A repository manifest (#1321). `resolve_abi_path` refuses a remote manifest outright and
        // refuses a local one that reaches outside its own directory.
        AbiLink::Path(rel) => {
            let path = crate::subgraph_import::resolve_abi_path(home, rel)
                .with_context(|| format!("resolving ABI `{}`", abi_ref.name))?;
            if let crate::subgraph_import::ManifestHome::Local(d) = home {
                if d.canonicalize().is_ok_and(|d| !path.starts_with(d)) {
                    say!(
                        "  note: ABI `{}` read from {} (inside the repository, outside the manifest's directory)",
                        abi_ref.name,
                        path.display()
                    );
                }
            }
            std::fs::read_to_string(&path).with_context(|| {
                format!("reading ABI `{}` from {}", abi_ref.name, path.display())
            })?
        }
    };
    let parsed: serde_json::Value = serde_json::from_str(&raw)
        .with_context(|| format!("ABI `{}` ({key}) is not JSON", abi_ref.name))?;
    // graph-node accepts a Hardhat/Foundry artifact (`{"abi": [...], "bytecode": ...}`) wherever a
    // manifest names an ABI file, and Aave v3 and Balancer v2 ship that shape. Vendor the array, as
    // `read_local_abi` does for `init --abi`.
    let parsed = match parsed {
        serde_json::Value::Object(mut o) if o.get("abi").is_some_and(|a| a.is_array()) => {
            o.remove("abi").unwrap_or_default()
        }
        other => other,
    };
    if !parsed.is_array() {
        notes.push(format!(
            "ABI `{}` is not a JSON array - vendored as-is, but the registry may reject it",
            abi_ref.name
        ));
    }
    write_abi(dir, alias, &parsed)?;
    fetched.insert(key, parsed.clone());
    Ok(parsed)
}

/// Vendor one ABI under its settled alias.
fn write_abi(dir: &Path, alias: &str, abi: &serde_json::Value) -> Result<()> {
    std::fs::write(
        dir.join(format!("abis/{alias}.json")),
        serde_json::to_string_pretty(abi).context("failed to serialise ABI")?,
    )
    .with_context(|| format!("failed to write abis/{alias}.json"))
}

/// The decode identity a nest's rows are produced under: the event registry folded with every other
/// declared source of rows, in a fixed order.
///
/// `schema.json`, the store's identity guard and query provenance all read this one function. The
/// guard and provenance used to hash the event registry alone, so an event-less nest (a calldata-only
/// DataEdge) claimed `e3b0c442…`, the hash of nothing, and changing an `[[ipfs]]` or `[[calls]]`
/// declaration went unnoticed by a store that had already indexed under the old one.
pub fn decode_identity(
    dir: &Path,
    config: &Config,
    registry: &crate::registry::DecodeRegistry,
) -> Result<[u8; 32]> {
    identity_under(dir, config, registry, crate::calls::decl_hash)
}

/// [`decode_identity`] as identity formula 2 computed it, before `[[calls]]` covered what a
/// row-driven call reads (#2697). A store recorded under it is adopted once, not refused.
pub fn decode_identity_formula_2(
    dir: &Path,
    config: &Config,
    registry: &crate::registry::DecodeRegistry,
) -> Result<[u8; 32]> {
    identity_under(dir, config, registry, crate::calls::decl_hash_formula_2)
}

fn identity_under(
    dir: &Path,
    config: &Config,
    registry: &crate::registry::DecodeRegistry,
    calls_hash: fn(&[crate::calls::CallDecl]) -> [u8; 32],
) -> Result<[u8; 32]> {
    use sha2::{Digest, Sha256};
    let fold = |hash: [u8; 32], part: [u8; 32]| -> [u8; 32] {
        let mut h = Sha256::new();
        h.update(hash);
        h.update(part);
        h.finalize().into()
    };
    let mut hash = registry.hash();
    // RFC-0014: two nests differing only in what they extract must not claim one decode version.
    if config.extract.decodes_calls() {
        hash = fold(
            hash,
            crate::calldata::CallRegistry::from_nest(dir, config)?.hash(),
        );
    }
    if !config.ipfs.is_empty() {
        hash = fold(hash, crate::ipfs::decl_hash(&config.ipfs));
    }
    // RFC-0023 tier 3: a declared read is a table too, and moves the identity for the same reason.
    if !config.calls.is_empty() {
        hash = fold(hash, calls_hash(&config.calls));
    }
    Ok(hash)
}

/// Write a derived file only when its bytes change, and say whether it did (#2530). Rewriting the
/// same bytes truncates a file a concurrent `nest nid` may be hashing.
pub(crate) fn write_if_changed(path: &Path, bytes: impl AsRef<[u8]>) -> std::io::Result<bool> {
    let bytes = bytes.as_ref();
    if std::fs::read(path).is_ok_and(|old| old == bytes) {
        return Ok(false);
    }
    std::fs::write(path, bytes)?;
    Ok(true)
}

/// The agent docs that no longer describe `schema.json`'s tables, named; `None` when they agree or
/// there is nothing to compare. `dev` never rewrites these (they are hashed into the NID), so this is
/// how a real edit to `nuthatch.toml` is noticed.
pub fn agent_docs_lag(dir: &Path) -> Option<String> {
    let tables: std::collections::BTreeSet<String> =
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(dir.join("schema.json")).ok()?)
            .ok()?
            .get("tables")?
            .as_array()?
            .iter()
            .filter_map(|t| t.get("table")?.as_str().map(str::to_string))
            .collect();
    let mut stale = Vec::new();
    for doc in ["llms.txt", nuthatch_scaffold::AGENTS_MD] {
        let Ok(text) = std::fs::read_to_string(dir.join(doc)) else {
            continue;
        };
        if doc == nuthatch_scaffold::AGENTS_MD
            && !text.starts_with(nuthatch_scaffold::AGENTS_MD_MARK)
        {
            continue;
        }
        let listed: std::collections::BTreeSet<String> = text
            .lines()
            .skip_while(|l| !l.starts_with("## Tables"))
            .skip(1)
            .take_while(|l| !l.starts_with("## "))
            .filter_map(|l| l.strip_prefix("- `")?.split('`').next().map(str::to_string))
            .collect();
        if listed != tables {
            stale.push(doc);
        }
    }
    if let Ok(skill) = std::fs::read_to_string(dir.join(".claude/skills/nuthatch/SKILL.md")) {
        let example = skill
            .split("FROM ")
            .nth(1)
            .and_then(|r| r.split('\'').next())
            .map(str::trim);
        if example.is_some_and(|e| !e.starts_with('<') && !tables.contains(e)) {
            stale.push(".claude/skills/nuthatch/SKILL.md");
        }
    }
    (!stale.is_empty()).then(|| stale.join(" and "))
}

/// Whether writing a nest's artifacts may replace the agent docs it already has.
#[derive(Clone, Copy, PartialEq)]
enum AgentDocs {
    Rewrite,
    /// Write `llms.txt`, `AGENTS.md` and `SKILL.md` only where missing: they are hashed into the NID.
    KeepExisting,
}

/// Every table the nest's config and ABIs produce: what schema.json is written from.
fn nest_tables(
    dir: &Path,
    config: &Config,
) -> Result<(
    crate::registry::DecodeRegistry,
    Vec<crate::registry::TableSchema>,
)> {
    let registry = crate::registry::from_nest(dir, config)?;
    let calls = crate::indexer::call_registry(dir, config)?;
    let schema = crate::indexer::full_schema(&registry, calls.as_ref(), config);
    crate::indexer::refuse_duplicate_tables(&schema)?;
    Ok((registry, schema))
}

fn write_nest_artifacts(
    dir: &Path,
    chain_name: &str,
    config: &Config,
    docs: AgentDocs,
) -> Result<usize> {
    let (registry, schema) = nest_tables(dir, config)?;
    let hash = decode_identity(dir, config, &registry)?;
    let schema_path = dir.join("schema.json");
    if !write_if_changed(&schema_path, nuthatch_scaffold::schema_json(hash, &schema)?)
        .context("failed to write schema.json")?
    {
        // Unchanged, but now current: `refresh_stale_artifacts` judges it by its mtime.
        std::fs::File::options()
            .write(true)
            .open(&schema_path)
            .and_then(|f| f.set_modified(std::time::SystemTime::now()))
            .context("failed to touch schema.json")?;
    }
    scaffold_ai_surface_with(dir, chain_name, &config.contracts, &schema, docs)?;

    // The logic layer (RFC-0018 §1): scaffold `views/` with a commented, ready-to-uncomment starter so
    // the authored-derivations layer is *discoverable* the moment you `init` - the happy path is
    // unchanged (a directory of comments; the commented starter is a no-op that validates clean).
    scaffold_views(dir, &schema)?;

    // The governed semantic layer (RFC-0016): generate `semantic.toml` from the registry - ABI-seeded
    // descriptions + derived footguns. On `add`, merge onto the existing file so authored descriptions
    // survive while the footguns are refreshed (init has no existing file, so it just writes fresh).
    let generated = crate::semantic::generate(&schema, &config.nest.name, chain_name);
    let sem = match crate::semantic::load(dir)? {
        Some(existing) => crate::semantic::merge(existing, generated),
        None => generated,
    };
    crate::semantic::save(dir, &sem)?;

    Ok(schema.len())
}

/// Opens and closes the section nuthatch appends to a file that is not its own, so a second run
/// finds it and rewrites just that block.
const SECTION_BEGIN: &str = "nuthatch:begin";
const SECTION_END: &str = "nuthatch:end";

/// The directory `init` writes to when `--dir` is not given: the current one, unless that is a
/// non-empty git repository with its own `AGENTS.md` or `.gitignore`, where scaffolding at the root
/// would skip both (#3025) and bury the repository's files under a nest's. Returns whether it chose
/// `nest` for that reason. An explicit `--dir` (even `.`) is never second-guessed.
fn resolve_dir(args: &mut InitArgs, cwd: &Path) -> bool {
    if !args.dir.is_empty() {
        return false;
    }
    let (dir, host) = default_dir(args, cwd);
    args.dir = dir.to_string();
    host
}

/// What an unset `--dir` means, and whether that is the `nest` subdirectory of a host repository.
/// The one place the default is decided, so a reader that runs before `resolve_dir` agrees with it.
fn default_dir(args: &InitArgs, cwd: &Path) -> (&'static str, bool) {
    let host = args.from.is_none() && in_host_repo(cwd);
    (if host { "nest" } else { "." }, host)
}

fn warn_about_cwd() {
    let home = std::env::home_dir().and_then(|path| path.canonicalize().ok());
    let reason = if home.is_some() && home == std::env::current_dir().ok() {
        "is your home directory ($HOME)"
    } else if std::fs::read_dir(".").is_ok_and(|mut entries| entries.next().is_some()) {
        "is not empty"
    } else {
        return;
    };
    eprintln!(
        "warning: the current directory {reason}. Writing nest files here. \
         Use --dir <new-dir> to keep them in a separate directory."
    );
}

/// Said before anything else, so it is the first thing a person sees.
fn say_early(json: bool) {
    prose_on_stderr(json);
    say!(
        "note:  this is a git repository with its own AGENTS.md or .gitignore, so the nest goes in \
         ./nest (pass --dir . to scaffold here instead)"
    );
}

fn in_host_repo(dir: &Path) -> bool {
    dir.join(".git").exists()
        && !dir.join(crate::config::CONFIG_FILE).exists()
        && (dir.join("AGENTS.md").is_file() || dir.join(".gitignore").is_file())
}

/// Scaffold files that were already in `dir`, which the scaffold keeps rather than writes.
fn existing_scaffold_files(dir: &Path) -> Vec<String> {
    [
        "AGENTS.md",
        ".gitignore",
        ".gitattributes",
        "semantic.toml",
        "views/README.md",
        "views/10-example.sql",
    ]
    .into_iter()
    .filter(|f| dir.join(f).is_file())
    .map(String::from)
    .collect()
}

/// What [`append_section`] did to the file.
#[derive(Debug, PartialEq, Eq)]
enum Section {
    /// Already there with this very text (or its end marker is missing, so it cannot be delimited).
    Unchanged,
    /// No section yet: one was added.
    Appended,
    /// A section was there with other text: its block was replaced, the rest of the file untouched.
    Updated,
}

/// Write a `begin`/`end`-delimited section into `path`: appended if none is there, replaced in place
/// if one is (so a re-created nest or changed generated text refreshes it, #3157), left alone if it
/// already reads the same. `html` picks Markdown's comment syntax over a `#` line.
fn append_section(path: &Path, html: bool, body: &str) -> Result<Section> {
    let text =
        std::fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?;
    let what = "written by `nuthatch init`; safe to delete";
    let block = if html {
        format!("<!-- {SECTION_BEGIN}: {what} -->\n{body}<!-- {SECTION_END} -->\n")
    } else {
        format!("# {SECTION_BEGIN}: {what}\n{body}# {SECTION_END}\n")
    };
    let had = text.contains(SECTION_BEGIN);
    let out = if let Some(at) = text.find(SECTION_BEGIN) {
        // The block runs from the start of the line holding the begin marker to the end of the line
        // holding the end marker.
        let start = text[..at].rfind('\n').map_or(0, |i| i + 1);
        let Some(end_at) = text[at..].find(SECTION_END).map(|i| at + i) else {
            return Ok(Section::Unchanged);
        };
        let end = text[end_at..]
            .find('\n')
            .map_or(text.len(), |i| end_at + i + 1);
        if text[start..end] == block {
            return Ok(Section::Unchanged);
        }
        format!("{}{}{}", &text[..start], block, &text[end..])
    } else {
        let mut out = text;
        if !out.is_empty() && !out.ends_with('\n') {
            out.push('\n');
        }
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&block);
        out
    };
    std::fs::write(path, out).with_context(|| format!("failed to write {}", path.display()))?;
    Ok(if had {
        Section::Updated
    } else {
        Section::Appended
    })
}

/// Ignore rules for a nest at `prefix` (`""` inside the nest, `nest/` from the repository root).
fn ignore_body(prefix: &str) -> String {
    nuthatch_scaffold::GITIGNORE
        .lines()
        // A blank line prefixed would be the bare pattern `nest/`, ignoring the whole nest; a
        // comment or negation prefixed would change meaning.
        .filter(|l| !l.trim().is_empty() && !l.starts_with('#'))
        .map(|l| match (prefix.is_empty(), l.strip_prefix('!')) {
            (false, Some(rest)) => format!("!{prefix}{rest}\n"),
            _ => format!("{prefix}{l}\n"),
        })
        .collect()
}

/// An `AGENTS.md` or `.gitignore` that was already in the nest directory is the author's, so `init`
/// appends a delimited nuthatch section to it instead of skipping it in silence (#3025). Idempotent:
/// a section already there is rewritten in place (#3157), and left alone when it already reads the
/// same. Returns the files it appended to and the ones whose section it updated.
fn adopt_existing_files(
    dir: &Path,
    chain: &str,
    config: &Config,
    existing: &[String],
) -> Result<Adopted> {
    let mut appended = Adopted::default();
    let had = |f: &str| existing.iter().any(|e| e == f);
    let agents = dir.join(nuthatch_scaffold::AGENTS_MD);
    // A file `init` wrote itself carries nuthatch's mark and is not the author's.
    let authored = had("AGENTS.md")
        && std::fs::read(&agents)
            .is_ok_and(|b| !b.starts_with(nuthatch_scaffold::AGENTS_MD_MARK.as_bytes()));
    if authored {
        let (_, schema) = nest_tables(dir, config)?;
        let contracts: Vec<(&str, &str)> = config
            .contracts
            .iter()
            .map(|c| (c.alias.as_str(), c.address.as_str()))
            .collect();
        let full = nuthatch_scaffold::agents_md(chain, &contracts, &schema);
        // Minus the "written by nuthatch" mark and the title: this is a section of someone's file,
        // so its headings go one level down.
        let body: String = full
            .lines()
            .skip_while(|l| *l != "# AGENTS.md")
            .skip(1)
            .map(|l| match l.strip_prefix("## ") {
                Some(h) => format!("### {h}\n"),
                None => format!("{l}\n"),
            })
            .collect();
        let body = format!("## Nuthatch nest\n{body}");
        appended.note(agents.clone(), append_section(&agents, true, &body)?);
    }
    if had(".gitignore") {
        let ignore = dir.join(".gitignore");
        appended.note(
            ignore.clone(),
            append_section(&ignore, false, &ignore_body(""))?,
        );
    }
    Ok(appended.canonical())
}

/// The repository around a nest `init` put in `./<sub>`: a pointer in its `AGENTS.md`, and the nest's
/// store and sealed data in its `.gitignore`. Returns the files it appended to.
fn adopt_host_files(host: &Path, sub: &str) -> Result<Adopted> {
    let mut appended = Adopted::default();
    let agents = host.join("AGENTS.md");
    if agents.is_file() {
        let body = format!(
            "## Nuthatch nest\n\nThe `{sub}/` directory is a nuthatch nest: a local SQL index of its contracts. Read\n`{sub}/AGENTS.md` before running or querying it, and query it with\n`nuthatch sql --dir {sub} \"...\" --json` rather than a third-party API.\n"
        );
        appended.note(agents.clone(), append_section(&agents, true, &body)?);
    }
    let ignore = host.join(".gitignore");
    if ignore.is_file() {
        let change = append_section(&ignore, false, &ignore_body(&format!("{sub}/")))?;
        appended.note(ignore, change);
    }
    Ok(appended.canonical())
}

/// The existing files `init` gave a section to, or whose section it refreshed.
#[derive(Debug, Default)]
struct Adopted {
    appended: Vec<PathBuf>,
    updated: Vec<PathBuf>,
}

impl Adopted {
    fn note(&mut self, path: PathBuf, change: Section) {
        match change {
            Section::Appended => self.appended.push(path),
            Section::Updated => self.updated.push(path),
            Section::Unchanged => {}
        }
    }

    fn canonical(self) -> Self {
        let abs = |v: Vec<PathBuf>| -> Vec<PathBuf> {
            v.into_iter()
                .map(|p| std::fs::canonicalize(&p).unwrap_or(p))
                .collect()
        };
        Adopted {
            appended: abs(self.appended),
            updated: abs(self.updated),
        }
    }
}

/// What `init` did with files that were there already, in the prose a person reads.
fn report_adoption(done: &Scaffolded) {
    for path in &done.appended {
        say!("note:  appended a nuthatch section to {} (between `{SECTION_BEGIN}` and `{SECTION_END}`; re-running refreshes it)", path.display());
    }
    for path in &done.updated {
        say!(
            "note:  refreshed the nuthatch section in {}",
            path.display()
        );
    }
    let kept: Vec<&str> = done
        .skipped
        .iter()
        .map(String::as_str)
        .filter(|f| {
            !done
                .appended
                .iter()
                .chain(&done.updated)
                .any(|p| p.file_name().is_some_and(|n| n == *f))
        })
        .collect();
    if !kept.is_empty() {
        say!(
            "note:  already there, so left as they were: {}",
            kept.join(", ")
        );
    }
}

/// Scaffold the `views/` logic layer (RFC-0018 §1b) with a commented, ready-to-uncomment starter view
/// derived from the nest's own first table, plus a README. Idempotent: if `views/` already exists (an
/// `add` on a nest whose author already wrote views), it's left untouched. The starter is entirely
/// comments, so it's a no-op for the query surface and validates clean until the author uncomments it.
/// The store and the admin token are local state, not nest inputs (#2722).
fn scaffold_views(dir: &Path, schema: &[crate::registry::TableSchema]) -> Result<()> {
    let attrs = dir.join(".gitattributes");
    if !attrs.exists() {
        std::fs::write(&attrs, nuthatch_scaffold::GITATTRIBUTES)
            .context("failed to write .gitattributes")?;
    }
    let ignore = dir.join(".gitignore");
    // A nest with a store already has an identity its data is keyed by; `add` must not move it.
    if !ignore.exists() && !dir.join("data").exists() {
        std::fs::write(&ignore, nuthatch_scaffold::GITIGNORE)
            .context("failed to write .gitignore")?;
    }

    let views = dir.join("views");
    if views.exists() {
        return Ok(()); // author already has a views/ - never clobber it
    }
    std::fs::create_dir_all(&views)
        .with_context(|| format!("cannot create {}", views.display()))?;
    std::fs::write(views.join("README.md"), nuthatch_scaffold::VIEWS_README)
        .context("failed to write views/README.md")?;
    std::fs::write(
        views.join("10-example.sql"),
        nuthatch_scaffold::starter_view(schema),
    )
    .context("failed to write views/10-example.sql")?;
    Ok(())
}

/// Where `init` writes the nest: `--dir`, except that `--from` with the default names it after its
/// source.
pub(crate) fn target_dir(args: &InitArgs) -> PathBuf {
    let dir = if args.dir.is_empty() {
        default_dir(args, Path::new(".")).0
    } else {
        args.dir.as_str()
    };
    match &args.from {
        Some(source) if dir == "." => PathBuf::from(source_basename(source)),
        _ => PathBuf::from(dir),
    }
}

/// `init` writes `nuthatch.toml` and `abis/` from scratch, so over an existing nest it would replace
/// the authored config and orphan the data indexed under it.
fn refuse_existing_nest(dir: &Path) -> Result<()> {
    if dir.join(crate::config::CONFIG_FILE).exists() {
        bail!(
            "'{}' already holds a nest ({}), and init would overwrite it. To index another \
             contract in it run `nuthatch add <address> --dir {}`; to start a new nest pass \
             `--dir <new-dir>`.",
            dir.display(),
            crate::config::CONFIG_FILE,
            dir.display()
        );
    }
    Ok(())
}

/// Refuse to write over a file that shares a name with one of `init`'s outputs and is not an earlier
/// run's (#3393). `AGENTS.md`, `.gitignore`, `views/` and `semantic.toml` are kept or merged instead.
fn refuse_overwriting(dir: &Path, nest: &nuthatch_scaffold::Nest) -> Result<()> {
    let abis = nest.contracts.iter().map(|c| (c.abi_path(), Some(&c.abi)));
    let generated = [
        "schema.json",
        "llms.txt",
        ".claude/skills/nuthatch/SKILL.md",
    ]
    .map(|path| (path.to_string(), None));
    for (path, abi) in generated.into_iter().chain(abis) {
        let file = dir.join(&path);
        if !file.exists() {
            continue;
        }
        let text = std::fs::read_to_string(&file).unwrap_or_default();
        let json = serde_json::from_str::<serde_json::Value>(&text).ok();
        let ours = match (abi, path.as_str()) {
            (Some(abi), _) => json.is_some_and(|v| v.get("abi").unwrap_or(&v) == abi),
            (None, "schema.json") => json.is_some_and(|v| v.get("registry_hash").is_some()),
            (None, "llms.txt") => text.starts_with("# nuthatch nest on "),
            (None, _) => text.starts_with("---\nname: nuthatch\n"),
        };
        if !ours {
            bail!(
                "'{}' already exists and init would overwrite it. Nothing was written. Pass \
                 `--dir <new-dir>`, or move the file aside.",
                file.display()
            );
        }
    }
    Ok(())
}

/// Refuse a flag the chosen way of starting a nest would parse and then never read.
fn refuse_inapplicable(args: &InitArgs) -> Result<()> {
    let (mode, ignored): (&str, Vec<(&str, bool, &str)>) = if args.from.is_some() {
        (
            "--from",
            vec![
                ("--chain", args.chain.is_some(), "a published nest names its own chain in nuthatch.toml"),
                ("--rpc", !args.rpc.is_empty(), "a published nest carries its own rpc_urls; pass --rpc to `nuthatch dev` to use yours"),
                ("--start-block", !args.start_block.is_empty(), "a published nest's start blocks are in its nuthatch.toml"),
                ("--no-timestamps", args.no_timestamps, "a published nest's block_timestamps is in its nuthatch.toml"),
                ("--explorer", args.explorer.is_some(), "a published nest vendors its ABIs, so nothing is resolved"),
                ("--ipfs", !args.ipfs.is_empty(), "a published nest vendors its ABIs, so nothing is resolved"),
                ("--alias", !args.alias.is_empty(), "a published nest names its own contracts"),
                ("--abi", !args.abi.is_empty(), "a published nest vendors its ABIs, so nothing is resolved"),
            ],
        )
    } else if args.from_subgraph.is_some() {
        (
            "--from-subgraph",
            vec![
                (
                    "--start-block",
                    !args.start_block.is_empty(),
                    "each data source's startBlock is carried across from the manifest",
                ),
                (
                    "--explorer",
                    args.explorer.is_some(),
                    "ABIs come from the CIDs the manifest pins, not an explorer",
                ),
            ],
        )
    } else {
        return Ok(());
    };
    if let Some((flag, _, why)) = ignored.into_iter().find(|(_, given, _)| *given) {
        bail!("{flag} does not apply to {mode}: {why}");
    }
    Ok(())
}

/// Initialise a nest from a published one - a git URL or a local directory - instead of resolving
/// from addresses. The nest is self-contained (ABIs vendored, `nuthatch.toml` committed), so this
/// clones/copies it and validates it: the toml parses at a supported schema version and the decode
/// registry builds from the vendored ABIs. Publishing a nest is `git push`; consuming it is this.
fn init_from(source: &str, target: &Path) -> Result<()> {
    if source.starts_with('-') {
        bail!("--from '{source}' starts with '-' and cannot be a git URL or a directory");
    }
    if target.exists() && target.read_dir().map(|mut d| d.next().is_some())? {
        bail!(
            "target '{}' already exists and is not empty",
            target.display()
        );
    }

    let created = !target.exists();
    let fetched = if is_git_source(source) {
        say!("→ cloning nest from {source} …");
        let r = clone_repo(source, target);
        // A clone keeps a committed link: refuse it while `.git/` is still the only thing skipped.
        let r = r.and_then(|()| crate::blob::refuse_symlinks(target));
        // Drop the clone's history: a consumed nest is a plain working copy, not a live checkout.
        let _ = std::fs::remove_dir_all(target.join(".git"));
        r
    } else {
        let src = PathBuf::from(source);
        if !src.is_dir() {
            bail!("--from '{source}' is neither a git URL nor an existing local directory");
        }
        say!("→ copying nest from {} …", src.display());
        crate::blob::refuse_symlinks(&src)
            .and_then(|()| copy_dir_except(&src, target, &crate::blob::is_excluded))
    };
    if let Err(e) = fetched {
        // Remove the half-made target only if this call made it; an empty directory that was
        // already there is left as it was.
        if created {
            let _ = std::fs::remove_dir_all(target);
        } else if let Ok(rd) = std::fs::read_dir(target) {
            for e in rd.flatten() {
                let p = e.path();
                let _ = if e.file_type().is_ok_and(|t| t.is_dir()) {
                    std::fs::remove_dir_all(&p)
                } else {
                    std::fs::remove_file(&p)
                };
            }
        }
        return Err(e);
    }
    // Belt and braces: the copy is itself link-free (#2355).
    crate::blob::collect_files(target, None)
        .with_context(|| format!("'{}' is not a valid nuthatch nest", target.display()))?;

    // Validate: it must be a real nest - toml at a supported schema version, ABIs present + decodable.
    let config = Config::load(target)
        .with_context(|| format!("'{}' is not a valid nuthatch nest", target.display()))?;
    let registry = crate::registry::from_nest(target, &config)
        .context("nest ABIs failed to build a decode registry (is the nest self-contained?)")?;
    // Validate factory rules (RFC-0009): references must resolve and depth stays within the ceiling.
    let factories = crate::factory::FactorySet::resolved(&config, &registry)
        .context("nest declares invalid factory/template rules")?;

    say!(
        "✓ nest '{}' ready - {} on {}, {} contract(s), {} table(s), {} anonymous event(s) skipped",
        config.nest.name,
        source_basename(source),
        config.nest.chain,
        config.contracts.len(),
        registry.tables().len(),
        registry.skipped_anonymous(),
    );
    if !factories.is_empty() {
        say!(
            "  factories: {} template(s), {} rule(s) - children discovered at runtime (RFC-0009)",
            config.templates.len(),
            config.factories.len(),
        );
    }
    Ok(())
}

/// Whether `--from` names a git remote (vs. a local directory).
/// Transports git will accept from us. Anything else is not a git source, whatever it is named.
///
/// **Audit finding 6.** The `.git` suffix used to be sufficient on its own, so `ext::sh -c … .git`
/// reached `git clone` - and git's `ext::` transport *executes the command*. It is refused today only
/// by git's own `protocol.ext.allow=never` default (git >= 2.12). An operator with
/// `protocol.ext.allow=always` in their gitconfig - not unheard of in CI images - would have turned
/// `nuthatch init --from <url>` into remote code execution.
///
/// Being safe by someone else's default is not the same as being safe. The scheme is now checked here,
/// so the guarantee is ours: a `.git` suffix qualifies a source only when its transport is one we
/// named. `ext::`, `file::`, `transport-helper::` and anything else are simply not git sources.
const GIT_SCHEMES: &[&str] = &["http://", "https://", "ssh://", "git://"];

fn is_git_source(source: &str) -> bool {
    if source.starts_with("git@") {
        return true; // scp-like syntax: user@host:path, no scheme to check
    }
    if GIT_SCHEMES.iter().any(|p| source.starts_with(p)) {
        return true;
    }
    // A `.git` suffix alone is not enough: it must still look like a plain path or scp-like target,
    // never a transport helper. `::` is the marker git uses for those (`ext::`, `transport::`).
    source.ends_with(".git") && !source.contains("::")
}

/// The nest's own name: the last path component, minus a trailing `.git` or slash.
fn source_basename(source: &str) -> String {
    source
        .trim_end_matches('/')
        .trim_end_matches(".git")
        .rsplit(['/', ':'])
        .next()
        .filter(|s| !s.is_empty())
        .unwrap_or("nest")
        .to_string()
}

/// Shallow-clone a nest repo into `target` using the system `git` (no in-process git dependency).
fn clone_repo(url: &str, target: &Path) -> Result<()> {
    let status = std::process::Command::new("git")
        .args(["clone", "--depth", "1", "--", url])
        .arg(target)
        .status()
        .context("failed to run `git` - is it installed and on PATH?")?;
    if !status.success() {
        bail!("git clone of '{url}' failed");
    }
    Ok(())
}

/// Recursively copy a local nest directory (skipping any `.git`).
pub(crate) fn copy_dir(src: &Path, dst: &Path) -> Result<()> {
    copy_dir_except(src, dst, &|name| name == ".git")
}

/// [`copy_dir`], skipping every entry, at any depth, whose name `skip` matches.
fn copy_dir_except(src: &Path, dst: &Path, skip: &dyn Fn(&std::ffi::OsStr) -> bool) -> Result<()> {
    std::fs::create_dir_all(dst).with_context(|| format!("cannot create {}", dst.display()))?;
    for entry in std::fs::read_dir(src).with_context(|| format!("cannot read {}", src.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        let from = entry.path();
        let to = dst.join(&name);
        let file_type = entry.file_type()?;
        // Before `skip`: a link named like derived state is refused, not silently left out.
        if file_type.is_symlink() {
            // Following a link would copy whatever it points at into the nest, possibly from outside
            // it (#2692). A nest is plain files, so a link is refused rather than dereferenced.
            anyhow::bail!(
                "{} is a symbolic link; a nest cannot contain one",
                from.display()
            );
        }
        if skip(&name) {
            continue;
        }
        if file_type.is_dir() {
            copy_dir_except(&from, &to, skip)?;
        } else {
            std::fs::copy(&from, &to)
                .with_context(|| format!("failed to copy {}", from.display()))?;
        }
    }
    Ok(())
}

/// Resolve the ABI to index events with. For a proxy (e.g. USDC), events emit from the proxy address
/// but use the *implementation's* event definitions, so resolve the implementation's ABI. Falls back
/// to the address's own ABI if it isn't a proxy or the implementation can't resolve. Init-time only -
/// the resolved ABI is vendored and frozen, so the deterministic decode path never depends on a live
/// proxy read.
struct ResolvedAbi {
    abi: serde_json::Value,
    /// `Some` only when the vendored ABI came from an implementation rather than the address itself.
    implementation: Option<String>,
    /// Sourcify (or a wrapped ABI) sometimes names the contract. Used as the default alias (#774).
    contract_name: Option<String>,
    /// Whether the proxy lookup reached a verdict the history check can rest on: not a proxy, or a
    /// proxy whose implementation ABI is the one vendored.
    proxy_known: bool,
}

async fn resolve_abi(
    rpc: &SetupRpc,
    chain_id: u64,
    address: &str,
    explorer: Option<&str>,
) -> Result<ResolvedAbi> {
    require_contract_code(rpc, chain_id, address).await?;
    let lookup = resolve_implementation(rpc, address).await;
    if let ProxyLookup::Implementation(implementation) = &lookup {
        let implementation = implementation.clone();
        say!("  · proxy → implementation {implementation}");
        if let Ok(resolved) = abi::resolve(chain_id, &implementation, explorer).await {
            print_abi_resolved(&resolved);
            return Ok(ResolvedAbi {
                abi: resolved.abi,
                implementation: Some(implementation),
                contract_name: resolved.contract_name,
                proxy_known: true,
            });
        }
        say!("  · implementation ABI unresolved; using the proxy's own ABI");
    }
    let resolved = abi::resolve(chain_id, address, explorer)
        .await
        .code(Code::AbiNotFound)?;
    print_abi_resolved(&resolved);
    Ok(ResolvedAbi {
        abi: resolved.abi,
        implementation: None,
        contract_name: resolved.contract_name,
        proxy_known: matches!(lookup, ProxyLookup::NotProxy),
    })
}

/// An address with no code has no ABI to find; say so before an explorer lookup sends the user off
/// for an API key. A failed read is not a verdict, so it falls through to resolution.
async fn require_contract_code(rpc: &SetupRpc, chain_id: u64, address: &str) -> Result<()> {
    let Ok(tip) = rpc.block_number().await else {
        return Ok(());
    };
    match rpc.get_code(address, tip).await {
        Ok(code) if is_empty_code(&code) => Err(no_contract_code(address, chain_id)),
        _ => Ok(()),
    }
}

fn no_contract_code(address: &str, chain_id: u64) -> anyhow::Error {
    crate::cli_error::tag(
        Code::ChainNotDetected,
        anyhow::anyhow!(
            "no contract code at {address} on chain {chain_id}; check the address and --chain. If \
             the contract self-destructed, pass --abi path/to.json to index its history anyway"
        ),
    )
}

/// The pretty lines for a resolved ABI, in the same `→`/`✓`/`·` two-space-indented prose the rest of
/// `init`/`add` use - a pure function (no I/O) so the exact wording is unit-tested without a live
/// network call (see `abi_resolved_lines` tests below). Previously this was a raw `tracing::info!`
/// that printed its own ISO timestamp and log level through the middle of the pretty output (#675);
/// the resolver name is real information worth keeping, so it moves here rather than disappearing.
fn abi_resolved_lines(resolved: &abi::Resolved) -> Vec<String> {
    let mut lines = Vec::new();
    if let Some(reason) = &resolved.fallback_reason {
        lines.push(format!("  · {reason}"));
    }
    lines.push(format!("  ✓ ABI resolved via {}", resolved.via));
    lines
}

fn print_abi_resolved(resolved: &abi::Resolved) {
    for line in abi_resolved_lines(resolved) {
        say!("{line}");
    }
}

/// What following the proxy patterns found at an address.
#[derive(Debug, PartialEq)]
enum ProxyLookup {
    NotProxy,
    Implementation(String),
    /// A slot read failed, so "not a proxy" was never established.
    Unread,
}

/// Follow the well-known proxy patterns to an implementation address, or `NotProxy` if `address` is
/// not a recognised proxy. Direct-slot proxies (EIP-1967 / EIP-1822 / legacy zeppelinos) hold the impl
/// address in a storage slot; an EIP-897 proxy exposes `implementation()` directly; a beacon proxy
/// holds a beacon whose `implementation()` we then call.
async fn resolve_implementation(rpc: &SetupRpc, address: &str) -> ProxyLookup {
    // A call to `implementation()` reverts on most contracts, so only a failed storage read leaves
    // the answer unknown.
    let mut unread = false;
    for slot in PROXY_IMPL_SLOTS {
        match rpc.get_storage_at(address, slot).await {
            Ok(word) => {
                if let Some(implementation) = impl_from_slot(&word) {
                    return ProxyLookup::Implementation(implementation);
                }
            }
            Err(_) => unread = true,
        }
    }
    // EIP-897 / Aragon AppProxyUpgradeable: unlike a beacon, the proxy itself exposes the logic
    // address through `implementation()`. stETH is this shape. We used to call this selector only
    // on a beacon found in EIP-1967 storage, so a proxy that had the standard public method but no
    // standard storage slot was needlessly treated as a bespoke, unresolvable proxy.
    if let Ok(ret) = rpc.eth_call(address, IMPLEMENTATION_SELECTOR).await {
        if let Some(implementation) = impl_from_slot(&ret) {
            return ProxyLookup::Implementation(implementation);
        }
    }
    // Beacon proxy: the implementation is one hop further - the proxy points at a beacon, and the
    // beacon answers `implementation()`. Both the stored word and the call return are 32-byte,
    // left-padded addresses, so `impl_from_slot` decodes either.
    match rpc.get_storage_at(address, PROXY_BEACON_SLOT).await {
        Ok(word) => {
            if let Some(beacon) = impl_from_slot(&word) {
                match rpc.eth_call(&beacon, IMPLEMENTATION_SELECTOR).await {
                    Ok(ret) => {
                        if let Some(implementation) = impl_from_slot(&ret) {
                            return ProxyLookup::Implementation(implementation);
                        }
                    }
                    // A beacon is there, so its silence is not a verdict.
                    Err(_) => unread = true,
                }
            }
        }
        Err(_) => unread = true,
    }
    if unread {
        ProxyLookup::Unread
    } else {
        ProxyLookup::NotProxy
    }
}

/// What a sample of the contract's real logs says about the ABI we resolved for it.
///
/// The failure this exists to catch is the quietest one nuthatch has: a proxy whose implementation
/// ABI the public resolvers don't return. Sourcify/Etherscan answer with the *proxy's* ABI, which is
/// usually two or three administrative events, so `init` succeeds, the schema looks plausible, and
/// `dev` then indexes **nothing** - no error, no warning, just empty tables. It cost us most of a day
/// on the Livepeer nest, whose `ManagerProxy` matches no standard proxy slot, and the only reason we
/// worked it out was noticing the event count looked too small.
///
/// Detecting it directly is cheap: fetch a handful of the address's actual logs and see whether the
/// ABI decodes any of them.
#[derive(Debug, PartialEq)]
enum AbiFit {
    /// At least one sampled log matches an event in the ABI. Says nothing about the other events,
    /// which is fine - it rules out the total-mismatch case, and that is the one that is silent.
    Fits,
    /// Logs exist and **none** of them match. This is the proxy signature.
    Mismatch { sampled: usize },
    /// Recent tip logs match, but historical logs near deployment do not match the current ABI.
    /// This happens when a proxy was upgraded across an event rename (#773).
    HistoricalMismatch { sampled: usize },
    /// The sample was empty, so there is nothing to conclude. A dormant contract and a wrong ABI look
    /// identical from here, and claiming otherwise would train people to ignore the warning.
    NoSample,
    /// The probe could not be run (RPC down, range refused, rate limited). Never blocks `init` -
    /// resolution is best-effort by design, like deploy-block detection above it.
    Unknown,
}

/// Sample recent logs from `address` and report whether `abi` decodes any of them.
///
/// Two probes at most. The tip window catches any active contract - which is what the people who hit
/// this are indexing - and the deployment window catches a contract that was busy once and has since
/// gone quiet. A dormant contract yields [`AbiFit::NoSample`] and no claim is made.
async fn check_abi_fits(
    rpc: &SetupRpc,
    address: &str,
    abi: &serde_json::Value,
    tip: Option<u64>,
    start_block: Option<u64>,
    log_window: u64,
) -> AbiFit {
    let Some(tip) = tip else {
        return AbiFit::Unknown;
    };

    let topic0s = abi_event_topic0s(abi);
    if topic0s.is_empty() {
        // An ABI with no events at all decodes nothing by construction - the strongest version of the
        // signal, and worth reporting without spending an RPC call on it.
        return AbiFit::Mismatch { sampled: 0 };
    }

    let windows = probe_windows(tip, start_block, log_window);

    let mut any_error = false;
    let mut tip_fit: Option<AbiFit> = None;
    let mut hist_fit: Option<AbiFit> = None;

    for (i, (from, to)) in windows.into_iter().enumerate() {
        match rpc.get_logs(address, from, to).await {
            Ok(logs) if !logs.is_empty() => {
                let sample: Vec<Option<&str>> = logs
                    .iter()
                    .map(|l| l.topics.first().map(|s| s.as_str()))
                    .collect();
                let fit = fit_from_sample(&topic0s, &sample);
                if i == 0 {
                    tip_fit = Some(fit);
                } else {
                    hist_fit = Some(fit);
                }
            }
            Ok(_) => {}
            Err(_) => any_error = true,
        }
    }

    combine_abi_fits(tip_fit, hist_fit, any_error)
}

/// Verdict from the two probe windows. Split from fetching so #773 can be tested without a chain:
/// tip matches the current ABI, history near deployment matches none of it.
fn combine_abi_fits(tip_fit: Option<AbiFit>, hist_fit: Option<AbiFit>, any_error: bool) -> AbiFit {
    match (tip_fit, hist_fit) {
        (Some(AbiFit::Mismatch { sampled }), _) => AbiFit::Mismatch { sampled },
        (Some(AbiFit::Fits), Some(AbiFit::Mismatch { sampled })) => {
            AbiFit::HistoricalMismatch { sampled }
        }
        (None, Some(AbiFit::Mismatch { sampled })) => AbiFit::Mismatch { sampled },
        (Some(AbiFit::Fits), _) | (_, Some(AbiFit::Fits)) => AbiFit::Fits,
        (None, None) if any_error => AbiFit::Unknown,
        (None, None) => AbiFit::NoSample,
        _ => AbiFit::Unknown,
    }
}

/// Block ranges to probe, tip window first. `probe` is the chain's own measured, RPC-safe
/// `eth_getLogs` span (`Chain::log_window`) - not a fixed guess. A wider guess trips a busy mainnet
/// contract straight through every default provider's result-size cap (#512: a hardcoded 1,000-block
/// probe of USDC errored on all three mainnet defaults - nodies, drpc, and onfinality), and the
/// fallback below then reports a confident verdict from an ancient, unrepresentative sample instead
/// of the `Unknown` an error is supposed to produce.
fn probe_windows(tip: u64, start_block: Option<u64>, probe: u64) -> Vec<(u64, u64)> {
    let mut windows = vec![(tip.saturating_sub(probe), tip)];
    if let Some(start) = start_block {
        if start.saturating_add(probe) < tip.saturating_sub(probe) {
            windows.push((start, start + probe));
        }
    }
    windows
}

/// The verdict itself, separated from fetching so it can be tested without a chain. `sample` is each
/// log's topic0 (`None` for an anonymous event, which has no topic0 and can never match).
fn fit_from_sample(topic0s: &[String], sample: &[Option<&str>]) -> AbiFit {
    if sample.is_empty() {
        return AbiFit::NoSample;
    }
    let hit = sample
        .iter()
        .flatten()
        // Case-insensitively: `eth_getLogs` responses are lowercase hex by convention but that is a
        // convention, not a guarantee, and a case mismatch here would fire the warning on a nest that
        // is perfectly fine.
        .any(|t| topic0s.iter().any(|k| k.eq_ignore_ascii_case(t)));
    if hit {
        return AbiFit::Fits;
    }
    // A proxy's own admin logs say nothing about the implementation ABI (USDC's first window holds
    // only its AdminChanged), so they cannot make a window a mismatch.
    let sampled = sample
        .iter()
        .flatten()
        .filter(|t| !PROXY_ADMIN_TOPICS.iter().any(|p| p.eq_ignore_ascii_case(t)))
        .count()
        + sample.iter().filter(|t| t.is_none()).count();
    if sampled == 0 {
        AbiFit::NoSample
    } else {
        AbiFit::Mismatch { sampled }
    }
}

/// topic0 of the EIP-1967 `Upgraded(address)`, `AdminChanged(address,address)` and
/// `BeaconUpgraded(address)`.
const PROXY_ADMIN_TOPICS: [&str; 3] = [
    "0xbc7cd75a20ee27fd9adebab32041f755214dbc6bffa90cc0225b39da2e5c2d3b",
    "0x7e644d79422f17c01e4894b5f4f588d331ebfa28653d42ae832dc59e38c9798f",
    "0x1cf3b03a6cf19fa2baba4df148e9dcabedea7f8a5c07840e207e5c089be95d3e",
];

/// Print the verdict from [`check_abi_fits`].
fn report_abi_fit(fit: AbiFit, alias: &str, address: &str) {
    match fit {
        AbiFit::Mismatch { sampled } => {
            let seen = if sampled == 0 {
                "the resolved ABI declares no events at all".to_string()
            } else {
                format!("none of its last {sampled} log(s) match any event in the resolved ABI")
            };
            eprintln!();
            eprintln!("  ⚠ {alias} ({address}): {seen}.");
            eprintln!("    As configured it may index no rows at all, silently.");
            eprintln!("    The usual cause is a proxy: the public ABI resolvers return the *proxy's* ABI,");
            eprintln!("    while the events are defined by the implementation behind it. nuthatch follows");
            eprintln!(
                "    the standard proxy slots automatically, so this one uses a bespoke pattern."
            );
            eprintln!("    Fix: get the implementation's ABI and re-run with");
            eprintln!(
                "      {} init {address} --abi path/to/implementation.json",
                crate::launcher::program()
            );
            eprintln!(
                "    or overwrite abis/{alias}.json and run `{}` to regenerate.",
                crate::launcher::command("schema")
            );
            eprintln!();
        }
        AbiFit::HistoricalMismatch { sampled } => {
            eprintln!();
            eprintln!(
                "  ⚠ {alias} ({address}): pre-upgrade history (sampled near deployment) emitted"
            );
            eprintln!("    {sampled} log(s) matching none of the current implementation's events.");
            eprintln!("    This contract may have been upgraded across an event rename or ABI change; if so,");
            eprintln!("    history from before the upgrade indexes no rows under the current ABI.");
            eprintln!("    Fix: add a second [[contracts]] entry at the same address with the legacy ABI, a new");
            eprintln!("    alias and an `events` allowlist of the events the current ABI lacks. There is no end");
            eprintln!(
                "    block: an event both ABIs define decodes under whichever entry comes first."
            );
            eprintln!();
        }
        _ => {}
    }
}

/// Per-address `--abi` overrides, positionally aligned with the addresses like `--alias`. An empty
/// entry means "resolve this one normally", so overriding the second of three contracts does not
/// force you to find local ABIs for the other two.
fn resolve_abi_overrides(provided: &[String], n: usize) -> Result<Vec<Option<String>>> {
    if provided.is_empty() {
        return Ok(vec![None; n]);
    }
    if provided.len() != n {
        bail!(
            "{} --abi path(s) for {n} address(es) - provide one per address (an empty entry resolves \
             that address normally) or none at all",
            provided.len()
        );
    }
    Ok(provided
        .iter()
        .map(|p| {
            let t = p.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.to_string())
            }
        })
        .collect())
}

/// `--start-block` in address order. Empty entry means probe. Same shape as `--abi`.
fn resolve_start_blocks(provided: &[String], n: usize) -> Result<Vec<Option<u64>>> {
    if provided.is_empty() {
        return Ok(vec![None; n]);
    }
    if provided.len() != n {
        bail!(
            "{} --start-block value(s) for {n} address(es) - provide one per address (an empty \
             entry still probes) or none at all",
            provided.len()
        );
    }
    provided
        .iter()
        .map(|p| {
            let t = p.trim();
            if t.is_empty() {
                Ok(None)
            } else {
                t.parse::<u64>()
                    .map(Some)
                    .with_context(|| format!("--start-block '{p}' is not a block number"))
            }
        })
        .collect()
}

async fn resolve_contract_start(
    rpc: &SetupRpc,
    address: &str,
    tip: Option<u64>,
    provided: Option<u64>,
    undetected: &mut Vec<String>,
) -> Option<u64> {
    if let Some(b) = provided {
        say!("  ✓ start block {b} (--start-block)");
        return Some(b);
    }
    let tip = tip?;
    match detect_deploy_block(rpc, address, tip).await {
        Ok(b) => {
            say!("  ✓ deployed at block {b}");
            Some(b)
        }
        Err(e) => {
            say!("  · deployment block undetected ({e:#})");
            undetected.push(address.to_string());
            None
        }
    }
}

fn print_undetected_start_blocks(undetected: &[String]) {
    if undetected.is_empty() {
        return;
    }
    say!();
    say!(
        "⚠ deployment block undetected for {} contract(s):",
        undetected.len()
    );
    for a in undetected {
        say!("    {a}");
    }
    say!("  this nest will backfill a recent window, not those contracts' history.");
    say!(
        "  re-run with --start-block <n,...> in the same order as the addresses, then `{}`.",
        crate::launcher::command("dev")
    );
}

/// Read and validate a local ABI file. Parsed as a `JsonAbi` before it is accepted so a wrong file
/// (a subgraph manifest, a contract artifact wrapping the ABI under `"abi"`) fails here with a clear
/// message rather than at decode time as an empty registry.
/// ABI JSON plus an optional `contractName` from a Hardhat/Foundry wrapper. The name is taken
/// from the wrapper *before* the ABI array is unwrapped - after that, it is gone (#774).
fn read_local_abi(path: &str) -> Result<(serde_json::Value, Option<String>)> {
    let raw =
        std::fs::read_to_string(path).with_context(|| format!("cannot read ABI file '{path}'"))?;
    let parsed: serde_json::Value =
        serde_json::from_str(&raw).with_context(|| format!("'{path}' is not valid JSON"))?;
    let name = parsed
        .get("contractName")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());
    // Solidity build artifacts (Hardhat/Foundry) wrap the ABI in an object. Accepting that shape is
    // two lines here and saves everyone a confusing failure later.
    let abi = match parsed.get("abi") {
        Some(inner) => inner.clone(),
        None => parsed,
    };
    nuthatch_decode::abi::parse(abi.clone())
        .with_context(|| format!("'{path}' does not parse as a contract ABI"))?;
    Ok((abi, name))
}

/// `0x`-prefixed topic0 of every event in an ABI. Uses the same `alloy_json_abi` selector the decode
/// registry keys on, so a match here means a match at decode time - not an approximation of one.
fn abi_event_topic0s(abi: &serde_json::Value) -> Vec<String> {
    let Ok(parsed) = nuthatch_decode::abi::parse(abi.clone()) else {
        return Vec::new();
    };
    parsed
        .events()
        .map(|e| format!("0x{}", hex::encode(e.selector())))
        .collect()
}

/// The line `init` prints after scaffolding. A 0-table nest whose ABI was entirely anonymous
/// must not look like USDC's success (#766).
fn scaffold_summary(
    nest: &str,
    contracts: usize,
    tables: usize,
    skipped_anonymous: usize,
    dir: &str,
) -> String {
    if tables == 0 && skipped_anonymous > 0 {
        format!(
            "WARN nest '{nest}' has {tables} table(s) from {contracts} contract(s) in {dir}. \
             {skipped_anonymous} anonymous event(s) were skipped: they have no topic0, and \
             nuthatch's decode is topic0-keyed. This nest cannot index that ABI. Not a successful \
             scaffold of an empty protocol - a limit. See docs/rfcs/0001-generalized-decode-and-nests.md."
        )
    } else {
        format!("✓ scaffolded nest '{nest}' ({contracts} contract(s), {tables} table(s)) in {dir}")
    }
}

fn nest_name(dir: &Path) -> String {
    dir.canonicalize()
        .ok()
        .and_then(|p| p.file_name().map(|n| n.to_string_lossy().into_owned()))
        .filter(|n| !n.is_empty() && n != ".")
        .unwrap_or_else(|| "nest".to_string())
}

/// Binary-search the deployment block: smallest block where the contract has code.
/// ~log2(tip) ≈ 25 `eth_getCode` calls. Best-effort - the caller tolerates failure.
async fn detect_deploy_block(rpc: &SetupRpc, address: &str, tip: u64) -> Result<u64> {
    if is_empty_code(&rpc.get_code(address, tip).await?) {
        bail!("no code at tip");
    }
    let (mut lo, mut hi) = (0u64, tip);
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if is_empty_code(&rpc.get_code(address, mid).await?) {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    Ok(lo)
}

/// A proxy cannot have emitted events decoded by its *current* implementation before that
/// implementation was deployed. This is not a proof that its event surface changed, but it is a
/// cheap, concrete warning that the automatically vendored ABI cannot describe all declared history.
fn proxy_history_may_be_missing(proxy_start: u64, implementation_start: u64) -> bool {
    proxy_start < implementation_start
}

/// Warn about the current-implementation trap from #773. Resolving the current ABI correctly is not
/// enough when the nest starts before that implementation existed: the old event names are absent
/// from the registry, so their logs would be skipped while the cursor appears healthy.
/// `Some` warning or `Some(None)` once checked; `None` when a block it needs could not be read.
async fn report_proxy_history_gap(
    rpc: &SetupRpc,
    implementation: Option<&str>,
    proxy_start: Option<u64>,
    tip: Option<u64>,
    alias: &str,
) -> Option<Option<String>> {
    let Some(implementation) = implementation else {
        return Some(None);
    };
    let (Some(proxy_start), Some(tip)) = (proxy_start, tip) else {
        return None;
    };
    let Ok(implementation_start) = detect_deploy_block(rpc, implementation, tip).await else {
        return None;
    };
    if !proxy_history_may_be_missing(proxy_start, implementation_start) {
        return Some(None);
    }
    let warning = format!(
        "the proxy starts at block {proxy_start}, but its current implementation was deployed at \
         block {implementation_start}"
    );
    eprintln!();
    eprintln!("  ⚠ {alias}: {warning}.");
    eprintln!(
        "    Events before block {implementation_start} may use earlier implementation ABIs and \
         will not be decoded by this scaffold."
    );
    eprintln!(
        "    Before trusting historical totals, add the earlier ABI as a second contract entry at the \
         same address, with an `events` allowlist of the events the current ABI lacks."
    );
    eprintln!();
    Some(Some(warning))
}

fn is_empty_code(code: &str) -> bool {
    code.trim_start_matches("0x").is_empty()
}

/// Detect which registered chain a contract lives on by probing `eth_getCode` on each chain's
/// default endpoints in parallel. We probe the *first* address (a nest's contracts are expected to
/// share a chain - one cursor, one chain, per the non-negotiables) and pick, in registry order, the
/// first chain with bytecode there. Best-effort per chain: an unreachable endpoint reads as "not
/// here", never a hard failure, so one flaky RPC can't veto detection.
async fn detect_chain(addresses: &[String]) -> Result<&'static chains::Chain> {
    let probe = normalise_address(&addresses[0])?;
    say!("→ no --chain given; probing known chains for {probe}…");

    let candidates = chains::all()
        .iter()
        .map(|chain| {
            (
                *chain,
                chain.rpc_urls.iter().map(|s| s.to_string()).collect(),
            )
        })
        .collect();
    let probed = probe_chains(&probe, candidates, CHAIN_PROBE_TIMEOUT).await;
    let found: Vec<&'static chains::Chain> = probed
        .iter()
        .filter_map(|(c, f)| (*f == Some(true)).then_some(*c))
        .collect();
    let unreachable: Vec<&str> = probed
        .iter()
        .take_while(|(c, _)| found.first().map(|f| f.name) != Some(c.name))
        .filter(|(_, f)| f.is_none())
        .map(|(c, _)| c.name)
        .collect();
    if !unreachable.is_empty() {
        say!(
            "  ⚠ no answer from {} within {}s; pass --chain if the contract lives there",
            unreachable.join(", "),
            CHAIN_PROBE_TIMEOUT.as_secs()
        );
    }

    match found.as_slice() {
        [] => Err(found_nowhere(&probe, &probed)),
        [only] => {
            say!("  ✓ found on {}", only.name);
            Ok(only)
        }
        [first, rest @ ..] => {
            let others: Vec<&str> = rest.iter().map(|c| c.name).collect();
            say!(
                "  ✓ found on {} (also deployed on {} - pass --chain to pick another)",
                first.name,
                others.join(", ")
            );
            Ok(first)
        }
    }
}

fn found_nowhere(probe: &str, probed: &[(&'static chains::Chain, Option<bool>)]) -> anyhow::Error {
    let names: Vec<&str> = probed.iter().map(|(c, _)| c.name).collect();
    crate::cli_error::tag(
        Code::ChainNotDetected,
        anyhow::anyhow!(
            "couldn't find bytecode for {probe} on any known chain ({}).\n\
             Pass --chain explicitly, or --rpc <url> for a custom endpoint. If the address is \
             mistyped, or is not a contract, no chain will have code there.",
            names.join(", ")
        ),
    )
}

/// Per request while probing. A public endpoint that never answers (tenderly from a Docker network,
/// 2026-10-05) otherwise holds `init` for the client's 20 s before failover reaches the next one.
const CHAIN_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// The pool `init` and `add` read through. Each request gets [`CHAIN_PROBE_TIMEOUT`] before the next
/// endpoint is asked. A read that fails that way is asked again with the client's 20 s, and once every
/// endpoint has missed the short deadline, so is each later one.
///
/// An endpoint can answer `eth_chainId` and then hold one read in ten for ever, whatever the method
/// (rpc.mevblocker.io, 2026-12-22), and `init` makes about thirty.
struct SetupRpc {
    patient: RpcClient,
    /// `None` when fewer than two endpoints are known to answer: there is nothing to fail over to.
    quick: Option<RpcClient>,
    slow: std::sync::atomic::AtomicBool,
}

impl SetupRpc {
    fn new(patient: RpcClient) -> Self {
        let answered: Vec<String> = patient
            .urls
            .iter()
            .zip(patient.chain_id_answered())
            .filter(|(_, answered)| *answered)
            .map(|(url, _)| url.clone())
            .collect();
        let quick = (answered.len() > 1)
            .then(|| RpcClient::with_timeout(answered, CHAIN_PROBE_TIMEOUT).ok())
            .flatten();
        SetupRpc {
            patient,
            quick,
            slow: Default::default(),
        }
    }

    async fn ask<T>(&self, read: impl AsyncFn(&RpcClient) -> Result<T>) -> Result<T> {
        use std::sync::atomic::Ordering::Relaxed;
        if let Some(quick) = self.quick.as_ref().filter(|_| !self.slow.load(Relaxed)) {
            let started = std::time::Instant::now();
            let answer = read(quick).await;
            let took = started.elapsed();
            // A prompt error is the pool's answer (a revert, a refusal), not a deadline cut short.
            if answer.is_ok() || took < CHAIN_PROBE_TIMEOUT {
                return answer;
            }
            // One endpoint hanging beside one that reverts is not a slow pool.
            if took >= CHAIN_PROBE_TIMEOUT * quick.urls.len() as u32 {
                self.slow.store(true, Relaxed);
            }
        }
        read(&self.patient).await
    }

    async fn block_number(&self) -> Result<u64> {
        self.ask(async |rpc| rpc.block_number().await).await
    }

    async fn get_code(&self, address: &str, block: u64) -> Result<String> {
        self.ask(async |rpc| rpc.get_code(address, block).await)
            .await
    }

    async fn get_storage_at(&self, address: &str, slot: &str) -> Result<String> {
        self.ask(async |rpc| rpc.get_storage_at(address, slot).await)
            .await
    }

    async fn eth_call(&self, to: &str, data: &str) -> Result<String> {
        self.ask(async |rpc| rpc.eth_call(to, data).await).await
    }

    async fn get_logs(&self, address: &str, from: u64, to: u64) -> Result<Vec<crate::rpc::Log>> {
        self.ask(async |rpc| rpc.get_logs(&[address.to_string()], &[], from, to).await)
            .await
    }
}

/// Whether each candidate has bytecode at `probe`, in candidate order: `None` when no endpoint of
/// that chain answered.
async fn probe_chains(
    probe: &str,
    candidates: Vec<(&'static chains::Chain, Vec<String>)>,
    timeout: std::time::Duration,
) -> Vec<(&'static chains::Chain, Option<bool>)> {
    let probes = candidates.into_iter().map(|(chain, urls)| async move {
        let found = async {
            let rpc = RpcClient::with_timeout(urls, timeout).ok()?;
            let tip = rpc.block_number().await.ok()?;
            let code = rpc.get_code(probe, tip).await.ok()?;
            Some(!is_empty_code(&code))
        }
        .await;
        (chain, found)
    });
    futures::future::join_all(probes).await
}

/// Detect a known chain through the endpoint(s) the operator supplied, without probing public
/// defaults. `--rpc` is commonly supplied precisely to keep a run inside a paid, audited pool.
async fn detect_chain_on_rpc(
    addresses: &[String],
    rpc_urls: &[String],
) -> Result<chains::ResolvedChain> {
    let probe = normalise_address(&addresses[0])?;
    say!("→ no --chain given; checking {probe} through the supplied RPC endpoint(s)…");
    let rpc = RpcClient::new(rpc_urls.to_vec())?;
    let chain_id = rpc
        .chain_id()
        .await
        .context("could not read chain id from --rpc")
        .code(Code::RpcRefused)?;
    let chain = chains::all()
        .iter()
        .find(|chain| chain.chain_id == chain_id)
        .copied()
        .with_context(|| {
            format!(
                "--rpc reports unregistered chain id {chain_id}; pass --chain <name> to name it"
            )
        })
        .code(Code::ChainNotDetected)?;
    let tip = rpc
        .block_number()
        .await
        .context("could not read tip from --rpc")
        .code(Code::RpcRefused)?;
    let code = rpc
        .get_code(&probe, tip)
        .await
        .context("could not read contract bytecode from --rpc")
        .code(Code::RpcRefused)?;
    if is_empty_code(&code) {
        return Err(crate::cli_error::tag(
            Code::ChainNotDetected,
            anyhow::anyhow!(
                "no bytecode for {probe} on {} via the supplied RPC endpoint(s); the address may \
                 be mistyped, or the contract self-destructed (then pass --chain and --abi \
                 path/to.json)",
                chain.name
            ),
        ));
    }
    say!("  ✓ found on {}", chain.name);
    Ok(chains::ResolvedChain {
        name: chain.name.to_string(),
        chain_id: chain.chain_id,
        rpc_urls: rpc_urls.to_vec(),
        finality: chain.finality,
        log_window: chain.log_window,
    })
}

#[cfg(test)]
pub(crate) fn scaffold_ai_surface(
    dir: &Path,
    chain: &str,
    contracts: &[Contract],
    schema: &[crate::registry::TableSchema],
) -> Result<()> {
    scaffold_ai_surface_with(dir, chain, contracts, schema, AgentDocs::Rewrite)
}

fn scaffold_ai_surface_with(
    dir: &Path,
    chain: &str,
    contracts: &[Contract],
    schema: &[crate::registry::TableSchema],
    docs: AgentDocs,
) -> Result<()> {
    let write = |path: &Path, bytes: String| {
        if docs == AgentDocs::KeepExisting && path.exists() {
            return Ok(false);
        }
        write_if_changed(path, bytes)
    };
    let contracts: Vec<_> = contracts
        .iter()
        .map(|c| (c.alias.as_str(), c.address.as_str()))
        .collect();
    write(
        &dir.join("llms.txt"),
        nuthatch_scaffold::llms_txt(chain, &contracts, schema),
    )
    .context("failed to write llms.txt")?;
    let skill_dir = dir.join(".claude/skills/nuthatch");
    std::fs::create_dir_all(&skill_dir).context("failed to create skill dir")?;
    write(
        &skill_dir.join("SKILL.md"),
        nuthatch_scaffold::skill_md(chain, &contracts, schema),
    )
    .context("failed to write SKILL.md")?;
    // A nest scaffolded before AGENTS.md existed has none, and creating one would move its NID.
    if docs == AgentDocs::KeepExisting {
        return Ok(());
    }
    let agents = dir.join(nuthatch_scaffold::AGENTS_MD);
    let authored = std::fs::read(&agents)
        .is_ok_and(|b| !b.starts_with(nuthatch_scaffold::AGENTS_MD_MARK.as_bytes()));
    if !authored {
        write(
            &agents,
            nuthatch_scaffold::agents_md(chain, &contracts, schema),
        )
        .context("failed to write AGENTS.md")?;
    }
    Ok(())
}

/// What `init` prints as the next command. A backfill longer than a thousand windows (#1607) is
/// offered as the last 300 blocks (`TRY_OUT_BACKFILL`, whatever the chain's window), which a bundled public endpoint can serve, and told that
/// the whole span is a job for the operator's own RPC. A short history is offered plain
/// `nuthatch dev`. A start or tip that was not read is offered the same bounded command, since the
/// span is unknown and plain `dev` could be a full-history backfill on a public endpoint (#3128).
struct NextStep {
    command: String,
    note: Option<String>,
}

/// #3248: `NUTHATCH_RPC` exists to keep a keyed URL out of argv, and `nuthatch.toml` is not
/// gitignored, so a URL that came from the environment is never persisted. `dev` and `start` read the
/// variable at run time. Returns the URLs to write to the nest's `rpc_urls`: the chain defaults when
/// every supplied URL came from the environment, and a loud warning for a keyed `--rpc` URL.
fn persistable_rpcs(supplied: &[String], defaults: &[String]) -> Vec<String> {
    persistable_rpcs_with(
        std::env::var("NUTHATCH_RPC").ok().as_deref(),
        supplied,
        defaults,
    )
}

fn persistable_rpcs_with(
    env: Option<&str>,
    supplied: &[String],
    defaults: &[String],
) -> Vec<String> {
    let (from_env, from_flag): (Vec<&String>, Vec<&String>) =
        supplied.iter().partition(|u| env == Some(u.as_str()));
    if !from_env.is_empty() {
        say!(
            "note:  the NUTHATCH_RPC URL was left in the environment, not written to nuthatch.toml; set NUTHATCH_RPC again for `{}`",
            crate::launcher::command("dev")
        );
    }
    for u in &from_flag {
        if crate::blob::url_carries_credential(u) {
            say!(
                "warn:  --rpc URL {} looks like it carries a credential and is written to nuthatch.toml, which is not gitignored. Keep it out of git, or use NUTHATCH_RPC instead",
                crate::rpc::redact_url(u)
            );
        }
    }
    if from_flag.is_empty() {
        return if from_env.is_empty() {
            defaults.to_vec()
        } else {
            Vec::new()
        };
    }
    crate::rpc::select_rpcs(
        &from_flag.into_iter().cloned().collect::<Vec<_>>(),
        defaults.iter().cloned(),
    )
}

fn next_step(dir: &str, start: Option<u64>, tip: Option<u64>, window: u64) -> NextStep {
    next_step_as(crate::launcher::program(), dir, start, tip, window)
}

/// [`next_step`] with the program name given, so a test can pin either launcher.
fn next_step_as(
    program: &str,
    dir: &str,
    start: Option<u64>,
    tip: Option<u64>,
    window: u64,
) -> NextStep {
    let dev = format!("{program} dev{} --detach --wait-rows", dir_hint(dir));
    let recent = crate::indexer::TRY_OUT_BACKFILL;
    let bounded = format!("{dev} --backfill {recent}");
    let Some((start, tip)) = start.zip(tip) else {
        // Start or tip unread: the span is unknown, and plain `dev` could be a full-history backfill.
        return NextStep {
            command: bounded,
            note: Some(format!(
                "(the last {recent} blocks, on the bundled public RPCs. The history length could not \
                 be read; a full backfill needs your own RPC: {dev} --rpc=<url>, or rpc_urls in \
                 nuthatch.toml)"
            )),
        };
    };
    let Some(span) = crate::indexer::long_backfill(start, tip, window) else {
        return NextStep {
            command: dev,
            note: None,
        };
    };
    NextStep {
        command: bounded,
        note: Some(format!(
            "(the last {recent} blocks, on the bundled public RPCs. A full backfill of {span} \
             blocks from deployment needs your own RPC: {dev} --rpc=<url>, or rpc_urls in \
             nuthatch.toml)"
        )),
    }
}

fn print_next(step: &NextStep) {
    say!("next:  {}", step.command);
    if let Some(note) = &step.note {
        say!("       {note}");
    }
    if let Some(eta) = eta_line(step) {
        say!("       {eta}");
    }
}

/// The ETA under `next:`, only for a command that waits for the first row. Measured: `dev
/// --wait-rows --backfill 300` returned in about 0.8 s on the bundled public RPCs (README, "How long
/// it takes"); the 300 s bound is `--wait-rows`'s own.
fn eta_line(step: &NextStep) -> Option<&'static str> {
    step.command.contains("--wait-rows").then_some(
        "(eta: seconds to a minute on a healthy RPC; if the first row has not landed after 300s, `--wait-rows` exits 11 and the nest keeps running)",
    )
}

/// The next step for a nest already on disk (`schema`, `init --from`, `--from-subgraph`), which has
/// no RPC client in hand: read its earliest start block and the chain tip. A tip that cannot be read
/// within ten seconds gets the bounded command, as in `init`.
async fn next_step_for(dir_arg: &str, dir: &Path, rpc: &[String]) -> Result<NextStep> {
    let config = Config::load(dir)?;
    let urls = crate::rpc::select_rpcs(rpc, config.nest.rpc_urls.iter().cloned());
    let tip = match RpcClient::new(urls) {
        Ok(client) => {
            tokio::time::timeout(std::time::Duration::from_secs(10), client.block_number())
                .await
                .ok()
                .and_then(|r| r.ok())
        }
        Err(_) => None,
    };
    Ok(next_step_for_config(dir_arg, &config, tip))
}

fn next_step_for_config(dir_arg: &str, config: &Config, tip: Option<u64>) -> NextStep {
    let chain = chains::from_config(&config.nest.chain, config.nest.chain_id);
    let start = config.contracts.iter().filter_map(|c| c.start_block).min();
    next_step(dir_arg, start, tip, chain.log_window)
}

fn dir_hint(dir: &str) -> String {
    if dir == "." {
        String::new()
    } else {
        format!(" --dir {dir}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `target_dir` runs on an unresolved `--dir` too (the head count reads it), and must agree with
    /// what `resolve_dir` then picks.
    #[test]
    fn target_dir_resolves_an_unset_dir_as_init_does() {
        let parse = |a: &[&str]| match <crate::cli::Cli as clap::Parser>::parse_from(a).command {
            crate::cli::Command::Init(i) => i,
            _ => unreachable!(),
        };
        let from = parse(&[
            "nuthatch",
            "init",
            "--from",
            "https://github.com/o/mynest.git",
        ]);
        assert_eq!(target_dir(&from), PathBuf::from("mynest"));
        let mut a = parse(&[
            "nuthatch",
            "init",
            "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
        ]);
        let before = target_dir(&a);
        resolve_dir(&mut a, Path::new("."));
        assert_eq!(target_dir(&a), before);
    }

    #[test]
    fn only_json_walks_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a"), "x").unwrap();
        assert!(Files::when(false, dir.path()).is_none());
        assert_eq!(Files::when(true, dir.path()).unwrap().0.len(), 1);
    }

    /// The tables come from the config and ABIs, so a nest with no schema.json (a published one,
    /// through `init --from`) still lists them, and an ABI that cannot be read is an error, not "no
    /// tables".
    #[test]
    fn the_report_lists_tables_from_the_config_and_refuses_a_broken_abi() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("abis")).unwrap();
        std::fs::write(dir.path().join("abis/pool.json"), POOL_ABI).unwrap();
        std::fs::write(
            dir.path().join("nuthatch.toml"),
            "[nest]\nname = \"t\"\nchain = \"mainnet\"\nchain_id = 1\nrpc_urls = []\n\n\
             [[contracts]]\nalias = \"pool\"\naddress = \"0x00000000000000000000000000000000000000aa\"\n\
             abi = \"abis/pool.json\"\n",
        )
        .unwrap();
        let before = Files::under(dir.path());
        let done = Scaffolded::default();
        let v = done.report(dir.path(), &before).unwrap();
        assert_eq!(v["tables"], serde_json::json!(["pool__transfer"]), "{v}");
        assert!(!dir.path().join("schema.json").exists());
        std::fs::write(dir.path().join("abis/pool.json"), "{not json").unwrap();
        assert!(done.report(dir.path(), &before).is_err());
    }

    /// A link in a nest directory is refused, not copied as the file it points at (#2692).
    #[cfg(unix)]
    #[test]
    fn copying_a_nest_refuses_a_symbolic_link_rather_than_dereferencing_it() {
        let tmp = tempfile::tempdir().unwrap();
        let secret = tmp.path().join("outside.txt");
        std::fs::write(&secret, b"not part of the nest").unwrap();
        let src = tmp.path().join("nest");
        std::fs::create_dir(&src).unwrap();
        std::os::unix::fs::symlink(&secret, src.join("nuthatch.toml")).unwrap();

        let err = copy_dir(&src, &tmp.path().join("copy")).unwrap_err();
        assert!(format!("{err:#}").contains("symbolic link"), "{err:#}");
    }

    fn files_under(root: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
        crate::blob::collect_files(root, None)
            .unwrap()
            .into_iter()
            .map(|p| {
                let rel = p.strip_prefix(root).unwrap().to_string_lossy().into_owned();
                (rel, std::fs::read(&p).unwrap())
            })
            .collect()
    }

    /// RFC-0066 S0. The goldens are what `nuthatch init` wrote on 2026-10-18 before its file contents
    /// moved to `nuthatch-scaffold`: one with block timestamps, one with two contracts (a proxy, and a
    /// local ABI) without. A tab calls `files`; the node writes the config and ABIs from it and the
    /// rest through `write_nest_artifacts`. Both must give the golden, byte for byte.
    #[test]
    fn the_scaffold_writes_what_init_wrote() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/scaffold");
        for name in ["pair", "two"] {
            let golden = root.join(name);
            let want = files_under(&golden);
            let config = Config::load(&golden).unwrap();
            let nest = nuthatch_scaffold::Nest {
                name: config.nest.name.clone(),
                chain: config.nest.chain.clone(),
                chain_id: config.nest.chain_id,
                rpc_urls: config.nest.rpc_urls.clone(),
                block_timestamps: config.nest.block_timestamps
                    == crate::config::TimestampPolicy::Eager,
                null_timestamps: config.nest.block_timestamps.null(),
                contracts: config
                    .contracts
                    .iter()
                    .map(|c| nuthatch_scaffold::Contract {
                        alias: c.alias.clone(),
                        address: c.address.clone(),
                        start_block: c.start_block,
                        abi: serde_json::from_slice(&want[&c.abi]).unwrap(),
                    })
                    .collect(),
            };
            let files = nuthatch_scaffold::files(&nest).unwrap();
            assert_eq!(
                files.keys().collect::<Vec<_>>(),
                want.keys().collect::<Vec<_>>(),
                "{name}"
            );
            for (path, bytes) in &want {
                assert!(
                    files[path] == *bytes,
                    "{name}: the scaffold's {path} differs"
                );
            }

            let dir = tempfile::tempdir().unwrap();
            std::fs::create_dir_all(dir.path().join("abis")).unwrap();
            for (path, bytes) in &files {
                if path == crate::config::CONFIG_FILE || path.starts_with("abis/") {
                    std::fs::write(dir.path().join(path), bytes).unwrap();
                }
            }
            let config = Config::load(dir.path()).unwrap();
            write_nest_artifacts(dir.path(), &config.nest.chain, &config, AgentDocs::Rewrite)
                .unwrap();
            let got = files_under(dir.path());
            assert_eq!(
                got.keys().collect::<Vec<_>>(),
                want.keys().collect::<Vec<_>>()
            );
            for (path, bytes) in &want {
                assert!(got[path] == *bytes, "{name}: the node's {path} differs");
            }

            // The scaffold serialises its own config; the node's `Config` must agree with it.
            let resaved = tempfile::tempdir().unwrap();
            config.save(resaved.path()).unwrap();
            assert_eq!(
                std::fs::read(resaved.path().join(crate::config::CONFIG_FILE)).unwrap(),
                want[crate::config::CONFIG_FILE],
                "{name}: Config saves a different nuthatch.toml than the scaffold writes"
            );
        }
    }

    /// #2981: a nest gets an `AGENTS.md` naming its tables, and a repository's own one is kept.
    #[test]
    fn the_nest_agents_md_is_written_and_an_authored_one_is_left_alone() {
        let contracts: Vec<Contract> = vec![serde_json::from_value(serde_json::json!({
            "alias": "usdc", "address": "0xa0b8", "abi": "abis/usdc.json"
        }))
        .unwrap()];
        let schema: Vec<crate::registry::TableSchema> = vec![serde_json::from_value(
            serde_json::json!({"table": "usdc__transfer", "alias": "usdc", "event": "Transfer", "columns": []}),
        )
        .unwrap()];

        let dir = tempfile::tempdir().unwrap();
        let agents = dir.path().join("AGENTS.md");
        scaffold_ai_surface(dir.path(), "mainnet", &contracts, &schema).unwrap();
        let ours = std::fs::read_to_string(&agents).unwrap();
        assert!(ours.contains("- `usdc__transfer`"), "{ours}");
        assert!(ours.contains("FROM usdc__transfer\" --json"), "{ours}");
        assert!(ours.contains("/ready"), "{ours}");

        std::fs::write(&agents, format!("{ours}stale\n")).unwrap();
        scaffold_ai_surface(dir.path(), "mainnet", &contracts, &schema).unwrap();
        assert_eq!(std::fs::read_to_string(&agents).unwrap(), ours);

        std::fs::write(&agents, "# My repository's agent rules\n").unwrap();
        scaffold_ai_surface(dir.path(), "mainnet", &contracts, &schema).unwrap();
        assert_eq!(
            std::fs::read_to_string(&agents).unwrap(),
            "# My repository's agent rules\n"
        );
    }

    /// #1662: the scaffolded skill's example names a table the nest has, and it does not steer an
    /// agent away from `/sql` for live data, which reads hot and sealed rows together.
    #[test]
    fn the_scaffolded_skill_names_a_real_table_and_does_not_call_sql_finalized_only() {
        let dir = tempfile::tempdir().unwrap();
        let contracts: Vec<Contract> = vec![serde_json::from_value(serde_json::json!({
            "alias": "usdc", "address": "0xa0b8", "abi": "abis/usdc.json"
        }))
        .unwrap()];
        let schema: Vec<crate::registry::TableSchema> = vec![serde_json::from_value(
            serde_json::json!({"table": "usdc__transfer", "alias": "usdc", "event": "Transfer", "columns": []}),
        )
        .unwrap()];
        scaffold_ai_surface(dir.path(), "mainnet", &contracts, &schema).unwrap();
        let skill =
            std::fs::read_to_string(dir.path().join(".claude/skills/nuthatch/SKILL.md")).unwrap();
        assert!(skill.contains("FROM usdc__transfer"), "{skill}");
        assert!(!skill.contains("finalized data only"), "{skill}");
    }

    /// Pure mirror of the deployment binary search, for algorithm confidence without RPC.
    fn find_deploy_block(tip: u64, deployed_from: u64) -> Option<u64> {
        let is_deployed = |b: u64| b >= deployed_from;
        if !is_deployed(tip) {
            return None;
        }
        let (mut lo, mut hi) = (0u64, tip);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if is_deployed(mid) {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        Some(lo)
    }

    #[test]
    fn deploy_block_binary_search() {
        assert_eq!(find_deploy_block(1000, 137), Some(137));
        assert_eq!(find_deploy_block(1000, 0), Some(0));
        assert_eq!(find_deploy_block(1000, 1000), Some(1000));
        assert_eq!(find_deploy_block(100, 500), None); // not deployed by tip
    }

    #[test]
    fn slugify_and_pick_alias_prefer_the_contract_name() {
        // Deleting slugify (always None) makes DelegationManager fall through to c0.
        assert_eq!(
            slugify_alias("DelegationManager").as_deref(),
            Some("delegation_manager")
        );
        assert_eq!(slugify_alias("Vat").as_deref(), Some("vat"));
        assert_eq!(slugify_alias("L2GNS").as_deref(), Some("l2gns"));
        assert_eq!(slugify_alias("").as_deref(), None);
        assert_eq!(slugify_alias("123").as_deref(), None); // would not pass is_valid_alias

        let empty = std::collections::HashSet::new();
        let none: &[String] = &[];
        assert_eq!(
            pick_alias(None, Some("DelegationManager"), &empty, none).unwrap(),
            "delegation_manager"
        );
        assert_eq!(pick_alias(None, Some("Vat"), &empty, none).unwrap(), "vat");
        assert_eq!(
            pick_alias(None, None, &empty, none).unwrap(),
            "c0",
            "a nameless ABI still gets cN"
        );
        assert_eq!(
            pick_alias(Some("gns"), Some("DelegationManager"), &empty, none).unwrap(),
            "gns",
            "--alias still wins"
        );
        assert!(pick_alias(Some("WETH"), None, &empty, none).is_err());
        assert!(pick_alias(Some("1bad"), None, &empty, none).is_err());

        let used: std::collections::HashSet<&str> = ["delegation_manager"].into_iter().collect();
        assert_eq!(
            pick_alias(None, Some("DelegationManager"), &used, none).unwrap(),
            "delegation_manager_2",
            "a collision is uniqued, not overwritten"
        );

        let used_c: std::collections::HashSet<&str> = ["c0", "c1"].into_iter().collect();
        assert_eq!(pick_alias(None, None, &used_c, none).unwrap(), "c2");
        let mixed: std::collections::HashSet<&str> = ["usdc", "c1"].into_iter().collect();
        assert_eq!(
            pick_alias(None, None, &mixed, none).unwrap(),
            "c0",
            "cN is the next free slot, not nest.len()"
        );
        assert!(pick_alias(Some("c0"), None, &used_c, none).is_err());
    }

    #[test]
    fn scaffold_summary_does_not_tick_an_anonymous_only_abi() {
        let warn = scaffold_summary("vat", 1, 0, 1, "/tmp/vat");
        assert!(
            warn.starts_with("WARN"),
            "0 tables + skipped anonymous must not look like a successful scaffold: {warn}"
        );
        assert!(
            warn.contains("anonymous") && warn.contains("topic0"),
            "the warning must name the limit, got: {warn}"
        );
        assert!(
            !warn.contains('✓'),
            "a checkmark on 0 tables is the bug: {warn}"
        );

        let ok = scaffold_summary("usdc", 1, 2, 0, "/tmp/usdc");
        assert!(
            ok.starts_with('✓') && ok.contains("2 table(s)"),
            "a Transfer ABI still prints the ordinary success line: {ok}"
        );
        assert!(!ok.contains("WARN"), "{ok}");
    }

    #[test]
    fn rename_alias_rekeys_authored_prose_and_moves_the_abi() {
        let dir = tempfile::tempdir().unwrap();
        let abis = dir.path().join("abis");
        std::fs::create_dir_all(&abis).unwrap();
        const TRANSFER: &str = r#"[{"type":"event","name":"Transfer","inputs":[
            {"name":"from","type":"address","indexed":true},
            {"name":"to","type":"address","indexed":true},
            {"name":"value","type":"uint256","indexed":false}],"anonymous":false}]"#;
        std::fs::write(abis.join("c0.json"), TRANSFER).unwrap();
        std::fs::write(
            dir.path().join("nuthatch.toml"),
            r#"
                [nest]
                name = "t"
                chain = "mainnet"
                chain_id = 1
                rpc_urls = ["http://127.0.0.1:1"]
                schema_version = 1
                block_timestamps = true

                [[contracts]]
                alias = "c0"
                address = "0x0000000000000000000000000000000000000001"
                abi = "abis/c0.json"
            "#,
        )
        .unwrap();
        let mut sem = crate::semantic::Semantic::default();
        let mut ts = crate::semantic::TableSemantic {
            description: "every transfer through the token".into(),
            ..Default::default()
        };
        ts.columns
            .insert("from".into(), "the sender, authored".into());
        sem.tables.insert("c0__transfer".into(), ts);
        crate::semantic::save(dir.path(), &sem).unwrap();

        rename_alias(dir.path(), "c0", "gns").unwrap();

        let cfg = Config::load(dir.path()).unwrap();
        assert_eq!(cfg.contracts[0].alias, "gns");
        assert_eq!(cfg.contracts[0].abi, "abis/gns.json");
        assert!(dir.path().join("abis/gns.json").exists());
        assert!(!dir.path().join("abis/c0.json").exists());

        let after = crate::semantic::load(dir.path()).unwrap().unwrap();
        assert!(
            after.tables.contains_key("gns__transfer"),
            "re-key must land the table under the new alias: {:?}",
            after.tables.keys().collect::<Vec<_>>()
        );
        assert_eq!(
            after.tables["gns__transfer"].description, "every transfer through the token",
            "authored prose must survive; deleting rekey_alias fails this"
        );
        assert_eq!(
            after.tables["gns__transfer"].columns["from"],
            "the sender, authored"
        );
        assert!(
            !after.tables.contains_key("c0__transfer"),
            "the old key must be gone"
        );
    }

    /// #2688: the ABI was moved before the config was saved, so a failed save left the old config
    /// naming an ABI that was gone.
    #[test]
    fn a_failed_rename_alias_leaves_the_abi_where_the_config_says() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let abis = dir.path().join("abis");
        std::fs::create_dir_all(&abis).unwrap();
        std::fs::write(abis.join("c0.json"), "[]").unwrap();
        let config = dir.path().join("nuthatch.toml");
        std::fs::write(
            &config,
            "[nest]\nname = \"t\"\nchain = \"mainnet\"\nchain_id = 1\nrpc_urls = []\n\
             [[contracts]]\nalias = \"c0\"\n\
             address = \"0x0000000000000000000000000000000000000001\"\nabi = \"abis/c0.json\"\n",
        )
        .unwrap();
        // The nest directory and its config refuse writes; `abis/` does not.
        let mode =
            |p: &Path, m: u32| std::fs::set_permissions(p, std::fs::Permissions::from_mode(m));
        mode(&config, 0o444).unwrap();
        mode(dir.path(), 0o555).unwrap();
        let result = rename_alias(dir.path(), "c0", "gns");
        mode(dir.path(), 0o755).unwrap();
        mode(&config, 0o644).unwrap();

        assert!(result.is_err(), "premise: the save must fail");
        assert_eq!(
            Config::load(dir.path()).unwrap().contracts[0].abi,
            "abis/c0.json"
        );
        assert!(
            abis.join("c0.json").exists(),
            "the ABI the config names is gone"
        );
        assert!(!abis.join("gns.json").exists());
    }

    /// #2685: `add` grew an indexed nest and promised a backfill, and `dev` then refused the store.
    /// #3248: a URL that came from `NUTHATCH_RPC` is never written to `nuthatch.toml`, whatever it looks like.
    #[test]
    fn an_env_sourced_rpc_url_is_not_persisted() {
        let keyed = "https://example.invalid/v2/FAKEKEY123456".to_string();
        let defaults = vec!["https://public.example".to_string()];
        let out = persistable_rpcs_with(Some(&keyed), std::slice::from_ref(&keyed), &defaults);
        assert!(out.is_empty(), "{out:?}");
        assert!(!format!("{out:?}").contains("FAKEKEY"));
    }

    /// An explicit flag URL is still written; no URL at all keeps the chain defaults.
    #[test]
    fn flag_and_default_rpc_urls_are_persisted() {
        let flag = "https://rpc.example".to_string();
        let defaults = vec!["https://public.example".to_string()];
        assert_eq!(
            persistable_rpcs_with(
                Some("https://other.example"),
                std::slice::from_ref(&flag),
                &defaults
            ),
            vec![flag]
        );
        assert_eq!(persistable_rpcs_with(None, &[], &defaults), defaults);
    }

    #[tokio::test]
    async fn add_refuses_a_nest_that_has_indexed_and_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let raw = "[nest]\nname = \"t\"\nchain = \"mainnet\"\nchain_id = 1\nrpc_urls = []\n";
        std::fs::write(dir.path().join("nuthatch.toml"), raw).unwrap();
        let store = crate::store::Store::open(&dir.path().join(crate::config::DB_FILE)).unwrap();
        store.set_meta(crate::store::REGISTRY_KEY, "ab").unwrap();
        drop(store);

        let err = add(AddArgs {
            explorer: None,
            addresses: vec!["0x0000000000000000000000000000000000000002".into()],
            alias: Vec::new(),
            abi: Vec::new(),
            start_block: Vec::new(),
            dir: dir.path().display().to_string(),
            rpc: vec!["http://127.0.0.1:1".into()],
            json: false,
        })
        .await
        .unwrap_err();

        let msg = format!("{err:#}");
        assert!(msg.contains("already indexed"), "{msg}");
        assert!(
            msg.contains("nuthatch init 0x0000000000000000000000000000000000000002"),
            "{msg}"
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("nuthatch.toml")).unwrap(),
            raw
        );
        assert!(!dir.path().join("abis").exists());
    }

    /// A clone under `core.autocrlf=true` reports the publisher's NID (#2199).
    #[test]
    fn a_crlf_checkout_keeps_a_scaffolded_nests_nid() {
        let git = |dir: &Path, args: &[&str]| {
            let ok = std::process::Command::new("git")
                .current_dir(dir)
                .args(["-c", "user.name=t", "-c", "user.email=t@t"])
                .args(["-c", "core.autocrlf=true"])
                .args(args)
                .status()
                .unwrap()
                .success();
            assert!(ok, "git {args:?}");
        };
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/scaffold/pair");
        for (path, bytes) in files_under(&fixture) {
            std::fs::create_dir_all(src.join(&path).parent().unwrap()).unwrap();
            std::fs::write(src.join(&path), bytes).unwrap();
        }
        std::fs::write(src.join(".gitattributes"), nuthatch_scaffold::GITATTRIBUTES).unwrap();
        git(&src, &["init", "-q"]);
        git(&src, &["add", "."]);
        git(&src, &["commit", "-qm", "nest"]);
        git(tmp.path(), &["clone", "-q", "src", "dst"]);
        let nid = |dir: &Path| crate::blob::build_manifest(dir, None).unwrap().nid();
        assert_eq!(nid(&tmp.path().join("dst")), nid(&src));
    }

    #[test]
    fn scaffold_views_creates_a_commented_starter_and_never_clobbers() {
        use crate::registry::{ColumnSchema, TableSchema};
        let dir = tempfile::tempdir().unwrap();
        let schema = vec![TableSchema {
            table: "usdc__transfer".into(),
            alias: "usdc".into(),
            kind: crate::registry::TableKind::Event,
            event: "Transfer".into(),
            topic0: "0xddf2".into(),
            function: String::new(),
            selector: String::new(),
            columns: vec![ColumnSchema {
                name: "value".into(),
                sol_type: "uint256".into(),
                storage: "word32".into(),
                indexed: false,
                components: Vec::new(),
            }],
        }];
        scaffold_views(dir.path(), &schema).unwrap();
        let starter = std::fs::read_to_string(dir.path().join("views/10-example.sql")).unwrap();
        assert!(dir.path().join("views/README.md").exists());
        assert_eq!(
            std::fs::read_to_string(dir.path().join(".gitattributes")).unwrap(),
            nuthatch_scaffold::GITATTRIBUTES
        );
        // References the nest's real table, and every line is a comment (a no-op that validates clean).
        assert!(starter.contains("usdc__transfer"));
        assert!(starter
            .lines()
            .all(|l| l.trim().is_empty() || l.trim_start().starts_with("--")));

        // Idempotent: a second call (e.g. `add` on a nest with authored views) never overwrites.
        std::fs::write(dir.path().join("views/10-example.sql"), "-- author's edit").unwrap();
        scaffold_views(dir.path(), &schema).unwrap();
        assert_eq!(
            std::fs::read_to_string(dir.path().join("views/10-example.sql")).unwrap(),
            "-- author's edit",
            "existing views/ is never clobbered"
        );

        // A nest that already has views/ still gets the attributes, and an author's own are kept.
        let old = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(old.path().join("views")).unwrap();
        scaffold_views(old.path(), &schema).unwrap();
        assert_eq!(
            std::fs::read_to_string(old.path().join(".gitattributes")).unwrap(),
            nuthatch_scaffold::GITATTRIBUTES
        );
        std::fs::write(
            old.path().join(".gitattributes"),
            "*.md linguist-documentation\n",
        )
        .unwrap();
        scaffold_views(old.path(), &schema).unwrap();
        assert_eq!(
            std::fs::read_to_string(old.path().join(".gitattributes")).unwrap(),
            "*.md linguist-documentation\n"
        );
    }

    /// E5: the ETA line prints exactly when the offered command waits for a row, and it names the
    /// 300 s bound and exit 11 that `--wait-rows` really has. It must not mention a flag-less
    /// command's wait, and it must not use the lowercase `rpc ` that e2e_bare_help treats as a
    /// tracing line.
    #[test]
    fn init_prints_an_eta_only_for_a_command_that_waits_for_rows() {
        let waits = next_step(".", Some(6_082_465), Some(26_096_175), 20);
        let eta = eta_line(&waits).expect("a --wait-rows command gets an ETA");
        assert!(eta.starts_with("(eta:"), "{eta}");
        assert!(eta.contains("300s") && eta.contains("exits 11"), "{eta}");
        assert!(!eta.contains("rpc "), "{eta}");
        let short = next_step(".", Some(26_090_000), Some(26_096_175), 20);
        assert!(
            eta_line(&short).is_some(),
            "plain dev also carries --wait-rows"
        );
        let none = NextStep {
            command: "nuthatch mcp".to_string(),
            note: None,
        };
        assert_eq!(eta_line(&none), None);
    }

    /// #1607: the README demo, USDC from deployment, is offered `dev --backfill 300` as the command
    /// to run, and told the full span needs the operator's own RPC. A short history is offered
    /// plain `dev`; an unread start or tip is offered the same bounded command (#3128).
    #[test]
    fn init_hints_name_npx_when_run_through_the_npm_wrapper() {
        let npx = crate::launcher::program_for(Some("npx"));
        let step = next_step_as(npx, "usdc", Some(6_082_465), Some(26_096_175), 20);
        assert_eq!(
            step.command,
            "npx -y nuthatch-indexer dev --dir usdc --detach --wait-rows --backfill 300"
        );
        let note = step.note.unwrap();
        assert!(
            note.contains(
                "npx -y nuthatch-indexer dev --dir usdc --detach --wait-rows --rpc=<url>"
            ),
            "{note}"
        );
        let direct = next_step_as(
            crate::launcher::program_for(None),
            ".",
            Some(26_090_000),
            Some(26_096_175),
            20,
        );
        assert_eq!(direct.command, "nuthatch dev --detach --wait-rows");
    }

    #[test]
    fn init_offers_recent_history_only_beside_a_long_backfill() {
        let step = next_step("usdc", Some(6_082_465), Some(26_096_175), 20);
        assert_eq!(
            step.command,
            "nuthatch dev --dir usdc --detach --wait-rows --backfill 300"
        );
        let note = step.note.expect("a long backfill names the full span");
        assert!(note.contains("20013710 blocks from deployment"), "{note}");
        assert!(
            note.contains("nuthatch dev --dir usdc --detach --wait-rows --rpc=<url>"),
            "{note}"
        );
        assert!(note.contains("rpc_urls in nuthatch.toml"), "{note}");
        // e2e_bare_help treats any init line containing "rpc " as a tracing line that must use
        // the `·` idiom. The flag is written `--rpc=<url>` so this note is not one of those lines.
        assert!(!note.contains("rpc "), "{note}");

        // Base's window is 1000; the try-out stays 300, not fifteen windows (15000).
        let base = next_step("usdc", Some(2_797_221), Some(40_000_000), 1000);
        assert_eq!(
            base.command,
            "nuthatch dev --dir usdc --detach --wait-rows --backfill 300"
        );
        assert!(!base.note.unwrap().contains("15000"));
        let short = next_step(".", Some(26_090_000), Some(26_096_175), 20);
        assert_eq!(short.command, "nuthatch dev --detach --wait-rows");
        assert_eq!(short.note, None);
        let no_tip = next_step(".", Some(6_082_465), None, 20);
        assert_eq!(
            no_tip.command,
            "nuthatch dev --detach --wait-rows --backfill 300"
        );
        assert!(no_tip.note.is_some_and(|n| !n.contains("rpc ")));
        let no_start = next_step(".", None, Some(26_096_175), 20);
        assert_eq!(
            no_start.command,
            "nuthatch dev --detach --wait-rows --backfill 300"
        );
        assert!(no_start.note.is_some());
    }

    /// #3166: `add`, `schema`, `init --from` and `--from-subgraph` once printed the unbounded
    /// command. Every such line comes from `next_step`; nothing else may spell it.
    #[test]
    fn only_next_step_spells_the_dev_command() {
        let src = include_str!("project.rs");
        let code = src.split("\nmod tests {").next().unwrap();
        let spelled: Vec<&str> = code
            .lines()
            .filter(|l| {
                l.contains(" dev{}")
                    && l.contains("--detach --wait-rows")
                    && !l.trim_start().starts_with("//")
            })
            .collect();
        assert_eq!(spelled.len(), 1, "{spelled:#?}");
        assert!(spelled[0].contains("let dev = format!"), "{spelled:#?}");
    }

    /// A nest read back from disk, as `add`, `schema` and `init --from` do, gets the bounded
    /// command when its history is long, and the plain one when it is short or the tip is unknown.
    #[test]
    fn a_nest_on_disk_is_offered_a_bounded_backfill() {
        let mut config: Config = toml::from_str(
            r#"
[nest]
name = "n"
chain = "mainnet"
chain_id = 1

[[contracts]]
alias = "usdc"
address = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
abi = "abis/usdc.json"
start_block = 6082465
"#,
        )
        .unwrap();
        let long = next_step_for_config("n", &config, Some(26_096_175));
        assert!(
            long.command
                .ends_with("--dir n --detach --wait-rows --backfill 300"),
            "{}",
            long.command
        );
        assert!(long.note.is_some());
        assert_eq!(
            next_step_for_config("n", &config, None).command,
            "nuthatch dev --dir n --detach --wait-rows --backfill 300"
        );
        config.contracts[0].start_block = Some(26_090_000);
        let short = next_step_for_config("n", &config, Some(26_096_175));
        assert!(!short.command.contains("--backfill"), "{}", short.command);
    }

    #[test]
    fn start_blocks_are_positional_like_abi_overrides() {
        assert_eq!(resolve_start_blocks(&[], 2).unwrap(), vec![None, None]);
        assert_eq!(
            resolve_start_blocks(&["100".into(), "".into(), "200".into()], 3).unwrap(),
            vec![Some(100), None, Some(200)]
        );
        assert!(resolve_start_blocks(&["100".into()], 2).is_err());
        assert!(resolve_start_blocks(&["nope".into()], 1).is_err());
    }

    #[test]
    fn eip1967_impl_extraction() {
        assert!(impl_from_slot(
            "0x0000000000000000000000000000000000000000000000000000000000000000"
        )
        .is_none());
        assert_eq!(
            impl_from_slot("0x00000000000000000000000043506849d7c04f9138d1a2050bbf3a0c054402dd"),
            Some("0x43506849d7c04f9138d1a2050bbf3a0c054402dd".to_string())
        );
        // A beacon's `implementation()` return is the same 32-byte left-padded address as a slot word,
        // so the same decoder handles the beacon hop.
        assert_eq!(
            impl_from_slot("0x000000000000000000000000a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"),
            Some("0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48".to_string())
        );
        // An empty `eth_call` return (non-proxy / reverted) yields no implementation, not a bad address.
        assert!(impl_from_slot("0x").is_none());

        // stETH's Aragon AppProxyUpgradeable answers `implementation()` directly with this word.
        // Keep the observed shape here: its public ABI has only ProxyDeposit, so missing this hop
        // makes an otherwise ordinary `init <address>` scaffold an event surface that cannot match.
        assert_eq!(
            impl_from_slot("0x000000000000000000000000028271e30a695c0527a0c50ca30603fed004cdb0"),
            Some("0x028271e30a695c0527a0c50ca30603fed004cdb0".to_string())
        );
    }

    #[test]
    fn current_implementation_cannot_describe_history_before_it_existed() {
        assert!(proxy_history_may_be_missing(100, 200));
        assert!(!proxy_history_may_be_missing(200, 200));
        assert!(!proxy_history_may_be_missing(300, 200));
    }

    #[test]
    fn proxy_slots_are_well_formed() {
        // The three direct-address patterns (EIP-1967, EIP-1822, legacy zeppelinos) plus the beacon
        // slot are all 32-byte (66-char) storage keys.
        assert_eq!(PROXY_IMPL_SLOTS.len(), 3);
        assert!(PROXY_IMPL_SLOTS
            .iter()
            .all(|s| s.len() == 66 && s.starts_with("0x")));
        assert_eq!(PROXY_BEACON_SLOT.len(), 66);
        assert_eq!(IMPLEMENTATION_SELECTOR, "0x5c60da1b");
    }

    #[test]
    fn address_normalisation() {
        assert_eq!(
            normalise_address("0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48").unwrap(),
            "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
        );
        assert!(normalise_address("0x123").is_err());
    }

    #[test]
    fn git_source_detection() {
        assert!(is_git_source("https://github.com/cargopete/horizon-nest"));
        assert!(is_git_source("git@github.com:cargopete/horizon-nest.git"));
        assert!(is_git_source("./local-bare-repo.git"));
        assert!(!is_git_source("./horizon-nest"));
        assert!(!is_git_source("/abs/path/to/nest"));
    }

    fn parsed_init(argv: &[&str]) -> InitArgs {
        use clap::Parser;
        let mut full = vec!["nuthatch", "init"];
        full.extend_from_slice(argv);
        match crate::cli::Cli::try_parse_from(full).unwrap().command {
            crate::cli::Command::Init(a) => a,
            _ => unreachable!(),
        }
    }

    // #2187: a second `init` into a nest is refused before anything is resolved or written.
    #[tokio::test]
    async fn init_refuses_to_overwrite_an_existing_nest() {
        let d = tempfile::tempdir().unwrap();
        let dir = d.path().to_str().unwrap();
        std::fs::write(d.path().join("nuthatch.toml"), "# authored\n").unwrap();
        for argv in [
            vec![
                "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2",
                "--chain",
                "mainnet",
                "--rpc",
                "http://127.0.0.1:1",
                "--dir",
                dir,
            ],
            vec![
                "--from-subgraph",
                "QmVPhLKqbpPuQSLVbA8cbVaB4zhgsLWbWS2jgZZdHrBgfn",
                "--ipfs",
                "http://127.0.0.1:1/ipfs/",
                "--dir",
                dir,
            ],
        ] {
            let err = scaffold(parsed_init(&argv)).await.unwrap_err().to_string();
            assert!(err.contains("already holds a nest"), "{err}");
            assert!(err.contains("nuthatch add"), "{err}");
        }
        assert_eq!(
            std::fs::read_to_string(d.path().join("nuthatch.toml")).unwrap(),
            "# authored\n"
        );
    }

    // #2190: a flag the mode never reads is refused by name, with the reason.
    #[tokio::test]
    async fn init_refuses_flags_its_mode_would_ignore() {
        let from = ["--from", "./nest"];
        let subgraph = [
            "--from-subgraph",
            "QmVPhLKqbpPuQSLVbA8cbVaB4zhgsLWbWS2jgZZdHrBgfn",
        ];
        let cases: &[(&[&str], &[&str], &str)] = &[
            (
                &from,
                &["--chain", "base"],
                "--chain does not apply to --from",
            ),
            (
                &from,
                &["--rpc", "https://mine"],
                "--rpc does not apply to --from",
            ),
            (
                &from,
                &["--start-block", "5"],
                "--start-block does not apply to --from",
            ),
            (
                &from,
                &["--no-timestamps"],
                "--no-timestamps does not apply to --from",
            ),
            (
                &from,
                &["--explorer", "https://x"],
                "--explorer does not apply to --from",
            ),
            (
                &from,
                &["--ipfs", "https://x/ipfs/"],
                "--ipfs does not apply to --from",
            ),
            (&from, &["--alias", "a"], "--alias does not apply to --from"),
            (
                &from,
                &["--abi", "a.json"],
                "--abi does not apply to --from",
            ),
            (
                &subgraph,
                &["--start-block", "5"],
                "--start-block does not apply to --from-subgraph",
            ),
            (
                &subgraph,
                &["--explorer", "https://x"],
                "--explorer does not apply to --from-subgraph",
            ),
        ];
        for (mode, flag, want) in cases {
            let argv: Vec<&str> = mode.iter().chain(flag.iter()).copied().collect();
            let err = scaffold(parsed_init(&argv)).await.unwrap_err().to_string();
            assert!(err.starts_with(want), "{argv:?}: {err}");
        }
    }

    // #2191: `--from <dir>` copies the nest's inputs, never its hot store or sealed segments, and the
    // copy is the same nest.
    #[test]
    fn init_from_a_local_dir_copies_inputs_not_data() {
        let src = tempfile::tempdir().unwrap();
        copy_dir(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/scaffold/two"),
            src.path(),
        )
        .unwrap();
        let nid = crate::blob::build_manifest(src.path(), None).unwrap().nid();
        std::fs::write(src.path().join(crate::config::DB_FILE), b"hot store").unwrap();
        std::fs::create_dir_all(src.path().join("segments/0")).unwrap();
        std::fs::write(src.path().join("segments/0/a.parquet"), b"sealed").unwrap();

        let out = tempfile::tempdir().unwrap();
        let target = out.path().join("copy");
        init_from(src.path().to_str().unwrap(), &target).unwrap();
        assert!(!target.join(crate::config::DB_FILE).exists());
        assert!(!target.join("segments").exists());
        assert!(target.join("nuthatch.toml").exists());
        assert_eq!(
            crate::blob::build_manifest(&target, None).unwrap().nid(),
            nid
        );
    }

    /// #2355: a clone keeps a committed symlink, which `dev` would refuse, so `init --from` does.
    #[cfg(unix)]
    #[test]
    fn init_from_a_repo_with_a_symlinked_input_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path().join("nest.git");
        copy_dir(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/scaffold/two"),
            &repo,
        )
        .unwrap();
        std::fs::rename(repo.join("nuthatch.toml"), repo.join("real.toml")).unwrap();
        std::os::unix::fs::symlink("real.toml", repo.join("nuthatch.toml")).unwrap();
        for args in [
            &["init", "-q"][..],
            &["add", "."],
            &[
                "-c",
                "user.name=t",
                "-c",
                "user.email=t@t",
                "commit",
                "-qm",
                "x",
            ],
        ] {
            assert!(std::process::Command::new("git")
                .args(args)
                .current_dir(&repo)
                .status()
                .unwrap()
                .success());
        }
        let err = format!(
            "{:#}",
            init_from(repo.to_str().unwrap(), &dir.path().join("out")).unwrap_err()
        );
        assert!(err.contains("symbolic link"), "{err}");
    }

    /// A link named like derived state is refused by `init --from <dir>`; the half-made target is
    /// removed and nothing is written through the link.
    #[cfg(unix)]
    #[test]
    fn init_from_refuses_a_link_named_like_derived_state() {
        for name in ["segments", crate::config::DB_FILE] {
            let src = tempfile::tempdir().unwrap();
            copy_dir(
                &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/scaffold/two"),
                src.path(),
            )
            .unwrap();
            let outside = tempfile::tempdir().unwrap();
            let target_of_link = if name == "segments" {
                outside.path().to_path_buf()
            } else {
                let f = outside.path().join("f");
                std::fs::write(&f, b"outside").unwrap();
                f
            };
            std::os::unix::fs::symlink(&target_of_link, src.path().join(name)).unwrap();
            let out = tempfile::tempdir().unwrap();
            let target = out.path().join("copy");
            let err = format!(
                "{:#}",
                init_from(src.path().to_str().unwrap(), &target).unwrap_err()
            );
            assert!(err.contains("symbolic link"), "{name}: {err}");
            assert!(!target.exists(), "half-made target removed");
            let n = std::fs::read_dir(outside.path()).unwrap().count();
            assert!(n <= 1, "nothing written to the link target");
        }
    }

    /// A committed link survives `git clone`; it is refused and the target is not left behind.
    #[cfg(unix)]
    #[test]
    fn init_from_a_git_repo_refuses_a_committed_link() {
        let git = |dir: &Path, args: &[&str]| {
            let ok = std::process::Command::new("git")
                .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
                .args(args)
                .current_dir(dir)
                .status()
                .map(|s| s.success())
                .unwrap_or(false);
            assert!(ok, "git {args:?}");
        };
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("nest.git");
        std::fs::create_dir(&repo).unwrap();
        copy_dir(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/scaffold/two"),
            &repo,
        )
        .unwrap();
        std::os::unix::fs::symlink(tmp.path(), repo.join("segments")).unwrap();
        git(&repo, &["init", "-q"]);
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "nest"]);

        let target = tmp.path().join("out");
        let source = repo.to_str().unwrap();
        assert!(is_git_source(source));
        let err = format!("{:#}", init_from(source, &target).unwrap_err());
        assert!(err.contains("symbolic link"), "{err}");
        assert!(!target.exists(), "half-made target removed");
    }

    /// A failed `--from` into a directory that was already there (empty) leaves that directory.
    #[cfg(unix)]
    #[test]
    fn init_from_keeps_a_target_directory_it_did_not_create() {
        let src = tempfile::tempdir().unwrap();
        std::os::unix::fs::symlink(src.path(), src.path().join("segments")).unwrap();
        let out = tempfile::tempdir().unwrap();
        let target = out.path().join("existing");
        std::fs::create_dir(&target).unwrap();
        init_from(src.path().to_str().unwrap(), &target).unwrap_err();
        assert!(target.is_dir());
        assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
    }

    #[test]
    fn an_address_without_code_is_not_blamed_on_a_missing_api_key() {
        let msg = no_contract_code("0xdead", 1).to_string();
        assert!(
            msg.contains("no contract code at 0xdead on chain 1"),
            "{msg}"
        );
        assert!(!msg.contains("ETHERSCAN"), "{msg}");
        let probed: Vec<_> = chains::all().iter().map(|c| (*c, Some(false))).collect();
        let nowhere = found_nowhere("0xdead", &probed).to_string();
        assert!(nowhere.contains("mistyped"), "{nowhere}");
    }

    /// The refusal sits in `resolve_abi` itself, so deleting the call there fails this.
    #[tokio::test]
    async fn resolving_an_address_with_no_code_refuses_before_any_explorer_lookup() {
        let (url, server) = fake_code_rpc("0x").await;
        let rpc = SetupRpc::new(RpcClient::new(vec![url]).unwrap());
        let err = resolve_abi(&rpc, 1, "0x000000000000000000000000000000000000dEaD", None)
            .await
            .err()
            .expect("an address with no code has no ABI");
        let msg = format!("{err:#}");
        assert!(msg.contains("no contract code at"), "{msg}");
        assert!(msg.contains("--abi"), "{msg}");
        assert!(!msg.contains("ETHERSCAN"), "{msg}");
        server.abort();
    }

    #[tokio::test]
    async fn init_through_an_rpc_with_no_code_at_the_address_suggests_a_typo() {
        let (url, server) = fake_code_rpc("0x").await;
        let err = detect_chain_on_rpc(
            &["0x000000000000000000000000000000000000dEaD".to_string()],
            &[url],
        )
        .await
        .expect_err("no code, no chain");
        let msg = format!("{err:#}");
        assert!(msg.contains("mistyped"), "{msg}");
        server.abort();
    }

    // #2193: the failure names every chain that was probed.
    #[test]
    fn found_nowhere_names_every_probed_chain() {
        let probed: Vec<_> = chains::all().iter().map(|c| (*c, Some(false))).collect();
        let msg = found_nowhere("0xabc", &probed).to_string();
        for c in chains::all() {
            assert!(msg.contains(c.name), "{} missing from: {msg}", c.name);
        }
    }

    #[test]
    fn source_basename_derives_nest_dir() {
        assert_eq!(
            source_basename("https://github.com/cargopete/horizon-nest"),
            "horizon-nest"
        );
        assert_eq!(
            source_basename("https://github.com/cargopete/horizon-nest.git"),
            "horizon-nest"
        );
        assert_eq!(
            source_basename("git@github.com:cargopete/horizon-nest.git"),
            "horizon-nest"
        );
        assert_eq!(source_basename("./local/my-nest/"), "my-nest");
    }

    // ---- The silent-proxy check (RFC-0001 follow-up) --------------------------------------------

    /// The Livepeer shape: a `ManagerProxy` whose own ABI carries two administrative events, in front
    /// of an implementation that emits everything anyone actually wants. Sourcify returns the former.
    const PROXY_ABI: &str = r#"[
      {"type":"event","name":"ParameterUpdate","inputs":[{"name":"param","type":"string","indexed":false}],"anonymous":false},
      {"type":"event","name":"SetController","inputs":[{"name":"controller","type":"address","indexed":false}],"anonymous":false}
    ]"#;

    const IMPL_ABI: &str = r#"[
      {"type":"event","name":"Bond","inputs":[
        {"name":"newDelegate","type":"address","indexed":true},
        {"name":"oldDelegate","type":"address","indexed":true}],"anonymous":false}
    ]"#;

    fn topic0s_of(abi_src: &str) -> Vec<String> {
        abi_event_topic0s(&serde_json::from_str(abi_src).unwrap())
    }

    #[test]
    fn topic0s_come_from_the_same_selector_decode_uses() {
        let t = topic0s_of(IMPL_ABI);
        assert_eq!(t.len(), 1);
        // keccak("Bond(address,address)") - if this ever disagrees with the registry's topic0 the
        // check would pass on nests that cannot decode and fail on nests that can.
        let via_registry = {
            let abi: alloy_json_abi::JsonAbi = serde_json::from_str(IMPL_ABI).unwrap();
            let ev = abi.events().next().unwrap().clone();
            format!("0x{}", hex::encode(ev.selector()))
        };
        assert_eq!(t[0], via_registry);
    }

    /// The whole point: logs exist, the ABI decodes none of them.
    #[test]
    fn a_proxy_abi_against_implementation_logs_is_a_mismatch() {
        let bond = topic0s_of(IMPL_ABI)[0].clone();
        let fit = fit_from_sample(&topic0s_of(PROXY_ABI), &[Some(&bond), Some(&bond)]);
        assert_eq!(fit, AbiFit::Mismatch { sampled: 2 });
    }

    #[test]
    fn one_matching_log_is_enough_to_clear_the_check() {
        let bond = topic0s_of(IMPL_ABI)[0].clone();
        let other = "0xdeadbeef".repeat(8);
        assert_eq!(
            fit_from_sample(&topic0s_of(IMPL_ABI), &[Some(&other), Some(&bond)]),
            AbiFit::Fits,
            "a contract may emit events its ABI omits; only a total miss is the silent failure"
        );
    }

    /// #2855: USDC's first window after deployment holds only the proxy's own `AdminChanged`. That is
    /// no evidence about the implementation ABI, so it is not a mismatch; a real stranger beside it is.
    #[test]
    fn a_proxys_own_admin_logs_are_not_a_mismatch() {
        use alloy_primitives::keccak256;
        for (sig, topic) in [
            ("Upgraded(address)", PROXY_ADMIN_TOPICS[0]),
            ("AdminChanged(address,address)", PROXY_ADMIN_TOPICS[1]),
            ("BeaconUpgraded(address)", PROXY_ADMIN_TOPICS[2]),
        ] {
            assert_eq!(format!("0x{}", hex::encode(keccak256(sig))), topic, "{sig}");
        }
        let abi = topic0s_of(IMPL_ABI);
        assert_eq!(
            fit_from_sample(&abi, &[Some(PROXY_ADMIN_TOPICS[1])]),
            AbiFit::NoSample
        );
        let stranger = "0xdeadbeef".repeat(8);
        assert_eq!(
            fit_from_sample(&abi, &[Some(PROXY_ADMIN_TOPICS[1]), Some(&stranger)]),
            AbiFit::Mismatch { sampled: 1 }
        );
    }

    /// A dormant contract and a wrong ABI look identical from an empty sample. Claiming a mismatch
    /// here would train people to ignore the warning.
    #[test]
    fn an_empty_sample_makes_no_claim() {
        assert_eq!(
            fit_from_sample(&topic0s_of(IMPL_ABI), &[]),
            AbiFit::NoSample
        );
    }

    #[test]
    fn topic0_matching_is_case_insensitive() {
        let upper = topic0s_of(IMPL_ABI)[0].to_uppercase().replace("0X", "0x");
        assert_eq!(
            fit_from_sample(&topic0s_of(IMPL_ABI), &[Some(&upper)]),
            AbiFit::Fits,
            "lowercase hex is a convention of eth_getLogs, not a guarantee"
        );
    }

    #[test]
    fn anonymous_events_never_match() {
        assert_eq!(
            fit_from_sample(&topic0s_of(IMPL_ABI), &[None]),
            AbiFit::Mismatch { sampled: 1 }
        );
    }

    /// #512: the tip probe must use the chain's own RPC-safe span, not a wider fixed guess. A
    /// hardcoded 1,000-block window is exactly what sent USDC's real probe through every default
    /// mainnet provider's result-size cap.
    #[test]
    fn tip_probe_window_matches_the_chains_log_window() {
        let tip = 25_745_042u64;
        let windows = probe_windows(tip, Some(6_082_465), 20);
        assert_eq!(windows[0], (tip - 20, tip));
    }

    /// Deep gap between deploy and tip: both probes stay within `probe` blocks wide, and never widen
    /// back out to some other constant regardless of how old the contract is.
    #[test]
    fn deploy_probe_window_is_also_bounded_by_log_window() {
        let tip = 25_745_042u64;
        let start = 6_082_465u64;
        let windows = probe_windows(tip, Some(start), 20);
        assert_eq!(windows.len(), 2);
        assert_eq!(windows[1], (start, start + 20));
    }

    /// A contract deployed within `2 * probe` of tip has overlapping windows - only the tip probe
    /// runs, so a young contract isn't probed twice for the same blocks.
    #[test]
    fn recently_deployed_contract_gets_one_window() {
        let tip = 25_745_042u64;
        let windows = probe_windows(tip, Some(tip - 10), 20);
        assert_eq!(windows.len(), 1);
    }

    /// #773: Graph staking's shape. Tip logs match the Horizon ABI; logs near deployment match none
    /// of it. The height heuristic cannot see this (the current impl address predates the proxy).
    #[test]
    fn tip_fit_and_historical_mismatch_is_the_upgrade_trap() {
        assert_eq!(
            combine_abi_fits(
                Some(AbiFit::Fits),
                Some(AbiFit::Mismatch { sampled: 32 }),
                false
            ),
            AbiFit::HistoricalMismatch { sampled: 32 }
        );
        // A wrong current ABI is still a full mismatch, even if older history happens to fit.
        assert_eq!(
            combine_abi_fits(
                Some(AbiFit::Mismatch { sampled: 10 }),
                Some(AbiFit::Fits),
                false
            ),
            AbiFit::Mismatch { sampled: 10 }
        );
        assert_eq!(
            combine_abi_fits(Some(AbiFit::Fits), None, false),
            AbiFit::Fits
        );
        assert_eq!(combine_abi_fits(None, None, true), AbiFit::Unknown);
        assert_eq!(combine_abi_fits(None, None, false), AbiFit::NoSample);
    }

    // ---- --abi override -------------------------------------------------------------------------

    #[test]
    fn abi_overrides_align_positionally_and_allow_gaps() {
        assert_eq!(
            resolve_abi_overrides(&[], 3).unwrap(),
            vec![None, None, None]
        );
        assert_eq!(
            resolve_abi_overrides(&["".into(), "impl.json".into()], 2).unwrap(),
            vec![None, Some("impl.json".to_string())],
            "overriding one contract must not force you to find ABIs for the others"
        );
        assert!(
            resolve_abi_overrides(&["a.json".into()], 2).is_err(),
            "a count mismatch silently applying to the wrong address is the bug this prevents"
        );
    }

    #[test]
    fn a_local_abi_is_validated_and_artifact_wrappers_are_unwrapped() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("plain.json");
        std::fs::write(&plain, IMPL_ABI).unwrap();
        let (got, name) = read_local_abi(plain.to_str().unwrap()).unwrap();
        assert_eq!(abi_event_topic0s(&got).len(), 1);
        assert_eq!(name, None, "a bare ABI array has no contractName");

        // A Hardhat/Foundry artifact wraps the ABI under "abi" - the file people reach for first.
        // The name lives on the wrapper and is gone once the array is unwrapped, so it has to be
        // taken here (#774).
        let wrapped = dir.path().join("artifact.json");
        std::fs::write(
            &wrapped,
            format!(r#"{{"contractName":"Vat","abi":{IMPL_ABI},"bytecode":"0x"}}"#),
        )
        .unwrap();
        let (abi, name) = read_local_abi(wrapped.to_str().unwrap()).unwrap();
        assert_eq!(abi_event_topic0s(&abi).len(), 1);
        assert_eq!(
            name.as_deref(),
            Some("Vat"),
            "unwrapping must not drop contractName"
        );

        let junk = dir.path().join("junk.json");
        std::fs::write(&junk, r#"{"schema":"this is a subgraph manifest"}"#).unwrap();
        assert!(
            read_local_abi(junk.to_str().unwrap()).is_err(),
            "a wrong file must fail here, not silently become an empty registry"
        );
        assert!(read_local_abi(dir.path().join("nope.json").to_str().unwrap()).is_err());
    }

    #[test]
    fn a_viem_abi_without_anonymous_is_accepted_and_vendored_verbatim() {
        let dir = tempfile::tempdir().unwrap();
        let viem = dir.path().join("viem.json");
        let raw = IMPL_ABI.replace(r#","anonymous":false"#, "");
        assert!(
            !raw.contains("anonymous"),
            "the fixture must exercise the missing field"
        );
        std::fs::write(&viem, &raw).unwrap();
        let (abi, _) = read_local_abi(viem.to_str().unwrap()).unwrap();
        assert_eq!(abi_event_topic0s(&abi).len(), 1);
        assert!(
            !abi.to_string().contains("anonymous"),
            "the vendored ABI is the file as given, so the nest's identity does not depend on it"
        );
    }

    /// **Issue #241 item 2.** A hand-written `nuthatch.toml` has no `schema.json`, and the schema tool
    /// then recommends `{col}_dec` companions that do not exist - `Binder Error: Referenced column
    /// "delta_dec" not found` for anyone (or any agent) that follows the advice.
    ///
    /// The advice comes from the live registry; the columns come from `schema.json`. They can only
    /// agree if the file is there and current, so startup makes it so.
    #[test]
    fn a_missing_schema_is_regenerated_not_merely_warned_about() {
        let dir = tempfile::tempdir().unwrap();
        write_hand_authored_nest(dir.path());
        assert!(!dir.path().join("schema.json").exists());

        let cfg = Config::load(dir.path()).unwrap();
        let what = refresh_stale_artifacts(dir.path(), &cfg).unwrap();
        assert!(
            what.as_deref().unwrap_or("").contains("was missing"),
            "it must say what it did and why: {what:?}"
        );
        assert!(
            dir.path().join("schema.json").exists(),
            "the file the _dec columns come from must now exist"
        );

        // Idempotent: a second call finds nothing to do, so `dev` does not rewrite artifacts on every
        // restart and churn anyone's git status.
        assert_eq!(refresh_stale_artifacts(dir.path(), &cfg).unwrap(), None);
    }

    /// A nest from before AGENTS.md has none; `dev`'s refresh must not add one, or the NID moves.
    #[test]
    fn a_refresh_does_not_give_an_older_nest_an_agents_md() {
        let dir = tempfile::tempdir().unwrap();
        write_hand_authored_nest(dir.path());
        let cfg = Config::load(dir.path()).unwrap();
        refresh_stale_artifacts(dir.path(), &cfg).unwrap();
        assert!(!dir.path().join(nuthatch_scaffold::AGENTS_MD).exists());
    }

    /// A schema older than the config is the subtler half: `add` a contract by hand, and the file
    /// exists but describes the previous nest.
    #[test]
    fn a_schema_older_than_the_config_is_refreshed() {
        let dir = tempfile::tempdir().unwrap();
        write_hand_authored_nest(dir.path());
        let cfg = Config::load(dir.path()).unwrap();
        refresh_stale_artifacts(dir.path(), &cfg).unwrap();

        // Touch the config forward, which is what editing it does.
        let later = std::time::SystemTime::now() + std::time::Duration::from_secs(120);
        let f = std::fs::File::options()
            .write(true)
            .open(dir.path().join(crate::config::CONFIG_FILE))
            .unwrap();
        f.set_modified(later).unwrap();

        let what = refresh_stale_artifacts(dir.path(), &cfg).unwrap();
        assert!(
            what.as_deref().unwrap_or("").contains("older than"),
            "a stale schema must be refreshed, not just a missing one: {what:?}"
        );
    }

    /// #2530: a stale-by-mtime nest whose derived bytes are unchanged is not rewritten. Truncating
    /// and rewriting a hashed file is a window in which a concurrent `nest nid` sees it partial.
    #[test]
    fn a_refresh_that_changes_nothing_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        write_hand_authored_nest(dir.path());
        let cfg = Config::load(dir.path()).unwrap();
        refresh_stale_artifacts(dir.path(), &cfg).unwrap();
        let earlier = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
        let derived = [
            "schema.json",
            "llms.txt",
            "semantic.toml",
            ".claude/skills/nuthatch/SKILL.md",
        ];
        for f in derived {
            let file = std::fs::File::options()
                .write(true)
                .open(dir.path().join(f))
                .unwrap();
            file.set_modified(earlier).unwrap();
        }
        assert!(refresh_stale_artifacts(dir.path(), &cfg).unwrap().is_some());
        for f in &derived[1..] {
            let at = std::fs::metadata(dir.path().join(f))
                .unwrap()
                .modified()
                .unwrap();
            assert_eq!(at, earlier, "{f} was rewritten with the bytes it had");
        }
        assert_eq!(
            refresh_stale_artifacts(dir.path(), &cfg).unwrap(),
            None,
            "an unchanged schema still counts as refreshed"
        );
    }

    /// The regenerated schema must actually carry the big-int columns whose `_dec` companions the
    /// advice promises - otherwise the file exists and the advice is still wrong, which is the failure
    /// wearing a hat.
    #[test]
    fn the_regenerated_schema_carries_the_columns_the_advice_promises() {
        let dir = tempfile::tempdir().unwrap();
        write_hand_authored_nest(dir.path());
        let cfg = Config::load(dir.path()).unwrap();
        refresh_stale_artifacts(dir.path(), &cfg).unwrap();

        let raw = std::fs::read_to_string(dir.path().join("schema.json")).unwrap();
        let v: serde_json::Value = serde_json::from_str(&raw).unwrap();
        let cols: Vec<String> = v["tables"][0]["columns"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["name"].as_str().unwrap().to_string())
            .collect();
        assert!(
            cols.iter().any(|c| c == "value"),
            "the uint256 column must be described: {cols:?}"
        );
    }

    /// A nest written by hand: config + ABI, no derived artifacts. Exactly the POA case from #241.
    fn write_hand_authored_nest(dir: &Path) {
        std::fs::create_dir_all(dir.join("abis")).unwrap();
        std::fs::write(
            dir.join("abis/tok.json"),
            r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
                {"name":"from","type":"address","indexed":true},
                {"name":"to","type":"address","indexed":true},
                {"name":"value","type":"uint256","indexed":false}]}]"#,
        )
        .unwrap();
        std::fs::write(
            dir.join(crate::config::CONFIG_FILE),
            r#"
[nest]
name = "hand"
chain = "mainnet"
chain_id = 1
rpc_urls = ["https://rpc.example"]

[[contracts]]
alias = "tok"
address = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
abi = "abis/tok.json"
"#,
        )
        .unwrap();
    }

    /// **Audit finding 6.** A `.git` suffix must not qualify a transport helper as a git source.
    ///
    /// `git clone 'ext::sh -c <cmd>'` executes the command. Before this, `ext::sh -c … .git` passed
    /// `is_git_source` and reached `git clone`, and was refused only by git's own
    /// `protocol.ext.allow=never` default. An operator who has set that to `always` - CI images do -
    /// would have had remote code execution from `init --from`.
    #[test]
    fn a_transport_helper_is_not_a_git_source() {
        for hostile in [
            "ext::sh -c touch /tmp/pwned .git",
            "ext::sh -c id",
            "transport-helper::whatever.git",
            "file::/etc/passwd.git",
        ] {
            assert!(
                !is_git_source(hostile),
                "must not be treated as a git source: {hostile}"
            );
        }
    }

    /// An option-shaped `--from` ending in `.git` passed `is_git_source` and was read by `git clone`
    /// as an option. It is refused before git runs, and nothing is created.
    #[test]
    fn an_option_shaped_from_value_is_refused() {
        let tmp = tempfile::tempdir().unwrap();
        for hostile in ["--upload-pack=touch pwned;.git", "-c core.x=y.git", "-"] {
            let target = tmp.path().join("out");
            let err = init_from(hostile, &target).unwrap_err().to_string();
            assert!(err.contains("starts with '-'"), "{hostile}: {err}");
            assert!(!target.exists(), "{hostile} must not create the target");
        }
    }

    /// …and the real ones still are, or `init --from` stops working for everyone.
    #[test]
    fn ordinary_git_sources_still_qualify() {
        for ok in [
            "https://github.com/nuthatch-org/poa-nest",
            "https://github.com/nuthatch-org/poa-nest.git",
            "http://internal.example/nest.git",
            "ssh://git@github.com/x/y.git",
            "git@github.com:nuthatch-org/poa-nest.git",
            "git://legacy.example/x.git",
            "/srv/nests/mine.git",
        ] {
            assert!(is_git_source(ok), "must still be a git source: {ok}");
        }
        // A plain local directory is not a git source and must still load as a directory.
        assert!(!is_git_source("./my-nest"));
        assert!(!is_git_source("/srv/nests/mine"));
    }

    // ---- #535: init rejects chains the nest format supports ---------------------------------------
    //
    // `--from-subgraph` on a manifest for a chain outside the built-in three named a remedy
    // (`--chain <name> --rpc <url>`) that `chains::lookup` then refused. The round trip below is the
    // one the user actually took: fetch the manifest, hit the error, follow its own advice exactly as
    // printed, and expect it to work - not a test that pins whichever half of `init_from_subgraph` got
    // edited.

    /// A local HTTP server answering fixed paths with fixed bodies - stands in for the manifest URL
    /// (`--from-subgraph`, `Origin::Operator`, fetched directly) and an IPFS gateway (`--ipfs`,
    /// `Origin::Manifest`, `{gateway}{cid}`). Real HTTP, so `fetch_ipfs`'s actual request path runs.
    async fn fake_gateway(
        routes: Vec<(&'static str, &'static str)>,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{extract::State, routing::get, Router};
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let routes: Arc<BTreeMap<&'static str, &'static str>> =
            Arc::new(routes.into_iter().collect());

        async fn handler(
            State(routes): State<Arc<BTreeMap<&'static str, &'static str>>>,
            uri: axum::http::Uri,
        ) -> Result<String, axum::http::StatusCode> {
            routes
                .get(uri.path())
                .map(|s| s.to_string())
                .ok_or(axum::http::StatusCode::NOT_FOUND)
        }

        let app = Router::new()
            .route("/{*rest}", get(handler))
            .with_state(routes);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), handle)
    }

    /// A one-endpoint fake JSON-RPC server answering `eth_chainId` - the round trip's `--rpc <url>`.
    async fn fake_chain_id_rpc(chain_id: u64) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{extract::State, routing::post, Json, Router};
        use serde_json::{json, Value};

        async fn handler(State(chain_id): State<u64>, Json(_req): Json<Value>) -> Json<Value> {
            Json(json!({"jsonrpc": "2.0", "id": 1, "result": format!("0x{chain_id:x}")}))
        }

        let app = Router::new().route("/", post(handler)).with_state(chain_id);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), handle)
    }

    /// Answers `eth_getStorageAt` with `slot` (an error when `None`) and reverts every `eth_call`.
    async fn fake_proxy_rpc(slot: Option<&'static str>) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{extract::State, routing::post, Json, Router};
        use serde_json::{json, Value};

        async fn handler(
            State(slot): State<Option<&'static str>>,
            Json(req): Json<Value>,
        ) -> Json<Value> {
            let id = req["id"].clone();
            Json(match (req["method"].as_str(), slot) {
                (Some("eth_getStorageAt"), Some(word)) => {
                    json!({"jsonrpc": "2.0", "id": id, "result": word})
                }
                (Some("eth_getStorageAt"), None) => json!({"jsonrpc": "2.0", "id": id,
                    "error": {"code": -32602, "message": "invalid argument 1: hex string has odd length"}}),
                _ => json!({"jsonrpc": "2.0", "id": id,
                    "error": {"code": 3, "message": "execution reverted"}}),
            })
        }

        let app = Router::new().route("/", post(handler)).with_state(slot);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), handle)
    }

    /// A failed slot read is not "not a proxy": the history check must not call it clean.
    #[tokio::test]
    async fn a_failed_slot_read_leaves_the_proxy_question_open() {
        let address = "0x00000000000000000000000000000000000000aa";
        let zero = "0x0000000000000000000000000000000000000000000000000000000000000000";
        let pointer = "0x000000000000000000000000bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
        let lookup = |url: String| async move {
            let rpc =
                RpcClient::with_timeout(vec![url], std::time::Duration::from_secs(2)).unwrap();
            resolve_implementation(&SetupRpc::new(rpc), address).await
        };
        let (failing, _a) = fake_proxy_rpc(None).await;
        assert_eq!(lookup(failing).await, ProxyLookup::Unread);
        let (plain, _b) = fake_proxy_rpc(Some(zero)).await;
        assert_eq!(lookup(plain).await, ProxyLookup::NotProxy);
        let (proxy, _c) = fake_proxy_rpc(Some(pointer)).await;
        assert!(matches!(
            lookup(proxy).await,
            ProxyLookup::Implementation(_)
        ));
    }

    /// Mainnet at block 0x10, answering `eth_getCode` with `code`.
    async fn fake_code_rpc(code: &'static str) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{extract::State, routing::post, Json, Router};
        use serde_json::{json, Value};

        async fn handler(State(code): State<&'static str>, Json(req): Json<Value>) -> Json<Value> {
            let result = match req["method"].as_str() {
                Some("eth_chainId") => json!("0x1"),
                Some("eth_blockNumber") => json!("0x10"),
                Some("eth_getCode") => json!(code),
                _ => Value::Null,
            };
            Json(json!({"jsonrpc": "2.0", "id": 1, "result": result}))
        }

        let app = Router::new().route("/", post(handler)).with_state(code);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), handle)
    }

    /// Accepts connections and never answers.
    async fn silent_rpc() -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((sock, _)) = listener.accept().await {
                held.push(sock);
            }
        });
        (format!("http://{addr}"), handle)
    }

    /// #1885: a silent first endpoint held `init`'s chain probe for the client's 20 s timeout.
    #[tokio::test]
    async fn a_silent_endpoint_costs_the_chain_probe_at_most_its_short_budget() {
        let (silent, hs) = silent_rpc().await;
        let (code, hc) = fake_code_rpc("0x6080").await;
        let (empty, he) = fake_code_rpc("0x").await;
        let all = chains::all();
        let (mainnet, base, arb) = (all[0], all[1], all[2]);

        let started = std::time::Instant::now();
        let probed = tokio::time::timeout(
            std::time::Duration::from_secs(60),
            probe_chains(
                "0x00000000000000000000000000000000000000aa",
                vec![
                    (mainnet, vec![silent.clone(), code]),
                    (base, vec![silent.clone(), empty]),
                    (arb, vec![silent]),
                ],
                CHAIN_PROBE_TIMEOUT,
            ),
        )
        .await
        .expect("the probe hung");
        let elapsed = started.elapsed();

        let probed: Vec<_> = probed.iter().map(|(c, f)| (c.name, *f)).collect();
        assert_eq!(
            probed,
            vec![
                (mainnet.name, Some(true)),
                (base.name, Some(false)),
                (arb.name, None)
            ],
            "a healthy endpoint behind a silent one still answers, and a chain that never \
             answered is unreachable rather than absent"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(4),
            "a silent endpoint held the chain probe for {elapsed:?}"
        );
        for h in [hs, hc, he] {
            h.abort();
        }
    }

    /// #1885: after detection, `init` built a fresh pool and paid the silent endpoint's 20 s again.
    #[tokio::test]
    async fn a_silent_endpoint_costs_init_at_most_its_short_budget() {
        let (silent, hs) = silent_rpc().await;
        let (good, hg) = fake_code_rpc("0x6080").await;
        let dir = tempfile::tempdir().unwrap();
        let abi = dir.path().join("pool.json");
        std::fs::write(&abi, POOL_ABI).unwrap();
        let args = InitArgs {
            explorer: None,
            addresses: vec!["0x00000000000000000000000000000000000000aa".into()],
            from: None,
            from_subgraph: None,
            ipfs: vec![],
            alias: vec!["pool".into()],
            abi: vec![abi.to_string_lossy().into_owned()],
            start_block: vec!["1".into()],
            chain: Some("mainnet".into()),
            rpc: vec![silent, good],
            dir: dir.path().join("nest").to_string_lossy().into_owned(),
            no_timestamps: false,
            null_timestamps: false,
            json: false,
        };

        let started = std::time::Instant::now();
        tokio::time::timeout(std::time::Duration::from_secs(90), init(args))
            .await
            .expect("init hung")
            .unwrap();
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "a silent endpoint held init for {elapsed:?}"
        );
        hs.abort();
        hg.abort();
    }

    /// Mainnet at block 0x10 with a contract deployed at block 5, taking `delay` over `method`.
    async fn slow_method_rpc(
        method: &'static str,
        delay: std::time::Duration,
    ) -> (String, tokio::task::JoinHandle<()>) {
        use axum::{routing::post, Json, Router};
        use serde_json::{json, Value};

        let handler = move |Json(req): Json<Value>| async move {
            let asked = req["method"].as_str().unwrap_or_default();
            if asked == method {
                tokio::time::sleep(delay).await;
            }
            let result = match asked {
                "eth_chainId" => json!("0x1"),
                "eth_blockNumber" => json!("0x10"),
                "eth_getCode" => {
                    let block = req["params"][1].as_str().unwrap_or_default();
                    let block = u64::from_str_radix(block.trim_start_matches("0x"), 16).unwrap();
                    json!(if block < 5 { "0x" } else { "0x6080" })
                }
                "eth_getLogs" => json!([]),
                _ => json!(format!("0x{:064x}", 0)),
            };
            Json(json!({"jsonrpc": "2.0", "id": 1, "result": result}))
        };
        let app = Router::new().route("/", post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), handle)
    }

    const SLOW_ADDRESS: &str = "0x00000000000000000000000000000000000000aa";

    /// The endpoint answers `eth_chainId`, so the startup check leaves it in, then never answers one
    /// other method.
    #[tokio::test]
    async fn an_endpoint_that_hangs_on_any_one_method_costs_setup_a_short_budget() {
        let hour = std::time::Duration::from_secs(3600);
        let runs = [
            "eth_blockNumber",
            "eth_getCode",
            "eth_getStorageAt",
            "eth_call",
            "eth_getLogs",
        ]
        .map(|method| async move {
            let (hangs, hh) = slow_method_rpc(method, hour).await;
            let (good, hg) = slow_method_rpc("", hour).await;
            let rpc = RpcClient::new(vec![hangs, good]).unwrap();
            rpc.verify_chain_ids(1).await.unwrap();
            let rpc = SetupRpc::new(rpc);

            let started = std::time::Instant::now();
            // Each twice running, so round-robin puts one of the pair to the hanging endpoint.
            for _ in 0..2 {
                assert_eq!(rpc.block_number().await.unwrap(), 0x10);
            }
            for _ in 0..2 {
                let word = rpc.get_storage_at(SLOW_ADDRESS, "0x0").await.unwrap();
                assert_eq!(impl_from_slot(&word), None);
            }
            for _ in 0..2 {
                let ret = rpc.eth_call(SLOW_ADDRESS, IMPLEMENTATION_SELECTOR).await;
                assert_eq!(impl_from_slot(&ret.unwrap()), None);
            }
            for _ in 0..2 {
                assert!(rpc.get_logs(SLOW_ADDRESS, 1, 2).await.unwrap().is_empty());
            }
            let deployed = detect_deploy_block(&rpc, SLOW_ADDRESS, 0x10).await;
            assert_eq!(deployed.unwrap(), 5);
            let elapsed = started.elapsed();
            assert!(
                elapsed >= CHAIN_PROBE_TIMEOUT,
                "{method}: the hanging endpoint was never asked"
            );
            assert!(
                elapsed < std::time::Duration::from_secs(10),
                "{method}: a hanging endpoint held setup for {elapsed:?}"
            );
            hh.abort();
            hg.abort();
        });
        futures::future::join_all(runs).await;
    }

    #[tokio::test]
    async fn a_pool_slower_than_the_short_deadline_is_still_waited_for() {
        let slow = CHAIN_PROBE_TIMEOUT + std::time::Duration::from_millis(500);
        let (a, ha) = slow_method_rpc("eth_blockNumber", slow).await;
        let (b, hb) = slow_method_rpc("eth_blockNumber", slow).await;

        let alone = SetupRpc::new(RpcClient::new(vec![a.clone()]).unwrap());
        let both = SetupRpc::new(RpcClient::new(vec![a, b]).unwrap());
        let (alone_tip, both_tip) = tokio::join!(alone.block_number(), both.block_number());
        assert_eq!(alone_tip.unwrap(), 0x10);
        assert_eq!(both_tip.unwrap(), 0x10);

        let started = std::time::Instant::now();
        assert_eq!(both.block_number().await.unwrap(), 0x10);
        assert!(
            started.elapsed() < CHAIN_PROBE_TIMEOUT * 2,
            "the short deadline is paid once, not on every read"
        );
        ha.abort();
        hb.abort();
    }

    /// `implementation()` reverts on most contracts, so a hang beside a refusal is an ordinary pair.
    #[tokio::test]
    async fn a_slow_endpoint_beside_a_refusing_one_keeps_the_short_deadline() {
        let slow = CHAIN_PROBE_TIMEOUT + std::time::Duration::from_millis(500);
        let (slow, hs) = slow_method_rpc("eth_getStorageAt", slow).await;
        let (refuses, hr) = fake_proxy_rpc(None).await;

        let rpc = SetupRpc::new(RpcClient::new(vec![slow, refuses]).unwrap());
        let word = rpc.get_storage_at(SLOW_ADDRESS, "0x0").await.unwrap();
        assert_eq!(impl_from_slot(&word), None);
        assert!(!rpc.slow.load(std::sync::atomic::Ordering::Relaxed));
        hs.abort();
        hr.abort();
    }

    /// An endpoint that did not say which chain it is on answers nothing until it does (#2161).
    #[tokio::test]
    async fn the_quick_pool_leaves_out_an_endpoint_whose_chain_is_unverified() {
        let (silent, hs) = silent_rpc().await;
        let (a, ha) = fake_code_rpc("0x6080").await;
        let (b, hb) = fake_code_rpc("0x6080").await;

        let rpc = RpcClient::new(vec![silent.clone(), a.clone(), b.clone()]).unwrap();
        rpc.verify_chain_ids(1).await.unwrap();
        let quick = SetupRpc::new(rpc).quick.expect("two endpoints answered");
        assert_eq!(quick.urls, vec![a.clone(), b]);

        let rpc = RpcClient::new(vec![silent, a]).unwrap();
        rpc.verify_chain_ids(1).await.unwrap();
        assert!(SetupRpc::new(rpc).quick.is_none());
        for h in [hs, ha, hb] {
            h.abort();
        }
    }

    /// #3248: an endpoint the operator supplied that answers HTTP 401 on `eth_blockNumber` fails `init`.
    #[tokio::test]
    async fn init_exits_non_zero_when_the_supplied_rpc_answers_401() {
        use axum::{http::StatusCode, routing::post, Json, Router};
        use serde_json::{json, Value};

        async fn handler() -> (StatusCode, Json<Value>) {
            (StatusCode::UNAUTHORIZED, Json(json!({})))
        }
        let app = Router::new().route("/", post(handler));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let dir = tempfile::tempdir().unwrap();
        let args = InitArgs {
            explorer: None,
            addresses: vec!["0x00000000000000000000000000000000000000aa".into()],
            from: None,
            from_subgraph: None,
            ipfs: vec![],
            alias: vec!["pool".into()],
            abi: vec![],
            start_block: vec!["1".into()],
            chain: Some("mainnet".into()),
            rpc: vec![url],
            dir: dir.path().to_string_lossy().into_owned(),
            no_timestamps: false,
            null_timestamps: false,
            json: false,
        };
        let err = init(args).await.unwrap_err();
        assert!(format!("{err:#}").contains("401"), "{err:#}");
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        server.abort();
    }

    #[tokio::test]
    async fn init_leaves_no_abis_when_a_local_abi_cannot_be_read() {
        let dir = tempfile::tempdir().unwrap();
        let args = parsed_init(&[
            "0x00000000000000000000000000000000000000aa",
            "--chain",
            "mainnet",
            "--rpc",
            "http://127.0.0.1:1",
            "--abi",
            "missing.json",
            "--dir",
            dir.path().to_str().unwrap(),
        ]);
        scaffold(args).await.unwrap_err();
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    const BSC_MANIFEST: &str = r#"
specVersion: 0.0.5
dataSources:
  - kind: ethereum
    name: Pool
    network: bsc
    source:
      abi: Pool
      address: "0x0000000000000000000000000000000000000001"
    mapping:
      abis:
        - file:
            /: /ipfs/Qmco6j6G3fpC1VVoBFFYjTY6hvJxUxUrtaqgFCftA6RW4s
          name: Pool
      eventHandlers:
        - event: Transfer(indexed address,indexed address,uint256)
          handler: handleTransfer
"#;

    const POOL_ABI: &str = r#"[{"type":"event","name":"Transfer","anonymous":false,"inputs":[
        {"name":"from","type":"address","indexed":true},
        {"name":"to","type":"address","indexed":true},
        {"name":"value","type":"uint256","indexed":false}]}]"#;

    /// **The whole of #1321, end to end**: a subgraph *repository* - `subgraph.yaml` beside
    /// `abis/*.json`, which is what a builder has before they deploy - scaffolds a working nest
    /// from a path, with no CID and no gateway anywhere in the run.
    ///
    /// It is deliberately not a unit test of the resolver: the resolver already has its own, and
    /// three fixtures in this repo's history proved a handler and never the wiring. This drives
    /// `init_from_subgraph`, which is what the operator types.
    #[tokio::test]
    async fn a_subgraph_repository_scaffolds_from_a_path_with_no_gateway() {
        let repo = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(repo.path().join("abis")).unwrap();
        std::fs::write(repo.path().join("abis/Pool.json"), POOL_ABI).unwrap();
        std::fs::write(
            repo.path().join("subgraph.yaml"),
            r#"
specVersion: 0.0.5
dataSources:
  - kind: ethereum
    name: Pool
    network: mainnet
    source:
      abi: Pool
      address: "0x0000000000000000000000000000000000000001"
      startBlock: 1234
    mapping:
      abis:
        - name: Pool
          file: ./abis/Pool.json
      eventHandlers:
        - event: Transfer(indexed address,indexed address,uint256)
          handler: handleTransfer
"#,
        )
        .unwrap();

        let dir = tempfile::tempdir().unwrap();
        let source = repo
            .path()
            .join("subgraph.yaml")
            .to_string_lossy()
            .into_owned();
        let args = InitArgs {
            explorer: None,
            addresses: vec![],
            from: None,
            from_subgraph: Some(source.clone()),
            // Deliberately an unreachable gateway: if anything in this path touches IPFS, the test
            // fails rather than quietly succeeding through a network it should never have used.
            ipfs: vec!["http://127.0.0.1:1/never/".into()],
            alias: vec![],
            abi: vec![],
            start_block: vec![],
            chain: None,
            rpc: vec![],
            dir: dir.path().to_string_lossy().into_owned(),
            no_timestamps: false,
            null_timestamps: false,
            json: false,
        };

        init_from_subgraph(&source, &args)
            .await
            .expect("a repository manifest is the whole input a nest needs");

        let config = Config::load(dir.path()).unwrap();
        // `mainnet` is the canonical name in `chains.rs`; `ethereum` is one of its aliases.
        assert_eq!(config.nest.chain, "mainnet");
        assert_eq!(config.nest.chain_id, 1);
        assert_eq!(
            config.contracts.len(),
            1,
            "the dataSource must have become a contract"
        );
        // The issue says startBlock, the event allowlist and the handler notes carry over unchanged.
        assert_eq!(config.contracts[0].start_block, Some(1234));

        // And the ABI was vendored from disk, not invented or silently skipped - which is what the
        // old `filter_map` did to a `file:` entry.
        let vendored = std::fs::read_to_string(
            dir.path()
                .join(format!("abis/{}.json", config.contracts[0].alias)),
        )
        .expect("the ABI must have been vendored");
        assert!(
            vendored.contains("Transfer"),
            "the vendored ABI is not the repository's: {vendored}"
        );
    }

    /// Write a repository manifest (and a one-event ABI per source) and scaffold from it.
    async fn scaffold_repository(manifest: &str, abis: &[&str]) -> (tempfile::TempDir, Result<()>) {
        let repo = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(repo.path().join("abis")).unwrap();
        for name in abis {
            std::fs::write(repo.path().join(format!("abis/{name}.json")), POOL_ABI).unwrap();
        }
        std::fs::write(repo.path().join("subgraph.yaml"), manifest).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let source = repo
            .path()
            .join("subgraph.yaml")
            .to_string_lossy()
            .into_owned();
        let args = InitArgs {
            explorer: None,
            addresses: vec![],
            from: None,
            from_subgraph: Some(source.clone()),
            ipfs: vec!["http://127.0.0.1:1/never/".into()],
            alias: vec![],
            abi: vec![],
            start_block: vec![],
            chain: None,
            rpc: vec![],
            dir: dir.path().to_string_lossy().into_owned(),
            no_timestamps: false,
            null_timestamps: false,
            json: false,
        };
        let r = init_from_subgraph(&source, &args).await;
        (dir, r)
    }

    /// #1941: thena-blocks (`QmenTzjuovnYnptb6tMpwLPvzvyiH7zGtWUMxCJaHupXJF`) is one dataSource with
    /// one block handler. It must become a blocks nest, not a contract indexing every ABI event.
    #[tokio::test]
    async fn a_block_handler_only_subgraph_scaffolds_a_blocks_nest() {
        let (dir, r) = scaffold_repository(
            r#"
specVersion: 0.0.4
dataSources:
  - kind: ethereum/contract
    name: blocks
    network: bsc
    source:
      abi: blocks
      address: "0x0000000000000000000000000000000000001000"
      startBlock: 24468802
    mapping:
      abis:
        - name: blocks
          file: ./abis/blocks.json
      blockHandlers:
        - handler: handleBlock
"#,
            &["blocks"],
        )
        .await;
        r.expect("a blocks subgraph scaffolds");
        let config = Config::load(dir.path()).unwrap();
        assert!(
            config.contracts.is_empty(),
            "no contract may index the ABI's events: {:?}",
            config.contracts
        );
        assert!(
            config.extract.blocks,
            "the block handler becomes block rows"
        );
    }

    /// polygon-blocks (`QmdNFXbQooUNuy2UQGciY5Lzb3LgoKegfkn96Le6gio78p`): a block-handler-only source
    /// beside event sources is dropped rather than indexing its ABI's every event, and block rows
    /// are not switched on for the whole nest on its account.
    #[tokio::test]
    async fn a_block_handler_only_source_beside_event_sources_is_not_a_contract() {
        let (dir, r) = scaffold_repository(
            r#"
specVersion: 0.0.5
dataSources:
  - kind: ethereum
    name: SystemData
    network: matic
    source:
      abi: Registry
      address: "0x0000000000000000000000000000000000000001"
      startBlock: 10
    mapping:
      abis:
        - name: Registry
          file: ./abis/Registry.json
      blockHandlers:
        - handler: handleBlock
  - kind: ethereum
    name: Registry
    network: matic
    source:
      abi: Registry
      address: "0x0000000000000000000000000000000000000001"
      startBlock: 10
    mapping:
      abis:
        - name: Registry
          file: ./abis/Registry.json
      eventHandlers:
        - event: Transfer(indexed address,indexed address,uint256)
          handler: handleTransfer
"#,
            &["Registry"],
        )
        .await;
        r.expect("scaffolds");
        let config = Config::load(dir.path()).unwrap();
        let aliases: Vec<&str> = config.contracts.iter().map(|c| c.alias.as_str()).collect();
        assert_eq!(aliases, vec!["registry"]);
        assert_eq!(config.contracts[0].events, vec!["Transfer".to_string()]);
        assert!(!config.extract.blocks);
    }

    /// A local repository may have a file whose name is also a CID. The two links render to the
    /// same string, but one is disk content and the other is content addressed: sharing their
    /// cache entry silently vendors the first ABI for both (#1321).
    #[tokio::test]
    async fn a_path_and_a_cid_with_the_same_spelling_do_not_share_an_abi_cache_entry() {
        use crate::subgraph_import::{AbiLink, AbiRef, ManifestHome};

        let remote = r#"[{"type":"event","name":"Remote","inputs":[]}]"#;
        let cid = crate::cid::cid_v0_for(remote.as_bytes());
        let repo = tempfile::tempdir().unwrap();
        std::fs::write(
            repo.path().join(&cid),
            r#"[{"type":"event","name":"Local","inputs":[]}]"#,
        )
        .unwrap();
        let path: &'static str = Box::leak(format!("/{cid}").into_boxed_str());
        let (gateway, handle) =
            fake_gateway(vec![(path, Box::leak(remote.to_string().into_boxed_str()))]).await;

        let nest = tempfile::tempdir().unwrap();
        std::fs::create_dir(nest.path().join("abis")).unwrap();
        let mut notes = Vec::new();
        let mut fetched = std::collections::BTreeMap::new();
        let home = ManifestHome::Local(repo.path().to_path_buf());
        let gateways = vec![format!("{gateway}/")];

        fetch_and_vendor_abi(
            nest.path(),
            "local",
            &AbiRef {
                name: "local".into(),
                link: AbiLink::Path(cid.clone()),
            },
            &gateways,
            &home,
            &mut notes,
            &mut fetched,
        )
        .await
        .unwrap();
        fetch_and_vendor_abi(
            nest.path(),
            "remote",
            &AbiRef {
                name: "remote".into(),
                link: AbiLink::Cid(cid),
            },
            &gateways,
            &home,
            &mut notes,
            &mut fetched,
        )
        .await
        .unwrap();
        handle.abort();

        let local = std::fs::read_to_string(nest.path().join("abis/local.json")).unwrap();
        let remote = std::fs::read_to_string(nest.path().join("abis/remote.json")).unwrap();
        assert!(local.contains("Local"), "local ABI was replaced: {local}");
        assert!(
            remote.contains("Remote"),
            "CID ABI reused the path cache entry: {remote}"
        );
    }

    #[tokio::test]
    async fn from_subgraph_recommendation_is_followable_end_to_end() {
        // The CID is *derived from the content*, not invented. Before RFC-0037 slice 1 nothing
        // checked the two matched, so this fixture named a CID its body did not hash to - and the
        // test passed. It does not any more, which is the verification working.
        let pool_cid = crate::cid::cid_v0_for(POOL_ABI.as_bytes());
        // Leaked deliberately: `fake_gateway` wants `'static` paths and this is a test that ends.
        let pool_path: &'static str = Box::leak(format!("/ipfslike/{pool_cid}").into_boxed_str());
        // The manifest names the ABI by CID, so it has to name the *real* one too. It also has to
        // name a chain nuthatch genuinely does not ship: `bsc` became built-in when the top-25 list
        // added it, and this test is about the blind-then-remedy flow for an *unshipped* chain, which
        // stops being exercised the moment the chain is shipped.
        let manifest: &'static str = Box::leak(
            BSC_MANIFEST
                .replace("Qmco6j6G3fpC1VVoBFFYjTY6hvJxUxUrtaqgFCftA6RW4s", &pool_cid)
                .replace("bsc", "avalanche")
                .into_boxed_str(),
        );
        let (gateway, _gw) =
            fake_gateway(vec![("/manifest.yaml", manifest), (pool_path, POOL_ABI)]).await;
        let (rpc_url, _rpc) = fake_chain_id_rpc(43114).await;

        let dir = tempfile::tempdir().unwrap();
        let source = format!("{gateway}/manifest.yaml");
        let mut args = InitArgs {
            explorer: None,
            addresses: vec![],
            from: None,
            from_subgraph: Some(source.clone()),
            ipfs: vec![format!("{gateway}/ipfslike/")],
            alias: vec![],
            abi: vec![],
            start_block: vec![],
            chain: None,
            rpc: vec![],
            dir: dir.path().to_string_lossy().into_owned(),
            no_timestamps: false,
            null_timestamps: false,
            json: false,
        };

        // Step 1: blind, this is the error the user actually hits - and the remedy it names.
        let err = init_from_subgraph(&source, &args).await.unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains(
                "the manifest indexes 'avalanche', which nuthatch has no built-in chain for"
            ),
            "{msg}"
        );
        assert!(
            msg.contains("Re-run with --chain <name> --rpc <url> to point at it yourself"),
            "{msg}"
        );
        assert!(
            msg.contains(&format!(
                "nuthatch init --from-subgraph {source} --chain avalanche --rpc <url>"
            )),
            "{msg}"
        );
        assert!(
            msg.contains("(built-in: ") && msg.contains("arbitrum-one"),
            "{msg}"
        );

        // Step 2: follow that remedy exactly as printed - `--chain bsc --rpc <url>` - and it must work.
        args.chain = Some("avalanche".to_string());
        args.rpc = vec![rpc_url.clone()];
        init_from_subgraph(&source, &args)
            .await
            .expect("the recommended re-run must succeed - the nest format already supports it");

        let config = Config::load(dir.path()).unwrap();
        assert_eq!(config.nest.chain, "avalanche");
        assert_eq!(config.nest.chain_id, 43114);
        assert_eq!(config.nest.rpc_urls, vec![rpc_url]);
    }

    /// #675: a Sourcify resolve used to print through a raw `tracing::info!` line (ISO timestamp, log
    /// level, ANSI codes) crashing through the `→`/`✓` pretty output. It now prints only the tick.
    /// Covers `abi_resolved_lines`'s formatted wording only - not that `resolve_abi` calls it, so a
    /// regression that drops the call site entirely would still pass this test.
    #[test]
    fn abi_resolved_lines_sourcify_is_a_single_clean_tick() {
        let resolved = abi::Resolved {
            abi: serde_json::json!([]),
            via: "Sourcify",
            fallback_reason: None,
            contract_name: None,
        };
        assert_eq!(
            abi_resolved_lines(&resolved),
            vec!["  ✓ ABI resolved via Sourcify".to_string()]
        );
    }

    #[test]
    fn abi_resolved_lines_names_the_keyless_fallback() {
        let resolved = abi::Resolved {
            abi: serde_json::json!([]),
            via: "Blockscout",
            fallback_reason: Some("Sourcify miss: no ABI".into()),
            contract_name: None,
        };
        assert_eq!(
            abi_resolved_lines(&resolved),
            vec![
                "  · Sourcify miss: no ABI".to_string(),
                "  ✓ ABI resolved via Blockscout".to_string(),
            ]
        );
    }

    /// The Etherscan-fallback path (#675's "sweep the other paths" ask): the miss reason is real,
    /// non-redundant information, so it earns its own `·` line ahead of the `✓` tick rather than being
    /// dropped along with the redundant Sourcify-success announcement.
    #[test]
    fn abi_resolved_lines_etherscan_fallback_names_the_reason_then_the_tick() {
        let resolved = abi::Resolved {
            abi: serde_json::json!([]),
            via: "Etherscan",
            fallback_reason: Some(
                "Sourcify miss: Sourcify returned HTTP 404; Blockscout miss: no ABI".to_string(),
            ),
            contract_name: None,
        };
        assert_eq!(
            abi_resolved_lines(&resolved),
            vec![
                "  · Sourcify miss: Sourcify returned HTTP 404; Blockscout miss: no ABI"
                    .to_string(),
                "  ✓ ABI resolved via Etherscan".to_string(),
            ]
        );
    }
}

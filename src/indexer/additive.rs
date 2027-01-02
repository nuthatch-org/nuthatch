//! Owner-only replay before views, query state or the live cursor are built.
use super::*;
use crate::store::HotStore;
use std::collections::BTreeMap;

const DESCRIPTION: &str = "event_description_v1";
const PENDING: &str = "event_replay_v1";

// A copy of the marker for readers: a running `dev` holds the store, so another process cannot read
// it there. It sits under `segments/`, which is derived state and outside the nest's identity.
fn fence(dir: &Path) -> std::path::PathBuf {
    dir.join("segments").join(".event-replay-pending")
}

/// Fail if an event backfill in `dir` has not finished, so its tables are short. Pass the store if
/// the caller already holds it.
pub fn refuse_unfinished_backfill(dir: &Path, store: Option<&dyn HotStore>) -> Result<()> {
    let opened;
    let store = match store {
        Some(s) => Some(s),
        None => {
            opened = Store::open_existing(&dir.join(DB_FILE)).ok();
            opened.as_ref().map(|s| s as &dyn HotStore)
        }
    };
    let marked = match store {
        Some(s) => s.get_meta(PENDING)?.is_some_and(|v| !v.is_empty()),
        None => false,
    };
    anyhow::ensure!(
        !marked && !fence(dir).try_exists()?,
        "the event backfill in {} has not finished, so its tables are incomplete. Restart `nuthatch \
         dev` with the same configuration, let it finish the backfill, then run this again",
        dir.display()
    );
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize, PartialEq)]
struct Description {
    identity: String,
    fixed: serde_json::Value,
    tables: BTreeMap<String, serde_json::Value>,
    events: BTreeMap<String, serde_json::Value>,
}

fn describe(dir: &Path, c: &Config, r: &DecodeRegistry, id: &str) -> Result<Description> {
    let mut events = BTreeMap::new();
    let mut other = BTreeMap::new();
    for (alias, path) in c
        .contracts
        .iter()
        .map(|x| (&x.alias, &x.abi))
        .chain(c.templates.iter().map(|x| (&x.name, &x.abi)))
    {
        let raw = std::fs::read_to_string(crate::blob::checked_join(dir, path)?)?;
        let mut abi = nuthatch_decode::abi::parse_str(&raw)?;
        for event in std::mem::take(&mut abi.events).into_values().flatten() {
            let key = format!("{alias}:{}", event.signature());
            events.insert(key, serde_json::to_value(event)?);
        }
        other.insert(alias, serde_json::to_value(abi)?);
    }
    let empty = DecodeRegistry::build(vec![])?;
    let fixed = serde_json::json!([
        coverage(c),
        other,
        c.nest.block_timestamps,
        crate::project::decode_identity(dir, c, &empty)?,
        c.calls,
        c.ipfs
    ]);
    let tables = r
        .schema()
        .into_iter()
        .map(|s| (s.table.clone(), serde_json::json!(s)))
        .collect();
    Ok(Description {
        identity: id.into(),
        fixed,
        tables,
        events,
    })
}

fn subset(
    a: &BTreeMap<String, serde_json::Value>,
    b: &BTreeMap<String, serde_json::Value>,
) -> bool {
    a.iter().all(|(k, v)| b.get(k) == Some(v))
}

pub(super) fn record(
    store: &dyn HotStore,
    dir: &Path,
    c: &Config,
    r: &DecodeRegistry,
    id: &str,
) -> Result<()> {
    let value = serde_json::to_string(&describe(dir, c, r, id)?)?;
    if store.get_meta(DESCRIPTION)?.as_ref() != Some(&value) {
        store.set_meta(DESCRIPTION, &value)?;
    }
    Ok(())
}

// The marker also fences a restart with the old configuration. Never let the old
// cursor advance past partially published history. A repeated hot write uses the
// same entity keys, and seal_range recognizes the last input even after a fold.
#[derive(serde::Serialize, serde::Deserialize)]
struct Replay {
    target: String,
    next: u64,
    table: usize,
}

pub(super) async fn prepare(
    store: &dyn HotStore,
    source: &dyn Source,
    dir: &Path,
    c: &Config,
    r: &DecodeRegistry,
    id: &str,
) -> Result<()> {
    let pending = store.get_meta(PENDING)?.filter(|s| !s.is_empty());
    let found = store.get_meta(REGISTRY_KEY)?;
    if pending.is_none() && !c.read_only_role {
        // Left behind if the process died between clearing the marker and removing this.
        lift_fence(dir)?;
    }
    if pending.is_none() && (c.read_only_role || found.as_deref().is_none_or(|v| v == id)) {
        return Ok(());
    }
    let target = describe(dir, c, r, id)?;
    use sha2::{Digest, Sha256};
    let digest = hex::encode(Sha256::digest(serde_json::to_vec(&target)?));
    let floor = store
        .get_meta(START_BLOCK_KEY)?
        .map(|s| s.parse::<u64>())
        .transpose()?
        .or_else(|| c.contracts.iter().filter_map(|x| x.start_block).min());
    let sealed = store.sealed_through();
    let last = store
        .get_meta(LAST_BLOCK_KEY)?
        .map(|s| s.parse::<u64>())
        .transpose()?;
    let mut head = last.unwrap_or(0).max(sealed);
    let mut replay = if let Some(value) = pending {
        let p: Replay = serde_json::from_str(&value)?;
        anyhow::ensure!(
            !c.read_only_role && p.target == digest,
            "unfinished event backfill, restart the indexing owner with the same configuration"
        );
        if found.as_deref() == Some(id) {
            return finish(store, dir, r, &target);
        }
        p
    } else {
        Replay {
            target: digest,
            next: floor.unwrap_or_default(),
            table: 0,
        }
    };
    let Some(value) = store.get_meta(DESCRIPTION)? else {
        return Ok(());
    };
    let old: Description = serde_json::from_str(&value)?;
    let new = &target;
    let added: Vec<_> = r
        .schema()
        .into_iter()
        .filter(|s| !old.tables.contains_key(&s.table))
        .collect();
    if found.as_ref() != Some(&old.identity)
        || old.fixed != new.fixed
        || !subset(&old.tables, &new.tables)
        || !subset(&old.events, &new.events)
        || added.is_empty()
        || added
            .iter()
            .any(|s| s.kind != crate::registry::TableKind::Event)
        || new.events.keys().any(|k| {
            !old.events.contains_key(k)
                && !added
                    .iter()
                    .any(|s| format!("{}:{}", s.alias, s.event) == *k)
        })
        || (floor.is_none() && head > 0)
    {
        return Ok(());
    }
    guard_coverage(store, c, false)?;
    guard_indexed_layout(store, r, false)?;
    refuse_duplicate_tables(&nest_full_schema(dir, c, r)?)?;
    let start = floor.unwrap_or_default();
    if head > sealed {
        if let Some(ancestor) = detect_reorg(source, store, head).await? {
            let ancestor = ancestor.max(start.saturating_sub(1));
            anyhow::ensure!(ancestor >= sealed, "reorg below sealed block {sealed}");
            source.forget_cached_above(ancestor);
            store.drop_tx_indexes_above(ancestor)?;
            store.rollback_to_and_set_meta(ancestor, LAST_BLOCK_KEY, &ancestor.to_string(), &[])?;
            head = ancestor;
        }
    }
    let factory = FactorySet::resolved(c, r)?;
    let children = if c.factories.is_empty() {
        ChildRegistry::new()
    } else {
        rebuild_children(dir, store, r, &factory)?
    };
    tracing::info!(tables=?added.iter().map(|s|&s.table).collect::<Vec<_>>(),start,head,"backfilling added events, keeping existing tables");
    // Before the marker and before any segment, so no reader sees part of the replay unfenced.
    std::fs::create_dir_all(dir.join("segments"))?;
    std::fs::write(fence(dir), b"")?;
    store.set_meta(PENDING, &serde_json::to_string(&replay)?)?;
    while let Some(table) = added.get(replay.table) {
        let addresses = if let Some(contract) = c.contracts.iter().find(|x| x.alias == table.alias)
        {
            vec![contract.address.clone()]
        } else {
            children
                .addresses_for_template(&table.alias)
                .into_iter()
                .map(str::to_owned)
                .collect()
        };
        while replay.next <= head && !addresses.is_empty() && (last.is_some() || sealed > 0) {
            let from = replay.next;
            let cold = sealed > 0 && from <= sealed;
            let end = from
                .saturating_add(999)
                .min(if cold { sealed } else { head });
            let filter = LogFilter::new(&addresses, std::slice::from_ref(&table.topic0))
                .context("missing event filter")?;
            let (mut logs, _, to) =
                fetch_logs_splitting_tracked(source, &filter, from, end, 50000).await?;
            dedup_logs(&mut logs);
            let (mut rows, _, errors) =
                decode_window(r, Some(&factory), &children, &logs, &Default::default());
            note_undecoded(None, &errors, from, to);
            rows.retain(|row| row.table == table.table && (from..=to).contains(&row.block_number));
            let blocks = blocks_needing_timestamps(&rows, vec![]);
            let data = fetch_window_block_data(source, r, &blocks, false).await?;
            apply_row_timestamps(r, &mut rows, &data.timestamps);
            let mut indexes = store.tx_indexes_in(from, to)?;
            indexes.extend(
                rows.iter()
                    .filter_map(|x| Some(((x.block_number, x.log_index), x.tx_index?))),
            );
            let known = indexes
                .into_iter()
                .map(|((b, l), i)| (b, l, i))
                .collect::<Vec<_>>();
            store.replace_tx_indexes(from, to, &known)?;
            if cold {
                let json = rows
                    .iter()
                    .map(|x| x.to_json().to_string())
                    .collect::<Vec<_>>();
                seal::seal_range(dir, &json, from, to)?;
            } else {
                let mut entities = Vec::new();
                for row in rows {
                    let key = Store::entity_key(row.block_number, row.log_index);
                    let value = row.to_json().to_string();
                    anyhow::ensure!(
                        store.get_entity(&key)?.is_none_or(|v| v == value),
                        "event replay conflicts with existing history at {key}"
                    );
                    entities.push((key, value));
                }
                store
                    .commit_window_blocking(entities, vec![], None, head)
                    .await?;
            }
            replay.next = to + 1;
            store.set_meta(PENDING, &serde_json::to_string(&replay)?)?;
        }
        replay.table += 1;
        replay.next = start;
        store.set_meta(PENDING, &serde_json::to_string(&replay)?)?;
    }
    if head > sealed {
        anyhow::ensure!(
            detect_reorg(source, store, head).await?.is_none(),
            "chain changed during event backfill, restart to reconcile"
        );
    }
    store.set_meta(REGISTRY_KEY, id)?;
    finish(store, dir, r, &target)
}

fn lift_fence(dir: &Path) -> Result<()> {
    match std::fs::remove_file(fence(dir)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
            Err(e).context("removing the event backfill marker file")
        }
        _ => Ok(()),
    }
}

fn finish(
    store: &dyn HotStore,
    dir: &Path,
    r: &DecodeRegistry,
    target: &Description,
) -> Result<()> {
    store.set_meta(
        crate::store::INDEXED_LAYOUT_KEY,
        &serde_json::to_string(&indexed_layout(r))?,
    )?;
    store.set_meta(DESCRIPTION, &serde_json::to_string(target)?)?;
    store.set_meta(PENDING, "")?;
    lift_fence(dir)
}

//! #3278: each log's `transactionIndex`, kept in a local sidecar beside the hot store rather than in
//! any row.
//!
//! Only some sources know a log's transaction position (an RPC's `eth_getLogs` and receipts do, a
//! Xatu logs file and a mirror do not), so storing it in a row would seal the same chain data to
//! different rows, Parquet bytes and content hashes depending on where it was read from. Sealed
//! segments and hot rows therefore never carry it. What the node is told is kept here instead: a
//! `tx_index` table in the nest's own `nuthatch.redb`, the same place [`crate::address_history`]
//! keeps its derived state, which no segment, content address, feed snapshot or mirror reads.
//!
//! **Key.** `(block_number, log_index)`, the identity every stored row already has (its `_seq` and its
//! sort key are built from exactly this pair), so a reader holding a row can look its index up without
//! a second key. `tx_hash` would not do: one transaction emits many logs.
//!
//! **Values are only ever what a source said.** A log whose source gave no index has no entry and
//! reads back as `None`; a real first transaction reads back as `Some(0)`. Nothing here fills in 0.
//!
//! **Writes replace a range.** Each committed window clears its block range and records what that
//! window's logs knew, so a window re-read from a source that does not know the index leaves no stale
//! entry behind, and a crash between a rollback and its recommit heals on the recommit. A reorg drops
//! every entry above the ancestor before the hot store rolls back.

use anyhow::Result;
use redb::{ReadableTable, TableDefinition, TableError};
use std::collections::BTreeMap;

/// `(block_number, log_index) -> transactionIndex`.
pub const TX_INDEX: TableDefinition<'static, (u64, u64), u64> = TableDefinition::new("tx_index");

/// Blocks holding a log that matched a declared event and did not decode. A row the nest does not
/// hold, so `/rpc` must not call a range over such a block complete. Kept beside the hot store so it
/// outlives a restart, and never cleared: a later ABI does not re-decode stored history.
pub const UNDECODED: TableDefinition<'static, u64, u64> = TableDefinition::new("undecoded_blocks");

/// Record `blocks` (one entry per undecoded log) as holding a log the nest does not have.
pub fn mark_undecoded(db: &redb::Database, blocks: &[u64]) -> Result<()> {
    if blocks.is_empty() {
        return Ok(());
    }
    let wtx = db.begin_write()?;
    {
        let mut t = wtx.open_table(UNDECODED)?;
        for &b in blocks {
            let n = t.get(b)?.map_or(0, |v| v.value());
            t.insert(b, n + 1)?;
        }
    }
    wtx.commit()?;
    Ok(())
}

/// Whether any block in `from..=to` is marked undecoded.
pub fn has_undecoded(db: &redb::Database, from: u64, to: u64) -> Result<bool> {
    if from > to {
        return Ok(false);
    }
    let rtx = db.begin_read()?;
    let t = match rtx.open_table(UNDECODED) {
        Ok(t) => t,
        Err(TableError::TableDoesNotExist(_)) => return Ok(false),
        Err(e) => return Err(e.into()),
    };
    Ok(t.range(from..=to)?.next().transpose()?.is_some())
}

/// The `(block_number, log_index, transactionIndex)` of every log in `logs` whose source gave one.
pub fn known(logs: impl IntoIterator<Item = (u64, u64, Option<u64>)>) -> Vec<(u64, u64, u64)> {
    logs.into_iter()
        .filter_map(|(block, log_index, tx_index)| tx_index.map(|t| (block, log_index, t)))
        .collect()
}

/// Clear blocks `from..=to` and record `known` (each `(block, log_index, tx_index)`), in one write.
pub fn replace(db: &redb::Database, from: u64, to: u64, known: &[(u64, u64, u64)]) -> Result<()> {
    if from > to && known.is_empty() {
        return Ok(());
    }
    let wtx = db.begin_write()?;
    {
        let mut t = wtx.open_table(TX_INDEX)?;
        if from <= to {
            t.retain_in((from, 0)..=(to, u64::MAX), |_, _| false)?;
        }
        for &(block, log_index, tx_index) in known {
            t.insert((block, log_index), tx_index)?;
        }
    }
    wtx.commit()?;
    Ok(())
}

/// Drop every entry above `block`, as a reorg to `block` drops its rows.
pub fn drop_above(db: &redb::Database, block: u64) -> Result<()> {
    let Some(from) = block.checked_add(1) else {
        return Ok(());
    };
    replace(db, from, u64::MAX, &[])
}

/// The index a source gave for the log at `(block, log_index)`, or `None` where none was given.
pub fn get(db: &redb::Database, block: u64, log_index: u64) -> Result<Option<u64>> {
    let rtx = db.begin_read()?;
    let t = match rtx.open_table(TX_INDEX) {
        Ok(t) => t,
        Err(TableError::TableDoesNotExist(_)) => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    Ok(t.get((block, log_index))?.map(|v| v.value()))
}

/// Every known index in blocks `from..=to`, keyed `(block, log_index)`. A log absent from the map has
/// no known index.
pub fn range(db: &redb::Database, from: u64, to: u64) -> Result<BTreeMap<(u64, u64), u64>> {
    let mut out = BTreeMap::new();
    if from > to {
        return Ok(out);
    }
    let rtx = db.begin_read()?;
    let t = match rtx.open_table(TX_INDEX) {
        Ok(t) => t,
        Err(TableError::TableDoesNotExist(_)) => return Ok(out),
        Err(e) => return Err(e.into()),
    };
    for e in t.range((from, 0)..=(to, u64::MAX))? {
        let (k, v) = e?;
        out.insert(k.value(), v.value());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use crate::store::{HotStore, Store};

    fn open(dir: &std::path::Path) -> Store {
        Store::open(&dir.join("nuthatch.redb")).unwrap()
    }

    /// A recorded decode failure survives closing the store, and only its own block is affected.
    #[test]
    fn an_undecoded_block_is_remembered_across_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = open(dir.path());
            assert!(!store.has_undecoded_in(0, u64::MAX).unwrap());
            store.mark_undecoded_blocks(&[150, 150]).unwrap();
        }
        let store = open(dir.path());
        assert!(store.has_undecoded_in(100, 200).unwrap());
        assert!(store.has_undecoded_in(150, 150).unwrap());
        assert!(!store.has_undecoded_in(100, 149).unwrap());
        assert!(!store.has_undecoded_in(151, 300).unwrap());
    }

    #[test]
    fn a_fresh_store_knows_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        assert_eq!(store.tx_index_for(1, 0).unwrap(), None);
        assert!(store.tx_indexes_in(0, u64::MAX).unwrap().is_empty());
    }

    /// Written, read back, and still there (a real 0 included) after the store is closed and opened.
    #[test]
    fn known_indexes_survive_a_reopen_and_zero_is_not_absent() {
        let dir = tempfile::tempdir().unwrap();
        {
            let store = open(dir.path());
            store
                .replace_tx_indexes(10, 20, &[(10, 0, 0), (10, 1, 31), (12, 4, 2)])
                .unwrap();
            assert_eq!(store.tx_index_for(10, 0).unwrap(), Some(0));
        }
        let store = open(dir.path());
        assert_eq!(store.tx_index_for(10, 0).unwrap(), Some(0));
        assert_eq!(store.tx_index_for(10, 1).unwrap(), Some(31));
        assert_eq!(store.tx_index_for(12, 4).unwrap(), Some(2));
        assert_eq!(store.tx_index_for(11, 0).unwrap(), None, "never given");
        assert_eq!(
            store
                .tx_indexes_in(10, 11)
                .unwrap()
                .into_iter()
                .collect::<Vec<_>>(),
            [((10, 0), 0), ((10, 1), 31)]
        );
        // A pinned read sees the same table.
        let pinned = HotStore::pinned(&store).unwrap().unwrap();
        assert_eq!(pinned.tx_index_for(10, 0).unwrap(), Some(0));
    }

    /// A window re-read from a source that does not know the index (Xatu, a mirror) records nothing
    /// and leaves nothing stale behind in its range; blocks outside it are kept.
    #[test]
    fn a_source_without_indexes_records_nothing_and_clears_its_range() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        store
            .replace_tx_indexes(10, 20, &[(10, 0, 3), (21, 0, 5)])
            .unwrap();
        let none = super::known([(10, 0, None), (15, 2, None)]);
        assert!(none.is_empty());
        store.replace_tx_indexes(10, 20, &none).unwrap();
        assert_eq!(store.tx_index_for(10, 0).unwrap(), None);
        assert_eq!(store.tx_index_for(21, 0).unwrap(), Some(5));
    }

    #[test]
    fn a_reorg_drops_every_entry_above_the_ancestor() {
        let dir = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        store
            .replace_tx_indexes(10, 12, &[(10, 0, 1), (11, 0, 2), (12, 7, 0)])
            .unwrap();
        store.drop_tx_indexes_above(10).unwrap();
        assert_eq!(store.tx_index_for(10, 0).unwrap(), Some(1));
        assert_eq!(store.tx_index_for(11, 0).unwrap(), None);
        assert_eq!(store.tx_index_for(12, 7).unwrap(), None);
        store.drop_tx_indexes_above(u64::MAX).unwrap();
        assert_eq!(store.tx_index_for(10, 0).unwrap(), Some(1));
    }
}

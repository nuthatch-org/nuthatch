//! The bytes nuthatch seals, and nothing about where they go.
//!
//! Extracted from the main crate's `seal.rs` for RFC-0065 S2, so a browser tab can seal a range to
//! the same content address a native nest would. The filesystem, the manifest on disk, leases and
//! the fold decision stay in the main crate; this is rows in, Parquet bytes and their hash out.

use anyhow::{Context, Result};
use arrow::array::{Array, ArrayRef, StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::SortingColumn;
use parquet::file::properties::WriterProperties;
use parquet::schema::types::ColumnPath;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::sync::Arc;

pub mod cut;
#[cfg(feature = "verifiable")]
pub mod profile;
#[cfg(feature = "verifiable")]
pub mod verifiable;

/// Writer settings this crate seals with: zstd level 3, blooms on address/topic/hash columns,
/// dictionary off on near-unique 32-byte hashes, rows sorted by `(block_number, log_index)`.
pub const WRITER_PROFILE: &str = "zstd-bloom-v1";

/// A segment's content address: the sha256 of its file bytes, in lower-case hex.
pub fn content_hash(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

/// Sort `rows`, build the batch and write it: the one path from a table's rows to segment bytes.
pub fn seal_rows(rows: &mut [Value]) -> Result<Vec<u8>> {
    sort_rows_for_seal(rows);
    write_parquet(&rows_to_batch(rows)?)
}

/// A segment's rows back as the JSON objects `rows_to_batch` was given, so a provisional segment
/// can be folded by re-sealing (#1150). The inverse of `rows_to_batch` exactly: a `UInt64` column
/// becomes a number, a `Utf8` value a string, and a null is an absent key - which is what
/// `rows_to_batch` maps an absent key *to*, so a fold round-trips to the bytes a single seal of the
/// same rows produces. The exception is a null `block_timestamp` (a null-mode nest's, #3065), which
/// `rows_to_batch` was given as an explicit `null` and so gets back as one.
pub fn segment_rows(bytes: bytes::Bytes) -> Result<Vec<Value>> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .context("reading segment metadata")?
        .build()
        .context("building segment reader")?;
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.context("reading segment batch")?;
        let schema = batch.schema();
        for i in 0..batch.num_rows() {
            let mut obj = serde_json::Map::new();
            for (c, field) in schema.fields().iter().enumerate() {
                let col = batch.column(c);
                if col.is_null(i) {
                    // A null-mode nest's unknown `block_timestamp` (#3065) is the one null `rows_to_batch`
                    // was given as a value rather than an absent key, and the only one that makes
                    // the column nullable; it comes back as it went in, or a fold would seal it as 0.
                    if field.name() == "block_timestamp" {
                        obj.insert(field.name().clone(), Value::Null);
                    }
                    continue;
                }
                let v = match field.data_type() {
                    DataType::UInt64 => {
                        let a = col
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .context("UInt64 column of the wrong array type")?;
                        Value::from(a.value(i))
                    }
                    DataType::Utf8 => {
                        let a = col
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .context("Utf8 column of the wrong array type")?;
                        Value::from(a.value(i))
                    }
                    other => anyhow::bail!(
                        "the segment has a {other} column, which this project never writes"
                    ),
                };
                obj.insert(field.name().clone(), v);
            }
            out.push(Value::Object(obj));
        }
    }
    Ok(out)
}

/// Build an Arrow batch from a table's JSON rows. `block_number`, `log_index`, `_seq` and
/// `block_timestamp` are UInt64; every other column is Utf8 (canonical text: hex, decimal, or
/// string). The query companions `*_dec` / `*_overflow` are not written here.
pub fn rows_to_batch(rows: &[Value]) -> Result<RecordBatch> {
    let mut columns: BTreeSet<String> = BTreeSet::new();
    for r in rows {
        if let Some(obj) = r.as_object() {
            columns.extend(obj.keys().cloned());
        }
    }
    let columns: Vec<String> = columns.into_iter().collect();

    let mut fields = Vec::with_capacity(columns.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());
    for col in &columns {
        if col == "block_number" || col == "log_index" || col == "_seq" || col == "block_timestamp"
        {
            // A null-mode nest's `block_timestamp` is `null` on every row (#3065). The column is
            // nullable only then, so every batch an eager nest writes - none of whose rows can be
            // null - has the schema and bytes it always had.
            if col == "block_timestamp" && rows.iter().any(|r| r.get(col) == Some(&Value::Null)) {
                let vals: Vec<Option<u64>> = rows
                    .iter()
                    .map(|r| r.get(col).and_then(Value::as_u64))
                    .collect();
                fields.push(Field::new(col, DataType::UInt64, true));
                arrays.push(Arc::new(UInt64Array::from(vals)));
                continue;
            }
            let vals: Vec<u64> = rows
                .iter()
                .map(|r| r.get(col).and_then(Value::as_u64).unwrap_or(0))
                .collect();
            fields.push(Field::new(col, DataType::UInt64, false));
            arrays.push(Arc::new(UInt64Array::from(vals)));
        } else {
            let vals: Vec<Option<String>> = rows
                .iter()
                .map(|r| match r.get(col) {
                    Some(Value::String(s)) => Some(s.clone()),
                    None | Some(Value::Null) => None,
                    Some(other) => Some(other.to_string()),
                })
                .collect();
            fields.push(Field::new(col, DataType::Utf8, true));
            arrays.push(Arc::new(StringArray::from(vals)));
        }
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
        .context("failed to build record batch")
}

/// Row order the catalogue promises: `(block_number, log_index)`. `tx_index` is not a column we
/// write, so it is not in the key. Rows sharing those coordinates use their canonical JSON as a
/// deterministic tie-breaker, so folding a provisional segment cannot make identical logical rows
/// seal to different bytes merely by presenting them in another order. Applied before
/// `rows_to_batch` so the footer sort metadata is true of the bytes, not just declared.
pub fn sort_rows_for_seal(rows: &mut [Value]) {
    rows.sort_by(|a, b| {
        let key = |r: &Value| {
            (
                r.get("block_number").and_then(Value::as_u64).unwrap_or(0),
                r.get("log_index").and_then(Value::as_u64).unwrap_or(0),
            )
        };
        key(a)
            .cmp(&key(b))
            .then_with(|| tie_key(a).cmp(&tie_key(b)))
    });
}

/// The tie-break string: the row's top-level keys sorted, so it must not depend on insertion order
/// (a fresh row and one read back by `segment_rows` list their keys differently, #3268). Values keep
/// their own order: a nested object's key order is data (#2224).
fn tie_key(row: &Value) -> String {
    match row.as_object() {
        Some(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_by(|x, y| x.0.cmp(y.0));
            let mut out = String::from("{");
            for (i, (k, v)) in entries.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(k.clone()).to_string());
                out.push(':');
                out.push_str(&v.to_string());
            }
            out.push('}');
            out
        }
        None => row.to_string(),
    }
}

/// Columns [`WRITER_PROFILE`] gives a bloom filter.
pub fn bloom_column(name: &str) -> bool {
    matches!(
        name,
        "address"
            | "from"
            | "to"
            | "owner"
            | "spender"
            | "topic0"
            | "block_hash"
            | "tx_hash"
            | "hash"
    ) || name.ends_with("_hash")
        || name.ends_with("_address")
}

/// Columns [`WRITER_PROFILE`] writes without dictionary encoding: near-unique 32-byte hashes.
pub fn dictionary_off(name: &str) -> bool {
    matches!(name, "block_hash" | "tx_hash" | "hash") || name.ends_with("_hash")
}

/// The Parquet writer every sealed segment and offchain snapshot goes through, at [`WRITER_PROFILE`].
pub fn write_parquet(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    let zstd = ZstdLevel::try_new(3).expect("zstd level 3 is valid");
    let mut builder = WriterProperties::builder().set_compression(Compression::ZSTD(zstd));
    let schema = batch.schema();
    let mut sorting = Vec::new();
    for name in ["block_number", "log_index"] {
        if let Some((idx, _)) = schema.column_with_name(name) {
            sorting.push(SortingColumn {
                column_idx: idx as i32,
                descending: false,
                nulls_first: false,
            });
        }
    }
    if !sorting.is_empty() {
        builder = builder.set_sorting_columns(Some(sorting));
    }
    for field in schema.fields() {
        let path = ColumnPath::from(field.name().as_str());
        if bloom_column(field.name()) {
            builder = builder.set_column_bloom_filter_enabled(path.clone(), true);
        }
        if dictionary_off(field.name()) {
            builder = builder.set_column_dictionary_enabled(path, false);
        }
    }
    let props = builder.build();
    let mut writer = ArrowWriter::try_new(&mut buf, batch.schema(), Some(props))
        .context("failed to create parquet writer")?;
    writer.write(batch).context("failed to write batch")?;
    writer.close().context("failed to finalise parquet")?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_segment_reads_back_as_the_rows_it_was_sealed_from() {
        let mut rows: Vec<Value> = vec![
            serde_json::json!({"block_number": 2, "log_index": 0, "to": "0xbb", "value": "5"}),
            serde_json::json!({"block_number": 1, "log_index": 3, "to": "0xaa"}),
        ];
        let bytes = seal_rows(&mut rows).unwrap();
        assert_eq!(segment_rows(bytes.into()).unwrap(), rows);
    }

    /// #3065: `block_timestamp` is nullable only in a batch of nulls (a null-mode nest's, every row
    /// null), so every batch an eager nest seals keeps the non-nullable schema (and bytes) it always had.
    #[test]
    fn block_timestamp_is_nullable_only_where_a_row_is_null() {
        let eager = vec![
            serde_json::json!({"block_number": 1, "log_index": 0, "block_timestamp": 100}),
            serde_json::json!({"block_number": 2, "log_index": 0, "block_timestamp": 200}),
        ];
        let batch = rows_to_batch(&eager).unwrap();
        let schema = batch.schema();
        let field = schema.field_with_name("block_timestamp").unwrap();
        assert!(!field.is_nullable());

        let mut null = vec![
            serde_json::json!({"block_number": 1, "log_index": 0, "block_timestamp": null}),
            serde_json::json!({"block_number": 2, "log_index": 0, "block_timestamp": null}),
        ];
        let batch = rows_to_batch(&null).unwrap();
        let schema = batch.schema();
        assert!(schema
            .field_with_name("block_timestamp")
            .unwrap()
            .is_nullable());
        let bytes = seal_rows(&mut null).unwrap();
        let mut back = segment_rows(bytes.clone().into()).unwrap();
        assert_eq!(back, null);
        // A fold re-seals what it read back; the null must not become 0 on the way.
        assert_eq!(seal_rows(&mut back).unwrap(), bytes);
    }

    /// A named tuple seals in the ABI's key order in every build, this crate's alone included (#2224).
    #[test]
    fn an_object_value_seals_in_its_own_key_order() {
        let mut rows: Vec<Value> = vec![serde_json::from_str(
            r#"{"block_number":1,"log_index":0,"order":{"z":"1","a":"2"}}"#,
        )
        .unwrap()];
        let bytes = seal_rows(&mut rows).unwrap();
        assert_eq!(
            segment_rows(bytes.into()).unwrap()[0]["order"],
            r#"{"z":"1","a":"2"}"#
        );
    }

    /// #3268: a tie on `(block_number, log_index)` must not depend on key insertion order, or a fold
    /// (which reads rows back in column order) can order two tied rows differently from a single seal.
    #[test]
    fn a_tie_sorts_the_same_in_a_fold_as_in_a_single_seal() {
        let a: Value = serde_json::from_str(
            r#"{"block_number":1,"log_index":0,"_seq":1048576,"block_timestamp":5}"#,
        )
        .unwrap();
        let b: Value = serde_json::from_str(
            r#"{"block_number":1,"log_index":0,"_seq":1048576,"block_timestamp":5,"to":"a"}"#,
        )
        .unwrap();
        let single = seal_rows(&mut [a.clone(), b.clone()]).unwrap();
        let first = seal_rows(&mut [a]).unwrap();
        let mut folded = segment_rows(first.into()).unwrap();
        folded.push(b);
        assert_eq!(
            content_hash(&seal_rows(&mut folded).unwrap()),
            content_hash(&single)
        );
    }
}

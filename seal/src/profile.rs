//! RFC-0082 S1: the `vsf-1` writer profile, every Parquet knob pinned, and its canonical row order.
//!
//! Compiled only under the `verifiable` feature. `write_parquet` (profile `zstd-bloom-v1`) is
//! untouched; this is a second writer a caller opts into, so a default build writes the bytes it
//! always has.

use crate::{bloom_column, dictionary_off};
use anyhow::{Context, Result};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_writer::{ArrowWriter, ArrowWriterOptions};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::SortingColumn;
use parquet::file::properties::{
    BloomFilterPosition, EnabledStatistics, WriterProperties, WriterVersion,
};
use parquet::schema::types::ColumnPath;
use serde_json::Value;

/// The profile id RFC-0082 §5.2 names.
pub const VSF1_PROFILE: &str = "vsf-1";
/// `created_by`: no crate version, no build id, no host name.
pub const VSF1_CREATED_BY: &str = "nuthatch vsf-1";
/// Row groups are cut by row count only.
pub const VSF1_ROW_GROUP_ROWS: usize = 65_536;
/// Data pages are cut by row count only.
pub const VSF1_PAGE_ROWS: usize = 8_192;
/// Dictionary fallback threshold: a fixed value.
pub const VSF1_DICTIONARY_PAGE_BYTES: usize = 1 << 20;
const STATS_TRUNCATE: usize = 64;
const BLOOM_FPP: f64 = 0.01;

/// The `vsf-1` writer properties for `batch`. A function of the schema and row count only.
pub fn vsf1(batch: &RecordBatch) -> WriterProperties {
    let zstd = ZstdLevel::try_new(3).expect("zstd level 3 is valid");
    let mut builder = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_1_0)
        .set_created_by(VSF1_CREATED_BY.to_string())
        .set_key_value_metadata(None)
        .set_compression(Compression::ZSTD(zstd))
        .set_max_row_group_row_count(Some(VSF1_ROW_GROUP_ROWS))
        .set_max_row_group_bytes(None)
        .set_data_page_row_count_limit(VSF1_PAGE_ROWS)
        .set_dictionary_page_size_limit(VSF1_DICTIONARY_PAGE_BYTES)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_statistics_truncate_length(Some(STATS_TRUNCATE))
        .set_column_index_truncate_length(Some(STATS_TRUNCATE))
        .set_bloom_filter_position(BloomFilterPosition::AfterRowGroup)
        .set_offset_index_disabled(false);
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
    let ndv = batch.num_rows().clamp(1, VSF1_ROW_GROUP_ROWS) as u64;
    for field in schema.fields() {
        let path = ColumnPath::from(field.name().as_str());
        if bloom_column(field.name()) {
            builder = builder
                .set_column_bloom_filter_enabled(path.clone(), true)
                .set_column_bloom_filter_fpp(path.clone(), BLOOM_FPP)
                .set_column_bloom_filter_max_ndv(path.clone(), ndv);
        }
        if dictionary_off(field.name()) {
            builder = builder.set_column_dictionary_enabled(path, false);
        }
    }
    builder.build()
}

/// Write `batch` under `vsf-1`. Rows must already be in canonical order ([`sort_rows_canonical`]).
pub fn write_parquet_vsf1(batch: &RecordBatch) -> Result<Vec<u8>> {
    let mut buf = Vec::new();
    // `skip_arrow_metadata`: ArrowWriter would otherwise add an `ARROW:schema` key-value entry.
    let options = ArrowWriterOptions::new()
        .with_properties(vsf1(batch))
        .with_skip_arrow_metadata(true);
    let mut writer = ArrowWriter::try_new_with_options(&mut buf, batch.schema(), options)
        .context("failed to create parquet writer")?;
    writer.write(batch).context("failed to write batch")?;
    writer.close().context("failed to finalise parquet")?;
    Ok(buf)
}

/// Canonical order: `(block_number, tx_index, log_index)` ascending, an absent component first, then
/// the row's canonical JSON as a tiebreak. Same-input permutations therefore seal to the same bytes.
pub fn sort_rows_canonical(rows: &mut [Value]) {
    let key = |r: &Value| {
        let n = |k: &str| r.get(k).and_then(Value::as_u64);
        (n("block_number"), n("tx_index"), n("log_index"))
    };
    rows.sort_by(|a, b| {
        key(a)
            .cmp(&key(b))
            .then_with(|| crate::tie_key(a).cmp(&crate::tie_key(b)))
    });
}

/// Sort `rows` canonically, build the batch and write it under `vsf-1`.
pub fn seal_rows_vsf1(rows: &mut [Value]) -> Result<Vec<u8>> {
    sort_rows_canonical(rows);
    write_parquet_vsf1(&crate::rows_to_batch(rows)?)
}

/// The BLAKE3 root of a segment's bytes (RFC-0082 §5.4), lower-case hex.
pub fn blake3_root(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn rows() -> Vec<Value> {
        (0..20_000u64)
            .map(|i| {
                json!({
                    "block_number": 100 + i / 7,
                    "log_index": i % 7,
                    "address": format!("0x{:040x}", i % 13),
                    "tx_hash": format!("0x{:064x}", i),
                    "value": (i * 31).to_string(),
                })
            })
            .collect()
    }

    #[test]
    fn two_independent_writes_are_bit_identical() {
        let a = seal_rows_vsf1(&mut rows()).unwrap();
        let b = seal_rows_vsf1(&mut rows()).unwrap();
        assert_eq!(blake3_root(&a), blake3_root(&b));
        assert_eq!(a, b);
        assert_eq!(crate::content_hash(&a), crate::content_hash(&b));
    }

    #[test]
    fn any_permutation_seals_to_the_same_bytes() {
        let base = seal_rows_vsf1(&mut rows()).unwrap();
        let mut rev = rows();
        rev.reverse();
        assert_eq!(
            blake3_root(&seal_rows_vsf1(&mut rev).unwrap()),
            blake3_root(&base)
        );
        let mut shuffled = rows();
        // a fixed, input-independent permutation
        let n = shuffled.len();
        for i in 0..n {
            shuffled.swap(i, (i * 7919 + 13) % n);
        }
        assert_eq!(seal_rows_vsf1(&mut shuffled).unwrap(), base);
    }

    #[test]
    fn created_by_is_pinned_and_no_version_leaks() {
        let bytes = seal_rows_vsf1(&mut rows()).unwrap();
        let meta = parquet::file::reader::FileReader::metadata(
            &parquet::file::serialized_reader::SerializedFileReader::new(bytes::Bytes::from(bytes))
                .unwrap(),
        )
        .file_metadata()
        .clone();
        assert_eq!(meta.created_by(), Some(VSF1_CREATED_BY));
    }

    #[test]
    fn footer_carries_no_key_value_metadata() {
        let bytes = seal_rows_vsf1(&mut rows()).unwrap();
        let r =
            parquet::file::serialized_reader::SerializedFileReader::new(bytes::Bytes::from(bytes))
                .unwrap();
        let m = parquet::file::reader::FileReader::metadata(&r);
        assert!(m.file_metadata().key_value_metadata().is_none());
    }

    #[test]
    fn row_groups_are_cut_by_row_count() {
        let bytes = seal_rows_vsf1(&mut rows()).unwrap();
        let r =
            parquet::file::serialized_reader::SerializedFileReader::new(bytes::Bytes::from(bytes))
                .unwrap();
        let m = parquet::file::reader::FileReader::metadata(&r);
        assert_eq!(m.num_row_groups(), 1);
        assert_eq!(m.row_group(0).num_rows(), 20_000);
    }

    #[test]
    fn the_default_writer_is_unchanged_by_the_feature() {
        let mut r = rows();
        let default = crate::seal_rows(&mut r).unwrap();
        let vsf = seal_rows_vsf1(&mut r).unwrap();
        assert_ne!(default, vsf);
        let m = parquet::file::serialized_reader::SerializedFileReader::new(bytes::Bytes::from(
            default,
        ))
        .unwrap();
        assert_ne!(
            parquet::file::reader::FileReader::metadata(&m)
                .file_metadata()
                .created_by(),
            Some(VSF1_CREATED_BY)
        );
    }
}

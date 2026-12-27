//! `nuthatch repro` (RFC-0082 S3): re-seal a nest's sealed segments under `vsf-1` and compare each
//! BLAKE3 root with a nest manifest. Compiled only under the `verifiable` feature.
//!
//! It reads the rows each segment holds and re-seals them; it makes no network call and writes
//! nothing into the nest. (Re-fetching the range from RPC, RFC-0082 §5.7, is a later slice.)

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use nuthatch_seal::profile::{blake3_root, seal_rows_vsf1};
use nuthatch_seal::verifiable::{NestEntry, NestManifest};
use serde::Serialize;

#[derive(clap::Args, Debug)]
pub struct ReproArgs {
    /// The nest directory whose sealed segments to re-seal.
    #[arg(long, default_value = ".")]
    pub dir: PathBuf,
    /// A nest manifest (canonical JSON, RFC-0082 §5.1) to compare against.
    #[arg(long)]
    pub manifest: PathBuf,
    /// The nest manifest's expected root (BLAKE3 hex). A manifest that does not hash to it is refused.
    #[arg(long)]
    pub root: String,
    /// Print one JSON object instead of text.
    #[arg(long)]
    pub json: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Verdict {
    Identical,
    Differs { expected: String, got: String },
    Missing { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SegmentReport {
    pub table: String,
    pub from_block: u64,
    pub to_block: u64,
    #[serde(flatten)]
    pub verdict: Verdict,
}

/// Re-seal every segment `nest` names and report each one. Never reports `Identical` for a segment
/// it could not read.
pub fn repro(dir: &Path, nest: &NestManifest) -> Result<Vec<SegmentReport>> {
    let catalogue = crate::seal::load_manifest(dir)?;
    Ok(nest
        .segments
        .iter()
        .map(|e| SegmentReport {
            table: e.table.clone(),
            from_block: e.from_block,
            to_block: e.to_block,
            verdict: check_entry(dir, &catalogue, e),
        })
        .collect())
}

fn check_entry(dir: &Path, catalogue: &crate::seal::Manifest, e: &NestEntry) -> Verdict {
    let missing = |reason: String| Verdict::Missing { reason };
    let Some(seg) = catalogue.tables.get(&e.table).and_then(|v| {
        v.iter()
            .find(|s| s.from_block == e.from_block && s.to_block == e.to_block)
    }) else {
        return missing("no segment with this table and range in the catalogue".into());
    };
    let path = crate::seal::segment_path(dir, &seg.file, &seg.hash);
    let bytes = match std::fs::read(&path) {
        Ok(b) => b,
        Err(err) => return missing(format!("{}: {err}", path.display())),
    };
    let mut rows = match nuthatch_seal::segment_rows(bytes.into()) {
        Ok(r) => r,
        Err(err) => return missing(format!("{}: unreadable: {err:#}", path.display())),
    };
    match seal_rows_vsf1(&mut rows) {
        Ok(sealed) => {
            let got = blake3_root(&sealed);
            if got == e.blake3 {
                Verdict::Identical
            } else {
                Verdict::Differs {
                    expected: e.blake3.clone(),
                    got,
                }
            }
        }
        Err(err) => missing(format!("re-seal failed: {err:#}")),
    }
}

pub fn run(args: ReproArgs) -> Result<()> {
    let raw = std::fs::read(&args.manifest)
        .with_context(|| format!("reading {}", args.manifest.display()))?;
    let nest = NestManifest::from_json(&raw, &args.root)?;
    let reports = repro(&args.dir, &nest)?;
    let bad = reports
        .iter()
        .filter(|r| r.verdict != Verdict::Identical)
        .count();
    if args.json {
        println!("{}", serde_json::to_string(&reports)?);
    } else {
        for r in &reports {
            let what = match &r.verdict {
                Verdict::Identical => "identical".to_string(),
                Verdict::Differs { expected, got } => {
                    format!("differs (manifest {expected}, re-sealed {got})")
                }
                Verdict::Missing { reason } => format!("missing ({reason})"),
            };
            println!("{} {}..{}: {what}", r.table, r.from_block, r.to_block);
        }
    }
    if bad > 0 {
        bail!("{bad} of {} segments did not reproduce", reports.len());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nuthatch_seal::cut::Segment;
    use nuthatch_seal::verifiable::{DecoderId, SegmentManifest, ORDER_ID, PROFILE_ID};
    use serde_json::{json, Value};

    fn rows(from: u64, to: u64) -> Vec<Value> {
        (from..=to)
            .map(|b| {
                json!({"block_number": b, "log_index": 0, "address": format!("0x{:040x}", b),
                       "value": (b * 7).to_string()})
            })
            .collect()
    }

    fn manifest_for(table: &str, from: u64, to: u64, file: &[u8]) -> NestEntry {
        let m = SegmentManifest {
            vsf: 1,
            chain_id: 1,
            nid: "n".into(),
            table: table.into(),
            from_block: from,
            to_block: to,
            from_hash: format!("0x{from:064x}"),
            to_hash: format!("0x{to:064x}"),
            decoder: DecoderId {
                version: "0".into(),
                table_hash: "ab".repeat(32),
            },
            registry_snapshot: None,
            profile: PROFILE_ID.into(),
            order: ORDER_ID.into(),
        };
        NestEntry::for_segment(&m, file)
    }

    /// A nest dir with one catalogued, default-profile segment `1..=20`; returns the dir and the
    /// entry a vsf-1 seal of the same rows would produce.
    fn nest(write_file: bool) -> (tempfile::TempDir, NestEntry) {
        let dir = tempfile::tempdir().unwrap();
        let seg_dir = dir.path().join("segments");
        std::fs::create_dir_all(&seg_dir).unwrap();
        let mut r = rows(1, 20);
        let on_disk = nuthatch_seal::seal_rows(&mut r.clone()).unwrap();
        let hash = nuthatch_seal::content_hash(&on_disk);
        let file = format!("{hash}.parquet");
        if write_file {
            std::fs::write(seg_dir.join(&file), &on_disk).unwrap();
        }
        let seg: Segment = serde_json::from_value(json!({
            "hash": hash, "from_block": 1, "to_block": 20, "rows": 20, "file": file
        }))
        .unwrap();
        let cat = json!({"manifest_version": crate::seal::MANIFEST_VERSION,
                         "tables": {"transfers": [seg]}});
        std::fs::write(seg_dir.join("manifest.json"), cat.to_string()).unwrap();
        let vsf = seal_rows_vsf1(&mut r).unwrap();
        (dir, manifest_for("transfers", 1, 20, &vsf))
    }

    #[test]
    fn matching_root_is_identical() {
        let (dir, e) = nest(true);
        let out = repro(dir.path(), &NestManifest::new(vec![e])).unwrap();
        assert_eq!(out[0].verdict, Verdict::Identical);
    }

    #[test]
    fn wrong_root_differs() {
        let (dir, mut e) = nest(true);
        e.blake3 = "00".repeat(32);
        let out = repro(dir.path(), &NestManifest::new(vec![e])).unwrap();
        assert!(matches!(out[0].verdict, Verdict::Differs { .. }));
    }

    #[test]
    fn missing_file_and_missing_catalogue_entry_are_never_identical() {
        let (dir, e) = nest(false);
        let out = repro(dir.path(), &NestManifest::new(vec![e.clone()])).unwrap();
        assert!(matches!(out[0].verdict, Verdict::Missing { .. }));
        let (dir, mut e) = nest(true);
        e.from_block = 21;
        e.to_block = 30;
        let out = repro(dir.path(), &NestManifest::new(vec![e])).unwrap();
        assert!(matches!(out[0].verdict, Verdict::Missing { .. }));
    }

    #[test]
    fn run_fails_unless_every_segment_reproduces() {
        let (dir, e) = nest(true);
        let n = NestManifest::new(vec![e]);
        let mp = dir.path().join("nest-manifest.json");
        std::fs::write(&mp, n.canonical_bytes()).unwrap();
        let args = |root: String| ReproArgs {
            dir: dir.path().to_path_buf(),
            manifest: mp.clone(),
            root,
            json: true,
        };
        run(args(n.root())).unwrap();
        assert!(run(args("00".repeat(32))).is_err());
    }
}

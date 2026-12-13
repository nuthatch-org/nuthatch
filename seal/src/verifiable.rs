//! RFC-0082 S2: the segment manifest, the BLAKE3 segment root and the nest manifest.
//!
//! Everything here is behind the `verifiable` feature and touches no default code path. Manifests
//! are canonical JSON (RFC 8785 shape: sorted keys, no whitespace, integers only, no floats), so
//! the same manifest always has the same bytes and therefore the same hash.

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Verifiable Segment Format version these types write and the only one they read.
pub const VSF_VERSION: u32 = 1;
/// Writer profile id named by a `vsf-1` manifest.
pub const PROFILE_ID: &str = "vsf-1";
/// Canonical row-order id named by a `vsf-1` manifest.
pub const ORDER_ID: &str = "vsf-1";

/// The BLAKE3 root of a segment's bytes, lower-case hex.
pub fn blake3_root(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

/// The decoder a segment was decoded with (RFC-0082 §5.5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecoderId {
    pub version: String,
    /// SHA-256 of the registry's canonical decode table, hex.
    pub table_hash: String,
}

/// Every input that decides one segment's bytes (RFC-0082 §5.1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentManifest {
    pub vsf: u32,
    pub chain_id: u64,
    pub nid: String,
    pub table: String,
    pub from_block: u64,
    pub to_block: u64,
    pub from_hash: String,
    pub to_hash: String,
    pub decoder: DecoderId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub registry_snapshot: Option<String>,
    pub profile: String,
    pub order: String,
}

impl SegmentManifest {
    /// Refuse a manifest this build cannot honour: unknown VSF version, profile or order, or a
    /// range that runs backwards.
    pub fn validate(&self) -> Result<()> {
        if self.vsf != VSF_VERSION {
            bail!("unknown vsf version {}", self.vsf);
        }
        if self.profile != PROFILE_ID {
            bail!("unknown writer profile {:?}", self.profile);
        }
        if self.order != ORDER_ID {
            bail!("unknown canonical order {:?}", self.order);
        }
        if self.from_block > self.to_block {
            bail!(
                "from_block {} is above to_block {}",
                self.from_block,
                self.to_block
            );
        }
        Ok(())
    }

    /// The canonical (sorted-key, whitespace-free) JSON bytes.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        canonical_json(&serde_json::to_value(self).expect("manifest serialises"))
    }

    /// BLAKE3 of the canonical bytes, hex.
    pub fn hash(&self) -> String {
        blake3_root(&self.canonical_bytes())
    }

    /// Parse canonical (or any) JSON, validating it. Unknown keys are refused.
    pub fn from_json(bytes: &[u8]) -> Result<Self> {
        let m: Self = serde_json::from_slice(bytes).context("parsing segment manifest")?;
        m.validate()?;
        Ok(m)
    }
}

/// One segment's line in a nest manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NestEntry {
    pub table: String,
    pub from_block: u64,
    pub to_block: u64,
    pub from_hash: String,
    pub to_hash: String,
    /// BLAKE3 of the segment manifest's canonical bytes.
    pub manifest_hash: String,
    pub sha256: String,
    pub blake3: String,
}

impl NestEntry {
    /// Build an entry from a manifest and the sealed file's bytes.
    pub fn for_segment(m: &SegmentManifest, file: &[u8]) -> Self {
        Self {
            table: m.table.clone(),
            from_block: m.from_block,
            to_block: m.to_block,
            from_hash: m.from_hash.clone(),
            to_hash: m.to_hash.clone(),
            manifest_hash: m.hash(),
            sha256: crate::content_hash(file),
            blake3: blake3_root(file),
        }
    }

    /// Check a segment's bytes against both names.
    pub fn verify_bytes(&self, file: &[u8]) -> Result<()> {
        if blake3_root(file) != self.blake3 {
            bail!(
                "blake3 root mismatch for {} {}..{}",
                self.table,
                self.from_block,
                self.to_block
            );
        }
        if crate::content_hash(file) != self.sha256 {
            bail!(
                "sha256 mismatch for {} {}..{}",
                self.table,
                self.from_block,
                self.to_block
            );
        }
        Ok(())
    }
}

/// The ordered list of a nest's segments; its root is what a receipt or a swarm names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NestManifest {
    pub vsf: u32,
    pub segments: Vec<NestEntry>,
}

impl NestManifest {
    /// Order entries by `(table, from_block)` and wrap them.
    pub fn new(mut segments: Vec<NestEntry>) -> Self {
        segments.sort_by(|a, b| (&a.table, a.from_block).cmp(&(&b.table, b.from_block)));
        Self {
            vsf: VSF_VERSION,
            segments,
        }
    }

    /// Canonical JSON bytes of the manifest.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        canonical_json(&serde_json::to_value(self).expect("manifest serialises"))
    }

    /// The nest root: BLAKE3 of the canonical bytes, hex.
    pub fn root(&self) -> String {
        blake3_root(&self.canonical_bytes())
    }

    /// Entries must be in `(table, from_block)` order and tile each table's range with no gap or
    /// overlap (VSF-1 §7.3, the hash-linkage half aside).
    pub fn validate(&self) -> Result<()> {
        if self.vsf != VSF_VERSION {
            bail!("unknown vsf version {}", self.vsf);
        }
        for s in &self.segments {
            if s.from_block > s.to_block {
                bail!(
                    "{}: range {}..{} runs backwards",
                    s.table,
                    s.from_block,
                    s.to_block
                );
            }
        }
        for w in self.segments.windows(2) {
            let (a, b) = (&w[0], &w[1]);
            if (&a.table, a.from_block) >= (&b.table, b.from_block) {
                bail!("segments out of order at {} {}", b.table, b.from_block);
            }
            if a.table == b.table && a.to_block.checked_add(1) != Some(b.from_block) {
                bail!(
                    "{}: segments {}..{} and {}..{} do not tile",
                    a.table,
                    a.from_block,
                    a.to_block,
                    b.from_block,
                    b.to_block
                );
            }
        }
        Ok(())
    }

    /// Parse and validate, and check the claimed root matches the content.
    pub fn from_json(bytes: &[u8], expected_root: &str) -> Result<Self> {
        let m: Self = serde_json::from_slice(bytes).context("parsing nest manifest")?;
        m.validate()?;
        if m.root() != expected_root {
            bail!("nest manifest root mismatch");
        }
        Ok(m)
    }
}

/// Serialise `v` as canonical JSON: object keys sorted by byte order, no whitespace. No manifest
/// field is a float, so number formatting needs no special case.
pub fn canonical_json(v: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    write_canonical(v, &mut out);
    out
}

fn write_canonical(v: &Value, out: &mut Vec<u8>) {
    match v {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            out.push(b'{');
            for (i, k) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend(serde_json::to_vec(k).expect("string serialises"));
                out.push(b':');
                write_canonical(&map[k], out);
            }
            out.push(b'}');
        }
        Value::Array(a) => {
            out.push(b'[');
            for (i, x) in a.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write_canonical(x, out);
            }
            out.push(b']');
        }
        other => out.extend(serde_json::to_vec(other).expect("value serialises")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(table: &str, from: u64, to: u64) -> SegmentManifest {
        SegmentManifest {
            vsf: 1,
            chain_id: 1,
            nid: "nid-abc".into(),
            table: table.into(),
            from_block: from,
            to_block: to,
            from_hash: format!("0x{from:064x}"),
            to_hash: format!("0x{to:064x}"),
            decoder: DecoderId {
                version: "0.1.0".into(),
                table_hash: "ab".repeat(32),
            },
            registry_snapshot: None,
            profile: PROFILE_ID.into(),
            order: ORDER_ID.into(),
        }
    }

    fn nest() -> (NestManifest, Vec<Vec<u8>>) {
        let files: Vec<Vec<u8>> = vec![b"segment-one".to_vec(), b"segment-two".to_vec()];
        let entries = vec![
            NestEntry::for_segment(&manifest("transfers", 101, 200), &files[1]),
            NestEntry::for_segment(&manifest("transfers", 1, 100), &files[0]),
        ];
        (NestManifest::new(entries), files)
    }

    #[test]
    fn canonical_bytes_are_sorted_and_compact() {
        let b = String::from_utf8(manifest("t", 1, 2).canonical_bytes()).unwrap();
        assert!(b.starts_with(r#"{"chain_id":1,"decoder":{"table_hash":"#));
        assert!(!b.contains(' ') && !b.contains('\n'));
        assert!(!b.contains("registry_snapshot"));
    }

    #[test]
    fn segment_manifest_round_trips() {
        let mut m = manifest("t", 1, 2);
        m.registry_snapshot = Some("snap".into());
        let back = SegmentManifest::from_json(&m.canonical_bytes()).unwrap();
        assert_eq!(back, m);
        assert_eq!(back.canonical_bytes(), m.canonical_bytes());
    }

    #[test]
    fn nest_manifest_round_trips_and_sorts() {
        let (n, _) = nest();
        assert_eq!(n.segments[0].from_block, 1);
        let back = NestManifest::from_json(&n.canonical_bytes(), &n.root()).unwrap();
        assert_eq!(back, n);
    }

    #[test]
    fn hashing_is_deterministic_and_input_order_free() {
        let (a, _) = nest();
        let (b, _) = nest();
        assert_eq!(a.root(), b.root());
        let mut rev = a.segments.clone();
        rev.reverse();
        assert_eq!(NestManifest::new(rev).root(), a.root());
        assert_eq!(manifest("t", 1, 2).hash(), manifest("t", 1, 2).hash());
        assert_ne!(manifest("t", 1, 2).hash(), manifest("t", 1, 3).hash());
    }

    #[test]
    fn blake3_matches_known_vector() {
        assert_eq!(
            blake3_root(b""),
            "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
        );
    }

    #[test]
    fn tampered_segment_bytes_are_detected() {
        let (n, files) = nest();
        n.segments[0].verify_bytes(&files[0]).unwrap();
        let mut bad = files[0].clone();
        bad[0] ^= 1;
        assert!(n.segments[0].verify_bytes(&bad).is_err());
    }

    #[test]
    fn tampered_nest_manifest_is_detected() {
        let (n, _) = nest();
        let root = n.root();
        let mut t = n.clone();
        t.segments[0].blake3 = "00".repeat(32);
        assert_ne!(t.root(), root);
        assert!(NestManifest::from_json(&t.canonical_bytes(), &root).is_err());
        let mut dropped = n.clone();
        dropped.segments.pop();
        assert!(NestManifest::from_json(&dropped.canonical_bytes(), &root).is_err());
    }

    #[test]
    fn gaps_overlaps_and_unknown_versions_are_refused() {
        let f = b"x";
        let gap = NestManifest::new(vec![
            NestEntry::for_segment(&manifest("t", 1, 10), f),
            NestEntry::for_segment(&manifest("t", 12, 20), f),
        ]);
        assert!(gap.validate().is_err());
        let overlap = NestManifest::new(vec![
            NestEntry::for_segment(&manifest("t", 1, 10), f),
            NestEntry::for_segment(&manifest("t", 10, 20), f),
        ]);
        assert!(overlap.validate().is_err());
        let mut m = manifest("t", 1, 2);
        m.vsf = 2;
        assert!(SegmentManifest::from_json(&m.canonical_bytes()).is_err());
        let mut p = manifest("t", 1, 2);
        p.profile = "zstd-bloom-v1".into();
        assert!(p.validate().is_err());
        let mut nested = serde_json::to_value(manifest("t", 1, 2)).unwrap();
        nested["decoder"]["extra"] = serde_json::json!(1);
        assert!(SegmentManifest::from_json(&serde_json::to_vec(&nested).unwrap()).is_err());
        let extra = br#"{"vsf":1,"segments":[],"x":1}"#;
        assert!(serde_json::from_slice::<NestManifest>(extra).is_err());
    }
}

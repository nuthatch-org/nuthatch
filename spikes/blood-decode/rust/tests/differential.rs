//! Differential tests over the committed sample: Nuthatch's decoder against the flat kernel,
//! and with --features blood-decode, against the Blood kernel over the C ABI.

use blood_decode_spike::*;

const SAMPLE: &[u8] = include_bytes!("../../fixtures/sample.txt");
const EDGES: &[u8] = include_bytes!("../../fixtures/edges.txt");
const REGISTRY: &str = include_str!("../../fixtures/registry.txt");

fn run(text: &[u8]) -> (Vec<flat::LogRef>, Vec<flat::Entry>, Vec<u8>) {
    let reg = parse_registry(REGISTRY);
    let refs = index_corpus(text);
    let mut out = vec![0u8; refs.len() * flat::REC];
    flat::decode_batch(text, &reg, &refs, &mut out);
    (refs, reg, out)
}

#[test]
fn flat_kernel_matches_nuthatch() {
    for text in [SAMPLE, EDGES] {
        let (refs, reg, out) = run(text);
        let nut = nuthatch_registry(&reg);
        assert!(!refs.is_empty());
        for (i, (log, rec)) in to_logs(text, &refs)
            .iter()
            .zip(out.chunks(flat::REC))
            .enumerate()
        {
            if let Err(e) = matches(&nut.decode(log), rec) {
                panic!("line {}: {e}", i + 1);
            }
        }
    }
}

#[cfg(feature = "blood-decode")]
#[test]
fn blood_ffi_matches_flat_kernel() {
    for text in [SAMPLE, EDGES] {
        let (refs, reg, want) = run(text);
        let mut got = vec![0xAAu8; want.len()];
        let accepted = ffi::Batch::new(&reg, &refs).decode(text, &mut got).unwrap();
        assert_eq!(got, want);
        let decoded = want
            .chunks(flat::REC)
            .filter(|r| r[0] == 1 || r[0] == 2)
            .count();
        assert_eq!(accepted, decoded);
    }
}

#[cfg(feature = "blood-decode")]
#[test]
fn blood_ffi_reports_a_trap() {
    let (refs, reg, want) = run(SAMPLE);
    let mut out = vec![0u8; want.len()];
    // Spans that point past a truncated text trap inside Blood instead of reading out of bounds.
    assert!(ffi::Batch::new(&reg, &refs)
        .decode(&SAMPLE[..100], &mut out)
        .is_err());
}

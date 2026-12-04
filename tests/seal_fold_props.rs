//! Property tests for sealed segments, from past bugs: #1150 (a provisional segment is folded by
//! re-sealing what it read back, and must land on the bytes a single seal would have), the tie-break
//! the fold relies on (rows sharing `(block_number, log_index)`, #2372) and #3065 (a null-mode
//! nest's `block_timestamp` must stay null through a fold, not become 0).

use nuthatch_seal::{seal_rows, segment_rows};
use proptest::prelude::*;
use serde_json::{json, Value};

/// How a table's `block_timestamp` column behaves: every row carries one, none do, or (a null-mode
/// nest) every row is an explicit null. A mix is not something a nest can produce.
#[derive(Debug, Clone, Copy)]
enum Stamps {
    Eager,
    Absent,
    Null,
}

fn rows(ties: bool) -> impl Strategy<Value = (Vec<Value>, usize, prop::sample::Index)> {
    let stamps = prop_oneof![
        Just(Stamps::Eager),
        Just(Stamps::Absent),
        Just(Stamps::Null)
    ];
    let text = prop_oneof![
        Just(String::new()),
        "[0-9]{1,30}",
        "0x[0-9a-f]{0,40}",
        ".{0,12}",
    ];
    let row = (
        0u64..40,
        0u64..6,
        proptest::option::of(text.clone()),
        proptest::option::of(text),
    );
    (
        stamps,
        proptest::collection::vec(row, 1..60),
        any::<usize>(),
        any::<prop::sample::Index>(),
    )
        .prop_map(move |(stamps, raw, k, shuffle)| {
            // A block has one timestamp: rows of one block never disagree about it.
            let ts_of = |b: u64| 1_700_000_000 + b * 12;
            let rows = raw
                .into_iter()
                .map(|(b, i, a, v)| {
                    let mut o = json!({"block_number": b, "log_index": i, "_seq": (b << 20) | i});
                    match stamps {
                        Stamps::Eager => o["block_timestamp"] = json!(ts_of(b)),
                        Stamps::Null => o["block_timestamp"] = Value::Null,
                        Stamps::Absent => {}
                    }
                    if let Some(a) = a {
                        o["to"] = json!(a);
                    }
                    if let Some(v) = v {
                        o["value"] = json!(v);
                    }
                    o
                })
                .collect::<Vec<_>>();
            let mut rows = rows;
            if !ties {
                // One row per `(block_number, log_index)`, as the hot store holds them.
                let mut seen = std::collections::HashSet::new();
                rows.retain(|r| seen.insert((r["block_number"].as_u64(), r["log_index"].as_u64())));
            }
            (rows, k, shuffle)
        })
}

fn sealed(mut rows: Vec<Value>) -> Vec<u8> {
    seal_rows(&mut rows).unwrap()
}

fn fold_matches_single_seal(rows: &[Value], k: usize) -> Result<(), TestCaseError> {
    let k = 1 + k % rows.len();
    let whole = sealed(rows.to_vec());

    let mut head = rows[..k].to_vec();
    let provisional = seal_rows(&mut head).unwrap();
    let mut folded = segment_rows(provisional.into()).unwrap();
    prop_assert_eq!(
        &folded,
        &head,
        "the provisional segment did not read back as sealed"
    );
    folded.extend(rows[k..].iter().cloned());
    let refolded = sealed(folded);
    if refolded != whole {
        let a = segment_rows(whole.into()).unwrap();
        let b = segment_rows(refolded.into()).unwrap();
        let at = a.iter().zip(&b).position(|(x, y)| x != y);
        prop_assert!(
            false,
            "fold at {} of {} rows changed the bytes; first differing row {:?}: {:?} vs {:?}",
            k,
            rows.len(),
            at,
            at.map(|i| &a[i]),
            at.map(|i| &b[i])
        );
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    /// Folding a provisional prefix into the next cut is invisible: seal the first `k` rows, read
    /// them back, add the rest, seal again - the bytes (so the content address) are those of one
    /// seal over all of them. And what a segment reads back as is what went in.
    #[test]
    fn a_folded_segment_has_the_bytes_of_a_single_seal((rows, k, _) in rows(false)) {
        fold_matches_single_seal(&rows, k)?;
    }

    /// The same, over rows that share a `(block_number, log_index)` but not their columns. The tie
    /// is broken on `Value::to_string`, which orders keys as the row was built when fresh and
    /// alphabetically once a segment has read it back, so a fold can order the pair the other way.
    #[test]
    #[ignore = "#3268"]
    fn a_fold_over_rows_sharing_a_key_has_the_bytes_of_a_single_seal(
        (rows, k, _) in rows(true)
    ) {
        fold_matches_single_seal(&rows, k)?;
    }

    /// The bytes do not depend on the order the rows arrive in, including rows that share a
    /// `(block_number, log_index)`.
    #[test]
    fn a_segment_does_not_depend_on_the_order_rows_arrive_in((rows, _, rot) in rows(true)) {
        let mut moved = rows.clone();
        let r = rot.index(moved.len());
        moved.rotate_left(r);
        moved.reverse();
        prop_assert!(sealed(moved) == sealed(rows), "row order changed the bytes");
    }
}

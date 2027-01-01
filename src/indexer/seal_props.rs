//! Property tests for the backfill's window merge and seal cut, from past bugs: #980/#1015 (a cut
//! is a function of the data, not of the fetch window), #1144 (the refetched tail is merged, not
//! doubled) and the span-cut sentinel (a segment claimed a block past the range it sealed).

use super::*;
use proptest::prelude::*;

/// Rows for blocks `0..per_block.len()`, `per_block[b]` of them in block `b`, in canonical order.
fn rows_of(per_block: &[u8], heavy: &[(usize, u16)]) -> Vec<SealRow> {
    let mut rows = Vec::new();
    for (b, n) in per_block.iter().enumerate() {
        let extra = heavy
            .iter()
            .filter(|(hb, _)| *hb == b)
            .map(|(_, k)| *k as u64)
            .sum::<u64>();
        for i in 0..(*n as u64 + extra) {
            rows.push(SealRow::from_tuple((
                b as u64,
                i,
                format!("{{\"b\":{b},\"i\":{i}}}"),
            )));
        }
    }
    rows
}

/// The backfill loop of production: fetch a block window (refetching the tail), merge, drain what
/// is sealable. Returns every segment `(rows, cut block)` and the unsealed remainder.
fn run(
    rows: &[SealRow],
    last: u64,
    windows: &[u64],
    span: u64,
) -> (Vec<(Vec<String>, u64)>, Vec<String>) {
    let mut buf: Vec<SealRow> = Vec::new();
    let mut segments = Vec::new();
    let mut from = 0u64;
    let mut k = 0usize;
    while from <= last {
        let w = windows[k % windows.len()].max(1);
        k += 1;
        let to = from.saturating_add(w - 1).min(last);
        let fetch_from = overlap_from(from, 0);
        merge_window_rows(
            &mut buf,
            fetch_from,
            rows.iter()
                .filter(|r| r.block >= fetch_from && r.block <= to)
                .cloned(),
        )
        .unwrap();
        from = to + 1;
        drain_all_sealable(&mut buf, tail_hold(to, to >= last), last, span, |r, cut| {
            segments.push((r, cut));
            Ok(())
        })
        .unwrap();
    }
    (segments, drain_sealable(&mut buf))
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]

    /// However the operator tunes `--window`, over any chain shape and any `seal_span`, the segments
    /// are the same rows cut at the same blocks; nothing is lost, doubled or reordered; and no
    /// segment claims a block past the range being sealed.
    #[test]
    fn seal_cuts_are_a_function_of_the_data_whatever_the_windows(
        per_block in proptest::collection::vec(0u8..4, 1..200),
        heavy in proptest::collection::vec((0usize..200, 0u16..9_000), 0..4),
        windows in proptest::collection::vec(1u64..120, 1..5),
        span in prop_oneof![Just(u64::MAX), 1u64..80],
    ) {
        let last = per_block.len() as u64 - 1;
        let rows = rows_of(&per_block, &heavy);
        let (whole, whole_rest) = run(&rows, last, &[last + 1], span);
        let (got, got_rest) = run(&rows, last, &windows, span);
        prop_assert_eq!(&got, &whole, "windows {:?}, span {}", windows, span);
        prop_assert_eq!(&got_rest, &whole_rest);
        for (_, cut) in &got {
            prop_assert!(*cut <= last, "segment claims block {} in a range ending {}", cut, last);
        }
        let all: Vec<String> = got
            .iter()
            .flat_map(|(r, _)| r.iter().cloned())
            .chain(got_rest.iter().cloned())
            .collect();
        let want: Vec<String> = rows.iter().map(|r| r.to_json()).collect();
        prop_assert_eq!(all, want, "rows lost, doubled or reordered");
    }

    /// Refetching overlapping tails, in any amount, leaves the buffer holding each `(block, log)`
    /// row once, in order; and a refetch that answers one key two ways is refused, not resolved.
    #[test]
    fn merging_refetched_tails_holds_each_row_once_in_order(
        per_block in proptest::collection::vec(0u8..5, 1..60),
        windows in proptest::collection::vec(1u64..12, 1..5),
        overlap in 0u64..6,
        poison in any::<proptest::sample::Index>(),
    ) {
        let rows = rows_of(&per_block, &[]);
        let last = per_block.len() as u64 - 1;
        let mut buf: Vec<SealRow> = Vec::new();
        let (mut from, mut k, mut new_total) = (0u64, 0usize, 0u64);
        while from <= last {
            let to = (from + windows[k % windows.len()] - 1).min(last);
            k += 1;
            let fetch_from = from.saturating_sub(overlap);
            let window: Vec<SealRow> = rows
                .iter()
                .filter(|r| r.block >= fetch_from && r.block <= to)
                .cloned()
                .collect();
            new_total += merge_window_rows(&mut buf, fetch_from, window).unwrap();
            from = to + 1;
        }
        prop_assert_eq!(&buf, &rows);
        prop_assert_eq!(new_total as usize, rows.len(), "`new` counts each row once");
        if !rows.is_empty() {
            let mut lie = rows[poison.index(rows.len())].clone();
            lie.json_push(' ');
            prop_assert!(merge_window_rows(&mut buf, lie.block, vec![lie]).is_err());
        }
    }
}

use nuthatch_window::{overlap_from, tail_hold, FETCH_TAIL_OVERLAP};

#[test]
fn the_next_fetch_covers_exactly_the_unsealed_tail() {
    assert_eq!(FETCH_TAIL_OVERLAP, 2);
    for end in 0..=255 {
        for floor in 0..=end {
            let from = overlap_from(end + 1, floor);
            assert_eq!(from, tail_hold(end, false).max(floor));
            assert_eq!(end - from + 1, (end - floor + 1).min(2));
        }
        assert_eq!(tail_hold(end, true), u64::MAX);
    }
}

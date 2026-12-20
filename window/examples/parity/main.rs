mod cases;

use nuthatch_window::{overlap_from, tail_hold};

fn emit(next: u64, start: u64) {
    // Freeze the pre-extraction policy independently of the library constant.
    let from = next.saturating_sub(2).max(start);
    let hold = next.saturating_sub(1);
    assert_eq!(overlap_from(next, start), from);
    assert_eq!(tail_hold(next, false), hold);
    assert_eq!(tail_hold(next, true), u64::MAX);
    println!("{next} {start} {from} {hold} {}", u64::MAX);
}

fn main() {
    cases::run();
}

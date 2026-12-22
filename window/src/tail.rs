/// How many blocks at the end of every fetched window are asked for **again** with the next one
/// (#1144, RFC-0049 §1).
///
/// Every way a provider answers a log range short lands at the *end* of the range: a load-balanced
/// backend a block or two behind the one that answered `latest`, a height the node has finalised but
/// not yet executed (Monad, RFC-0051), an answer truncated under load. All of them answer correctly a
/// moment later. A list is a valid answer, so nothing at fetch time can tell a short one from an
/// empty block - measured 2026-09-04, the header's `logsBloom` cannot either: on mainnet a sparse
/// address tests positive in a quarter of the blocks it has nothing to do with. So the next window
/// starts this many blocks *before* the cursor rather than at it, and rows are keyed by
/// `(block, log_index)`, so the second pass adds what the first missed and duplicates nothing.
///
/// At tip the window is a block or two wide, so this widens the one call the poll already makes and
/// adds none; in backfill it adds two blocks to a window of hundreds. Two covers the two-block skew
/// measured on Alchemy's Monad pool; Monad's three-block execution deferral sits behind a seal depth
/// of eight and never reaches the fetch.
pub const FETCH_TAIL_OVERLAP: u64 = 2;

/// Where a window's fetch starts: `FETCH_TAIL_OVERLAP` blocks before the cursor, never before the
/// range began. The first window of a range has nothing behind it to refetch.
pub fn overlap_from(next: u64, range_from: u64) -> u64 {
    next.saturating_sub(FETCH_TAIL_OVERLAP).max(range_from)
}

/// The first block a later window will ask for again, given this window ended at `w_to`; rows at
/// or past it are not final and must not be sealed yet. Unbounded only once the final pass - the
/// refetch of the range's own last tail - has run, because until then even the range's last block
/// is still owed another answer. Lifting it at the range end instead let a buffer that happened to
/// hold exactly `SEAL_DIRECT_BATCH` rows seal its tail, and the final pass then found nothing to
/// deduplicate against and sealed two rows twice.
pub fn tail_hold(w_to: u64, final_pass_done: bool) -> u64 {
    if final_pass_done {
        u64::MAX
    } else {
        w_to.saturating_sub(FETCH_TAIL_OVERLAP - 1)
    }
}

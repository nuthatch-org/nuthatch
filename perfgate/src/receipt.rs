//! A receipt is one case's committed result; `judge` is the gate.

use serde::{Deserialize, Serialize};

/// How far the instruction count may rise. Allocations may not rise at all.
pub const TOLERANCE_PCT: f64 = 3.0;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub case: String,
    pub instructions: u64,
    /// Calls into the C allocator, reallocations included.
    pub allocations: u64,
    pub output_sha256: String,
    /// Where `instructions` was counted. Counts from another target are not comparable.
    pub target: String,
    pub rustc: String,
    pub valgrind: String,
}

#[derive(Debug, PartialEq)]
pub enum Verdict {
    Pass,
    /// Passes, but the committed count is stale enough to hide a later regression.
    Improved(String),
    Fail(String),
}

pub fn judge(committed: &Receipt, measured: &Receipt) -> Verdict {
    if committed.output_sha256 != measured.output_sha256 {
        return Verdict::Fail(format!(
            "output changed: sha256 {} became {}",
            committed.output_sha256, measured.output_sha256
        ));
    }
    if committed.target != measured.target {
        return Verdict::Fail(format!(
            "receipt was counted on {}, this run on {}",
            committed.target, measured.target
        ));
    }
    // Every case allocates, so a zero is a parser that matched nothing.
    let counts = [committed, measured].map(|r| [r.instructions, r.allocations]);
    if counts.as_flattened().contains(&0) {
        return Verdict::Fail("a count of zero measured nothing".into());
    }
    if measured.allocations > committed.allocations {
        return Verdict::Fail(format!(
            "allocations rose from {} to {}",
            committed.allocations, measured.allocations
        ));
    }
    // The difference first, so a rise of exactly the tolerance does not round up past it.
    let delta = measured.instructions as f64 - committed.instructions as f64;
    let pct = delta * 100.0 / committed.instructions as f64;
    if pct > TOLERANCE_PCT {
        Verdict::Fail(format!(
            "instructions rose {pct:.2}% ({} to {}), over the {TOLERANCE_PCT}% tolerance",
            committed.instructions, measured.instructions
        ))
    } else if pct < -TOLERANCE_PCT {
        Verdict::Improved(format!("{:.2}% fewer instructions", -pct))
    } else if measured.allocations < committed.allocations {
        Verdict::Improved(format!(
            "{} fewer allocations",
            committed.allocations - measured.allocations
        ))
    } else {
        Verdict::Pass
    }
}

/// The total from a callgrind output file.
pub fn parse_callgrind(out: &str) -> Option<u64> {
    out.lines()
        .find_map(|l| l.strip_prefix("totals:"))
        .and_then(|l| l.split_whitespace().next())
        .and_then(|n| n.parse().ok())
}

/// Calls into the C allocator, summed from a callgrind output file. A call one allocator entry
/// point makes to another is not a second allocation.
pub fn parse_allocations(out: &str) -> u64 {
    const ALLOCATORS: [&str; 6] = [
        "malloc",
        "calloc",
        "realloc",
        "memalign",
        "posix_memalign",
        "aligned_alloc",
    ];
    // Callgrind names a function once, as `(id) name`, then by `(id)` alone. `'2` marks recursion.
    let mut names = std::collections::HashMap::new();
    let (mut in_allocator, mut to_allocator, mut total) = (false, false, 0);
    for line in out.lines() {
        if let Some(calls) = line.strip_prefix("calls=") {
            if to_allocator && !in_allocator {
                let n = calls.split_whitespace().next();
                total += n.and_then(|n| n.parse::<u64>().ok()).unwrap_or(0);
            }
            continue;
        }
        let (callee, spec) = match (line.strip_prefix("fn="), line.strip_prefix("cfn=")) {
            (Some(spec), _) => (false, spec),
            (_, Some(spec)) => (true, spec),
            _ => continue,
        };
        let (id, name) = spec.split_once(' ').unwrap_or((spec, ""));
        if !name.is_empty() {
            let base = name.split('\'').next().unwrap_or(name);
            names.insert(id, ALLOCATORS.contains(&base));
        }
        let is_allocator = names.get(id).copied().unwrap_or(false);
        if callee {
            to_allocator = is_allocator;
        } else {
            in_allocator = is_allocator;
        }
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt(instructions: u64) -> Receipt {
        Receipt {
            case: "decode".into(),
            instructions,
            allocations: 10,
            output_sha256: "ab".into(),
            target: "t".into(),
            rustc: "r".into(),
            valgrind: "v".into(),
        }
    }

    #[test]
    fn a_rise_over_tolerance_fails_and_a_fall_is_reported() {
        let base = receipt(1_000);
        assert_eq!(judge(&base, &receipt(1_030)), Verdict::Pass);
        assert!(matches!(judge(&base, &receipt(1_031)), Verdict::Fail(_)));
        assert!(matches!(judge(&base, &receipt(900)), Verdict::Improved(_)));
    }

    #[test]
    fn one_more_allocation_fails_and_one_fewer_is_reported() {
        let base = receipt(1_000);
        let mut other = receipt(1_000);
        other.allocations = 11;
        assert!(matches!(judge(&base, &other), Verdict::Fail(_)));
        other.allocations = 9;
        assert!(matches!(judge(&base, &other), Verdict::Improved(_)));
        other.allocations = 0;
        assert!(matches!(judge(&base, &other), Verdict::Fail(_)));
    }

    #[test]
    fn allocator_calls_are_summed_through_compressed_names() {
        let dump = "fn=(1) work\ncfn=(2) malloc\ncalls=3 0\n16 9\ncfn=(3) free\ncalls=3 0\n\
                    16 9\ncfn=(4) realloc'2\ncalls=2 0\n16 9\nfn=(4)\ncfn=(2)\ncalls=7 0\n\
                    fn=(1)\ncfn=(2)\ncalls=1 0\n";
        assert_eq!(parse_allocations(dump), 6);
    }

    #[test]
    fn changed_output_another_target_or_nothing_counted_fails() {
        let base = receipt(1_000);
        let mut other = receipt(1_000);
        other.output_sha256 = "cd".into();
        assert!(matches!(judge(&base, &other), Verdict::Fail(_)));
        let mut other = receipt(1_000);
        other.target = "u".into();
        assert!(matches!(judge(&base, &other), Verdict::Fail(_)));
        assert!(matches!(judge(&base, &receipt(0)), Verdict::Fail(_)));
    }

    #[test]
    fn the_total_is_read_from_a_callgrind_file() {
        assert_eq!(parse_callgrind("events: Ir\ntotals: 1234\n"), Some(1234));
        assert_eq!(parse_callgrind("events: Ir\n"), None);
    }
}

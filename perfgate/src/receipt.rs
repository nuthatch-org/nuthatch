//! A receipt is one case's committed result; `judge` is the gate.

use serde::{Deserialize, Serialize};

/// How far a count may rise. Allocator and hash-seed noise sit well inside it.
pub const TOLERANCE_PCT: f64 = 2.0;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Receipt {
    pub case: String,
    pub instructions: u64,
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
    Improved(f64),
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
    if committed.instructions == 0 || measured.instructions == 0 {
        return Verdict::Fail("an instruction count of zero measured nothing".into());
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
        Verdict::Improved(-pct)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt(instructions: u64) -> Receipt {
        Receipt {
            case: "decode".into(),
            instructions,
            output_sha256: "ab".into(),
            target: "t".into(),
            rustc: "r".into(),
            valgrind: "v".into(),
        }
    }

    #[test]
    fn a_rise_over_tolerance_fails_and_a_fall_is_reported() {
        let base = receipt(1_000);
        assert_eq!(judge(&base, &receipt(1_020)), Verdict::Pass);
        assert!(matches!(judge(&base, &receipt(1_021)), Verdict::Fail(_)));
        assert!(matches!(judge(&base, &receipt(900)), Verdict::Improved(_)));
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

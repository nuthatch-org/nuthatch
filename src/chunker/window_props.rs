//! Property tests for the adaptive window controller, from past bugs: #458 (a ceiling lowered live
//! must clamp the window itself), #672 (growth bounded by what a provider served whole) and #1170
//! (a lowered ceiling recovers, but only up to the configured one, and a lesson survives re-capping).

use super::*;
use proptest::prelude::*;

#[derive(Debug, Clone)]
enum Op {
    Observed(u64),
    ServedWhole(u64),
    Splitting(u64),
    TooLarge,
    Served(u64),
    SetMax(u64),
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        (0u64..5_000).prop_map(Op::Observed),
        (1u64..200_000).prop_map(Op::ServedWhole),
        (1u64..200_000).prop_map(Op::Splitting),
        Just(Op::TooLarge),
        (1u64..200_000).prop_map(Op::Served),
        (1u64..200_000).prop_map(Op::SetMax),
    ]
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    /// Whatever the controller is told, in any order: the window stays within `[min, ceiling]`, the
    /// ceiling never passes the configured one, and after `observed` with evidence the window is at
    /// most one 4x step past the widest range served whole.
    #[test]
    fn the_window_stays_inside_what_it_has_been_taught(
        initial in 1u64..100_000,
        target in 1u64..5_000,
        min in 1u64..200,
        max in 1u64..200_000,
        ops in proptest::collection::vec(op(), 1..80),
    ) {
        let mut w = AdaptiveWindow::new(initial, target, min, max.max(min));
        for o in &ops {
            match o {
                Op::Observed(n) => {
                    w.observed(*n);
                    if w.served_whole > 0 {
                        prop_assert!(
                            w.window <= w.served_whole.saturating_mul(4).max(w.min),
                            "{:?}: window {} beyond 4x the {} served whole", o, w.window, w.served_whole
                        );
                    }
                }
                Op::ServedWhole(x) => w.served_whole(*x),
                Op::Splitting(x) => w.served_by_splitting(*x),
                Op::TooLarge => w.too_large(),
                Op::Served(x) => w.served(*x),
                Op::SetMax(m) => {
                    w.set_max(*m);
                    prop_assert!(w.window <= w.max.max(w.min), "{:?}: set_max left window {} over ceiling {}", o, w.window, w.max);
                }
            }
            prop_assert!(w.window >= w.min, "{:?}: window {} under min {}", o, w.window, w.min);
            prop_assert!(w.max <= w.hard_max, "{:?}: ceiling {} past configured {}", o, w.max, w.hard_max);
            prop_assert!(w.window <= w.max.max(w.min), "{:?}: window {} over ceiling {}", o, w.window, w.max);
        }
    }

    /// A ceiling lowered by a refusal always climbs back to the configured one given enough clean
    /// windows served at exactly the ceiling, and never past it; re-applying the same cap in
    /// between (the runtime loop does, every iteration) does not undo the lesson.
    #[test]
    fn a_lowered_ceiling_recovers_to_the_configured_one_and_no_further(
        max in 64u64..100_000,
        learned in 1u64..64,
        recap in any::<bool>(),
    ) {
        let mut w = AdaptiveWindow::new(max, 1_000, 1, max);
        w.served_by_splitting(learned);
        prop_assert_eq!(w.ceiling(), learned.max(1));
        if recap {
            w.set_max(max);
            prop_assert_eq!(w.ceiling(), learned.max(1), "re-capping erased the lesson");
        }
        for _ in 0..10_000 {
            if w.ceiling() >= max {
                break;
            }
            let c = w.ceiling();
            for _ in 0..MAX_RECOVERY_STREAK {
                w.served_whole(c);
                if recap {
                    w.set_max(max);
                }
            }
        }
        prop_assert_eq!(w.ceiling(), max, "never recovered");
        w.served_whole(max);
        prop_assert!(w.ceiling() <= max);
    }
}

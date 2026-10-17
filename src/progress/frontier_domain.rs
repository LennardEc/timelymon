//! Exhaustive domains of input frontiers for the tests of the frontier
//! readers (the settled view, the due index's pass decision, the stamp
//! notifier).

use crate::types::TDataTime;
use timely::order::PartialOrder;
use timely::progress::Antichain;

/// Every frontier element with its bounds in `0..=max`: each time point,
/// each interval and each open element.
pub(crate) fn elements_on(max: usize) -> Vec<TDataTime> {
    let mut out = Vec::new();
    for lo in 0..=max {
        out.push(TDataTime::TimePoint(lo));
        out.extend((lo + 1..=max).map(|hi| TDataTime::Interval(lo, hi)));
        out.push(TDataTime::open(lo));
    }
    out
}

/// Every antichain of at most `n` elements on `0..=max` (pairwise not
/// nested), the empty one first and `{Top}` last.
pub(crate) fn antichains(max: usize, n: usize) -> Vec<Antichain<TDataTime>> {
    let els = elements_on(max);
    let apart = |a: &TDataTime, b: &TDataTime| !a.less_equal(b) && !b.less_equal(a);
    let mut sets: Vec<Vec<TDataTime>> = vec![Vec::new()];
    let mut grown = 0;
    for _ in 0..n {
        let from = grown;
        grown = sets.len();
        for s in from..grown {
            // extend by elements after the set's last, so each set is built once
            let start = sets[s].last().map_or(0, |l| els.iter().position(|e| e == l).unwrap() + 1);
            for e in &els[start..] {
                if sets[s].iter().all(|m| apart(m, e)) {
                    let mut next = sets[s].clone();
                    next.push(e.clone());
                    sets.push(next);
                }
            }
        }
    }
    sets.push(vec![TDataTime::Top]);
    sets.into_iter()
        .map(|s| {
            let a = Antichain::from(s.clone());
            assert_eq!(a.len(), s.len(), "{s:?} is not an antichain");
            a
        })
        .collect()
}

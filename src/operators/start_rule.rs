//! Under `--tp-eq-ts` the trace starts at its lowest known time point (see
//! `progress::trace_domain`). An operator that puts verdicts at or before its
//! operand (EVENTUALLY, NEXT, NOT UNTIL) and answers timestamps by the
//! identity gives a time point below that one a timestamp too, but such a
//! time point is not a time point of the trace unless the input names it, or
//! one below it, later. [`StartRule`] holds a verdict there back: it goes out
//! once its time point joins the trace, and is dropped once the time input
//! settles its time point without having named it, after which no line can
//! name it any more.
//!
//! A verdict at or above the lowest known time point goes out at once: it lies
//! at or below its operand's time point, which belongs to the trace, so every
//! time point between the two does too. A held time point is never settled on
//! the time input, so the owed set of an operator that releases only what the
//! time input has settled still covers it until it is resolved.

use std::ops::Range;

use timely::progress::frontier::AntichainRef;

use crate::building_blocks::fast_hash::FastMap;
use crate::core::run::{Run, RunSet};
use crate::progress::settled::{SettledStamp, SettledView};
use crate::progress::trace_domain::TraceDomain;
use crate::types::{TDataTime, Valuation};

/// The verdicts held below the trace's lowest known time point (see the
/// module doc). Without a trace domain (an operator that knows only the
/// timestamps the time messages gave, `Given` or `IdentityInTrace`) it holds
/// nothing and lets every verdict through.
#[derive(Default)]
pub struct StartRule {
    /// Per valuation, the time points of its held verdicts.
    held: FastMap<Valuation, RunSet>,
    /// The time input's settled set, reread at every `resolve`.
    time: SettledView,
    /// The lowest known time point and the time input's settled set the last
    /// `resolve` ran under, and whether a verdict was held since. With
    /// neither changed and nothing new held, every held verdict lies below
    /// the same start and is live in the same set, so `resolve` would change
    /// nothing.
    resolved_start: Option<usize>,
    resolved_time: SettledStamp,
    held_since: bool,
}

impl StartRule {
    pub fn new() -> StartRule {
        StartRule::default()
    }

    /// The verdicts of `tuple` at `vals` that may go out now: under a trace
    /// domain, those at or above its lowest known time point; the ones below
    /// it (all, before anything is named) are held.
    pub fn admit(&mut self, tuple: &Valuation, vals: Vec<Range<usize>>, trace: Option<&TraceDomain>) -> Vec<Range<usize>> {
        let Some(trace) = trace else {
            return vals;
        };
        let start = trace.lowest();
        if start.is_some_and(|lo| vals.iter().all(|r| r.start >= lo || r.is_empty())) {
            return vals;
        }
        let mut out = Vec::with_capacity(vals.len());
        for r in vals.into_iter().filter(|r| !r.is_empty()) {
            let split = start.map_or(r.end, |lo| lo.clamp(r.start, r.end));
            if split > r.start {
                self.held.entry(tuple.clone()).or_default().insert(Run::new(r.start, split - 1));
                self.held_since = true;
            }
            if split < r.end {
                out.push(split..r.end);
            }
        }
        out
    }

    /// After an activation's input: every held verdict whose time point has
    /// joined the trace goes to `out`; every one whose time point the time
    /// input (`time_frontier`) has settled is dropped, since that time point
    /// was not named (it lies below the lowest named one) and cannot be any
    /// more.
    pub fn resolve(
        &mut self,
        trace: Option<&TraceDomain>,
        time_frontier: AntichainRef<'_, TDataTime>,
        mut out: impl FnMut(Valuation, Vec<Range<usize>>),
    ) {
        let Some(trace) = trace else {
            return;
        };
        if self.held.is_empty() {
            return;
        }
        self.time.reread([time_frontier]);
        let start = trace.lowest();
        if !self.held_since && self.resolved_start == start && self.resolved_time.matches(&self.time) {
            return;
        }
        self.held_since = false;
        self.resolved_start = start;
        self.resolved_time.capture(&self.time);
        let time = &self.time;
        self.held.retain(|tuple, runs| {
            let mut joined = Vec::new();
            let mut kept = RunSet::new();
            for &run in runs.as_slice() {
                let below = match start {
                    Some(lo) if run.hi >= lo => {
                        joined.push(run.lo.max(lo)..run.hi + 1);
                        if run.lo >= lo {
                            continue;
                        }
                        Run::new(run.lo, lo - 1)
                    }
                    _ => run,
                };
                keep_live(time, below, &mut kept);
            }
            if !joined.is_empty() {
                out(tuple.clone(), joined);
            }
            *runs = kept;
            !runs.is_empty()
        });
    }

    /// Test builds: every held time point lies under one of `caps`, the
    /// operator's capabilities after its downgrade, so the verdict can still
    /// go out when its time point joins the trace. It holds because a held
    /// time point is live on the time input, and the operators release only
    /// time points that every input, the time input included, has settled.
    pub fn check_held_covered<'a>(&self, caps: impl IntoIterator<Item = &'a TDataTime>) {
        if !cfg!(test) || self.held.is_empty() {
            return;
        }
        let mut covers: Vec<(usize, usize)> = caps.into_iter().filter_map(TDataTime::bounds).collect();
        covers.sort_unstable();
        for (tuple, runs) in &self.held {
            for run in runs.as_slice() {
                let mut x = run.lo;
                for &(lo, hi) in &covers {
                    if lo <= x && x <= hi {
                        x = hi.saturating_add(1);
                    }
                }
                assert!(
                    x > run.hi,
                    "the verdict of {tuple:?} held at {x} lies under no capability of the operator: {covers:?}"
                );
            }
        }
    }
}

/// Adds to `kept` the time points of `run` that are live in `view`: inside a
/// live stretch, or at or above the tail.
fn keep_live(view: &SettledView, run: Run, kept: &mut RunSet) {
    let mut x = run.lo;
    loop {
        if view.tail().is_some_and(|t| t <= x) {
            kept.insert(Run::new(x, run.hi));
            return;
        }
        match view.live_stretches().successor(x) {
            Some(s) if s.lo <= run.hi => {
                let hi = s.hi.min(run.hi);
                kept.insert(Run::new(s.lo.max(x), hi));
                if hi == run.hi {
                    return;
                }
                x = hi + 1;
            }
            _ => {
                if let Some(t) = view.tail().filter(|t| *t <= run.hi) {
                    kept.insert(Run::new(t.max(x), run.hi));
                }
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::StartRule;
    use crate::parser::formula_syntax_tree::Constant;
    use crate::progress::trace_domain::TraceDomain;
    use crate::types::TDataTime;
    use std::ops::Range;
    use timely::progress::Antichain;

    fn v(x: i64) -> Vec<Constant> {
        vec![Constant::Int(x)]
    }

    fn frontier(elements: &[TDataTime]) -> Antichain<TDataTime> {
        let mut a = Antichain::new();
        for e in elements {
            a.insert(e.clone());
        }
        a
    }

    fn lowest_held(rule: &StartRule) -> Option<usize> {
        rule.held.values().filter_map(|runs| runs.as_slice().first().map(|r| r.lo)).min()
    }

    fn resolved(rule: &mut StartRule, trace: &TraceDomain, time: &Antichain<TDataTime>) -> Vec<(Vec<Constant>, Vec<Range<usize>>)> {
        let mut out = Vec::new();
        rule.resolve(Some(trace), time.borrow(), |t, r| out.push((t, r)));
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// A held time point outside every capability is a broken invariant: its
    /// verdict could not go out any more.
    #[test]
    #[should_panic(expected = "held at 5 lies under no capability")]
    fn a_held_time_point_outside_the_capabilities_is_caught() {
        let mut rule = StartRule::new();
        let mut trace = TraceDomain::default();
        trace.name(9);
        assert_eq!(rule.admit(&v(1), vec![3..9], Some(&trace)), Vec::<Range<usize>>::new());
        rule.check_held_covered([TDataTime::covering(3, 4), TDataTime::open(3)].iter());
        rule.check_held_covered([TDataTime::covering(3, 4), TDataTime::open(6)].iter());
    }

    /// Without a trace domain every verdict goes out.
    #[test]
    fn without_a_domain_nothing_is_held() {
        let mut rule = StartRule::new();
        assert_eq!(rule.admit(&v(1), vec![0..5], None), vec![0..5]);
        assert_eq!(lowest_held(&rule), None);
    }

    /// A verdict below the lowest known time point waits; it goes out once
    /// the trace reaches down to it, and is dropped once the time input
    /// settles it without its time point having been named.
    #[test]
    fn held_verdicts_join_the_trace_or_are_dropped() {
        let mut rule = StartRule::new();
        let mut trace = TraceDomain::default();
        // nothing named yet: everything waits
        assert_eq!(rule.admit(&v(1), vec![2..6], Some(&trace)), Vec::<Range<usize>>::new());
        trace.name(5);
        assert_eq!(rule.admit(&v(2), vec![3..4, 6..8], Some(&trace)), vec![6..8]);
        assert_eq!(lowest_held(&rule), Some(2));
        // everything live on the time input: what joined goes out
        let live = frontier(&[TDataTime::open(0)]);
        assert_eq!(resolved(&mut rule, &trace, &live), vec![(v(1), vec![5..6])]);
        // tp 3 is named: 3 and 4 joined
        trace.name(3);
        assert_eq!(resolved(&mut rule, &trace, &live), vec![(v(1), vec![3..5]), (v(2), vec![3..4])]);
        assert_eq!(lowest_held(&rule), Some(2));
        // the time input settles tp 2 (a WATERMARK 3 that named nothing new)
        let settled = frontier(&[TDataTime::open(3)]);
        assert_eq!(resolved(&mut rule, &trace, &settled), vec![]);
        assert_eq!(lowest_held(&rule), None);
        assert_eq!(rule.admit(&v(3), vec![4..6], Some(&trace)), vec![4..6]);
    }

    /// A `resolve` under the start and settled set of the last one, with
    /// nothing held since, finds nothing to do; a verdict held since, a lower
    /// start or a newly settled time point each count.
    #[test]
    fn resolve_acts_on_every_change_since_the_last() {
        let mut rule = StartRule::new();
        let mut trace = TraceDomain::default();
        trace.name(10);
        let stretches = frontier(&[TDataTime::covering(2, 4), TDataTime::open(6)]);
        assert_eq!(rule.admit(&v(1), vec![2..12], Some(&trace)), vec![10..12]);
        assert_eq!(resolved(&mut rule, &trace, &stretches), vec![]);
        assert_eq!(resolved(&mut rule, &trace, &stretches), vec![]);
        assert_eq!(lowest_held(&rule), Some(2));
        // held since, at the settled tp 5: dropped under the same start and set
        assert_eq!(rule.admit(&v(2), vec![5..6], Some(&trace)), Vec::<Range<usize>>::new());
        assert_eq!(resolved(&mut rule, &trace, &stretches), vec![]);
        assert!(!rule.held.contains_key(&v(2)));
        // a lower start
        trace.name(3);
        assert_eq!(resolved(&mut rule, &trace, &stretches), vec![(v(1), vec![3..5, 6..10])]);
        assert_eq!(resolved(&mut rule, &trace, &stretches), vec![]);
        assert_eq!(lowest_held(&rule), Some(2));
        // tp 2 settled
        assert_eq!(resolved(&mut rule, &trace, &frontier(&[TDataTime::open(6)])), vec![]);
        assert_eq!(lowest_held(&rule), None);
    }

    /// Only the time points the time input settled are dropped: a live
    /// stretch below the trace keeps its held verdicts, and so does the open
    /// tail; at the end of the input everything held is dropped.
    #[test]
    fn only_settled_time_points_are_dropped() {
        let mut rule = StartRule::new();
        let mut trace = TraceDomain::default();
        trace.name(20);
        assert_eq!(rule.admit(&v(1), vec![0..20], Some(&trace)), Vec::<Range<usize>>::new());
        let stretches = frontier(&[TDataTime::covering(4, 6), TDataTime::covering(9, 9), TDataTime::open(15)]);
        assert_eq!(resolved(&mut rule, &trace, &stretches), vec![]);
        rule.check_held_covered(stretches.iter());
        trace.name(16);
        assert_eq!(resolved(&mut rule, &trace, &stretches), vec![(v(1), vec![16..20])]);
        trace.name(5);
        assert_eq!(resolved(&mut rule, &trace, &stretches), vec![(v(1), vec![5..7, 9..10, 15..16])]);
        assert_eq!(lowest_held(&rule), Some(4));
        assert_eq!(resolved(&mut rule, &trace, &frontier(&[])), vec![]);
        assert_eq!(lowest_held(&rule), None);
    }
}

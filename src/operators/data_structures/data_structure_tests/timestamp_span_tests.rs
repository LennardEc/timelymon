//! `ObservationSequence::timestamp_spans` and the known time points it reads,
//! exhaustively.
//!
//! Under the store, every set of known time points on 0..=8 with timestamps
//! that step by 0, 1, 2 or 5, inserted in a shuffled order, with and without
//! clean-ups; under the identities every kept-history edge and every named
//! trace. The spans of every range on 0..=11 must partition it, answer every
//! timestamp query alike (`Same`) or by number (`Identity`), and end only
//! where an answer changes or at the kept-history edge. The known time points
//! must be exactly those with their own `Literal`, so that a run of them is an
//! unbroken run of `Literal` segments.

use super::*;
use std::collections::BTreeSet;

struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 33) as usize) % n
    }
}

/// The stores: every subset of known time points on 0..=8, three timestamp
/// patterns each (all equal; steps from {0, 1, 2, 5}; steps from {0, 5}),
/// inserted in a shuffled order, then nothing, a clean-up by time point or a
/// clean-up by timestamp.
fn stores(mut visit: impl FnMut(&mut ObservationSequence, &str)) {
    for mask in 0usize..1 << 9 {
        let known: Vec<usize> = (0..=8).filter(|t| mask >> t & 1 == 1).collect();
        for pattern in 0..3 {
            let mut rng = Lcg((mask as u64) << 8 | pattern as u64 | 1);
            let steps: &[usize] = match pattern {
                0 => &[0],
                1 => &[0, 1, 2, 5],
                _ => &[0, 5],
            };
            let mut ts = vec![0; 9];
            let mut at = rng.below(3);
            for t in 0..=8 {
                ts[t] = at;
                at += steps[rng.below(steps.len())];
            }
            let mut order = known.clone();
            for i in (1..order.len()).rev() {
                order.swap(i, rng.below(i + 1));
            }
            for clean in 0..3 {
                let mut store = ObservationSequence::init();
                for &t in &order {
                    store.insert(t, ts[t]);
                }
                let cut = known.get(rng.below(known.len().max(1))).copied();
                match (clean, cut) {
                    (1, Some(t)) => store.clean_up_tp(t),
                    (2, Some(t)) => store.clean_up_ts(ts[t]),
                    _ => {}
                }
                let ctx = format!("known {known:?} ts {ts:?} order {order:?} clean {clean} at {cut:?}");
                visit(&mut store, &ctx);
            }
        }
    }
}

/// The identities: under `Identity` every kept-history edge on 0..=3; under
/// `IdentityInTrace` every named trace `[L, H]` on 0..=8, named in one
/// message or one time point at a time, with and without a clean-up.
fn identities(mut visit: impl FnMut(&mut ObservationSequence, &str)) {
    for c in 0..=3 {
        let mut seq = ObservationSequence::init_identity();
        if c > 0 {
            seq.clean_up_tp(c);
        }
        visit(&mut seq, &format!("identity, cleaned below {c}"));
    }
    for low in 0..=8 {
        for high in low..=8 {
            for clean in 0..4 {
                let mut seq = ObservationSequence::new(TimestampLookup::IdentityInTrace);
                if clean % 2 == 0 {
                    seq.name(&TimeMessage::identity(low, high));
                } else {
                    for t in low..=high {
                        seq.name(&TimeMessage::identity(t, t));
                    }
                }
                match clean {
                    2 => seq.clean_up_tp((low + high) / 2),
                    3 => seq.clean_up_ts(low + (high - low) / 3),
                    _ => {}
                }
                let ctx = format!("trace [{low}, {high}], clean {clean}, cleaned below {}", seq.cleaned_below);
                visit(&mut seq, &ctx);
            }
        }
    }
    let mut empty = ObservationSequence::new(TimestampLookup::IdentityInTrace);
    visit(&mut empty, "empty trace");
}

/// The spans of every range on 0..=11.
fn assert_spans(seq: &mut ObservationSequence, ctx: &str) {
    for lo in 0..=11 {
        for hi in lo..=11 {
            let spans: Vec<TimestampSpan> = seq.timestamp_spans(lo, hi).collect();
            let ctx = format!("{ctx}, spans of [{lo}, {hi}]: {spans:?}");
            assert_eq!(spans.first().map(|s| s.tps.lo), Some(lo), "{ctx}");
            assert_eq!(spans.last().map(|s| s.tps.hi), Some(hi), "{ctx}");
            for pair in spans.windows(2) {
                assert_eq!(pair[0].tps.hi + 1, pair[1].tps.lo, "{ctx}");
                // maximal: the answers change where a span ends, unless it
                // ends at the kept-history edge
                if pair[1].tps.lo != seq.cleaned_below {
                    assert!(
                        pair[0].shape != pair[1].shape
                            || pair[0].shape == SpanShape::Same
                                && seq.ts_reading(pair[0].tps.hi) != seq.ts_reading(pair[1].tps.lo),
                        "not maximal at {}: {ctx}",
                        pair[1].tps.lo
                    );
                }
            }
            for span in &spans {
                let first = seq.ts_reading(span.tps.lo);
                for tp in span.tps.lo..=span.tps.hi {
                    let reading = seq.ts_reading(tp);
                    match span.shape {
                        SpanShape::Same => assert_eq!(reading, first, "{tp} in {span:?}: {ctx}"),
                        SpanShape::Identity => assert_eq!(
                            reading,
                            (InfinityIntervalsReturn::Literal(tp), Some((tp, tp)), (tp, Some(tp))),
                            "{tp} in {span:?}: {ctx}"
                        ),
                    }
                }
                if seq.lookup() == TimestampLookup::Given {
                    assert_eq!(span.shape, SpanShape::Same, "{ctx}");
                    // a time point without a timestamp is never in a span with a known one
                    let kinds: BTreeSet<bool> = (span.tps.lo..=span.tps.hi)
                        .map(|tp| matches!(seq.interval_at(tp), Literal(t, _) if t == tp))
                        .collect();
                    assert!(kinds.len() == 1, "{span:?} mixes known and unknown time points: {ctx}");
                }
            }
        }
    }
}

#[test]
fn spans_partition_every_range_into_maximal_runs_of_equal_answers() {
    stores(|store, ctx| assert_spans(store, ctx));
    identities(|seq, ctx| assert_spans(seq, ctx));
}

/// After the inserts and the clean-ups of every store, the known time points
/// are exactly the time points with their own `Literal`, and the run of
/// `Literal` segments that holds a `Literal` ends where a linear scan over
/// the segments finds its end, one segment per time point. The identities
/// keep none.
#[test]
fn known_time_points_are_the_literals_of_the_store() {
    stores(|store, ctx| {
        assert_eq!(store.known, known_of(&store.chunks), "{ctx}");
        store.ensure_view();
        let view = store.view();
        for gi in 0..view.len() {
            if let Literal(tp, _) = view.seg(gi) {
                let end = (gi..view.len()).take_while(|i| matches!(view.seg(*i), Literal(..))).last().unwrap();
                let Literal(end_tp, _) = view.seg(end) else { unreachable!() };
                assert_eq!(store.literal_run_end(tp), end_tp, "literal_run_end({tp}): {ctx}");
                assert_eq!(end_tp - tp, end - gi, "the run from {tp} skips a time point: {ctx}");
            }
        }
    });
    identities(|seq, ctx| assert!(seq.known.is_empty(), "{ctx}"));
}

/// A time point without a timestamp between two with equal ones is a span of
/// its own: the offset of its segment equals that of its neighbours.
#[test]
fn a_one_point_gap_between_equal_timestamps_is_its_own_span() {
    let mut store = ObservationSequence::init();
    for t in [0, 1, 2, 4, 5] {
        store.insert(t, 7);
    }
    let spans: Vec<Run> = store.timestamp_spans(0, 8).map(|s| s.tps).collect();
    assert_eq!(spans, [Run::new(0, 2), Run::point(3), Run::new(4, 5), Run::new(6, 8)]);
}

/// Under the identities a range of any length has at most three spans.
#[test]
fn far_ranges_have_at_most_three_spans_under_the_identities() {
    let far = 1_000_000_000_000usize;
    identities(|seq, ctx| {
        let spans: Vec<TimestampSpan> = seq.timestamp_spans(0, far).collect();
        assert!(spans.len() <= 3, "{spans:?}: {ctx}");
        assert_eq!(spans.last().map(|s| s.tps.hi), Some(far), "{ctx}");
    });
    let mut trace = ObservationSequence::new(TimestampLookup::IdentityInTrace);
    trace.name(&TimeMessage::identity(5, far / 2));
    let shapes: Vec<(Run, SpanShape)> = trace.timestamp_spans(0, far).map(|s| (s.tps, s.shape)).collect();
    assert_eq!(
        shapes,
        [(Run::new(0, 4), SpanShape::Same), (Run::new(5, far / 2), SpanShape::Identity), (Run::new(far / 2 + 1, far), SpanShape::Same)]
    );
    // the store without timestamps above the highest known one: one span
    let mut store = ObservationSequence::init();
    store.insert(0, 3);
    let spans: Vec<Run> = store.timestamp_spans(0, far).map(|s| s.tps).collect();
    assert_eq!(spans, [Run::point(0), Run::new(1, far)]);
}

/// A run of `n` equal timestamps is one span, found without walking it.
#[test]
fn an_equal_timestamp_run_is_one_span() {
    let n = 200_000;
    let mut store = ObservationSequence::init();
    for t in 0..n {
        store.insert(t, 42);
    }
    store.insert(n, 43);
    let spans: Vec<Run> = store.timestamp_spans(3, n + 5).map(|s| s.tps).collect();
    assert_eq!(spans, [Run::new(3, n - 1), Run::point(n), Run::new(n + 1, n + 5)]);
}

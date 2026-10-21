use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals;
use crate::operators::data_structures::runs::fold::Pending;
use crate::timeunits::TimeInterval;
use std::cmp::{max, min};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::ops::Range;
use crate::types::{Intervals, Valuation};
use crate::types::Intervals::Interval;
use crate::operators::data_structures::runs::parked::{Parked, StretchBound};
use crate::operators::data_structures::runs::record::{band_span, Band, BetaRecord, Members};

/// Implements `CheckedRuns` for a per-key structure from its subscribers:
/// every subscriber's runs are well-formed, `stretch` saying whether a run's
/// `seq` is the end of its alpha stretch.
macro_rules! impl_checked_subscribers {
    ($t:ty, $stretch:expr) => {
        impl $crate::operators::data_structures::runs::record::CheckedRuns for $t {
            fn check(&self) {
                for s in self.subscribers.values() {
                    s.check($stretch);
                }
            }
        }
    };
}
pub(crate) use impl_checked_subscribers;

/// The runs `band` selects for the alpha or time interval `iv`.
#[inline]
pub fn select<R: BetaRecord>(runs: &[R], band: Band, iv: Intervals) -> Option<Range<usize>> {
    let (lo, hi) = iv.flatten();
    band_span(runs, band, lo, hi).map(|m| m.runs())
}

/// The parked members `band` selects for the alpha or time interval `iv`.
#[inline]
pub fn select_parked(parked: &Parked<StretchBound>, band: Band, iv: Intervals) -> Option<Members> {
    let (lo, hi) = iv.flatten();
    parked.band(band, lo, hi)
}

pub fn _minimum(_min: &mut Option<usize>, val: usize) {
    let new = match _min {
        None => val,
        Some(x) => min(*x, val),
    };
    *_min = Some(new);
}

pub fn _maximum(_max: &mut Option<usize>, val: usize) {
    let new = match _max {
        None => val,
        Some(x) => max(*x, val),
    };
    *_max = Some(new);
}

/// Shared core of every variant's `clean_up`: scan the (tp-ordered) prefix of
/// `satisfactions` for entries that are expired according to `expired` and drop
/// that prefix.
///
/// `expired` is the per-variant cut condition; `new_min_src` selects the field a
/// variant uses to recompute `min_tp` from the new first entry (`.tp` for the
/// 0-variants, `.prev_tp` for the A-variants).
#[inline]
pub fn drain_expired_sats_prefix<S>(
    satisfactions: &mut Vec<S>,
    min_tp_field: &mut Option<usize>,
    mut expired: impl FnMut(&S) -> bool,
    new_min_src: impl Fn(&S) -> usize,
) {
    let mut running_index = 0usize;
    let mut up_opt: Option<usize> = None;
    loop {
        if let Some(sat) = satisfactions.get(running_index) {
            if expired(sat) {
                up_opt = Some(running_index);
            } else {
                break;
            }
        } else {
            break;
        }
        if running_index < satisfactions.len() {
            running_index += 1
        } else {
            break;
        }
    }

    if let Some(up) = up_opt {
        if up + 1 == satisfactions.len() {
            satisfactions.clear();
            *min_tp_field = None;
        } else {
            let _ = satisfactions.drain(..=up);
            if let Some(first) = satisfactions.first() {
                // Exact recompute: anchors ascend across the run list and the
                // drained prefix held the lowest ones, so the first survivor's
                // anchor IS the minimum over the surviving satisfactions.
                // (min-ing with the stale pre-drain value meant min_tp could
                // never rise after GC — S19.) A-shape callers fold their live
                // `parked` minimum back in right after this returns, since
                // min_tp also covers parked entries there.
                *min_tp_field = Some(new_min_src(first));
            }
        }
    }
}

/// Shared subscriber loop of the positive-family `insert_alpha_variant`s.
///
/// For every freshly inserted alpha interval, visits every subscriber, skips it
/// when `relevant` returns `None`, and otherwise applies `update`.
#[inline]
pub fn insert_alpha_subscribers_generic<S, G>(
    subscribers: &mut HashMap<Valuation, S>,
    new_intervals: Vec<Intervals>,
    mut relevant: impl FnMut(&S, Intervals) -> Option<G>,
    mut update: impl FnMut(&mut S, G, Intervals) -> Vec<Range<usize>>,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut results = Vec::new();
    for new_interval in new_intervals {
        for (valuation, sats) in subscribers.iter_mut() {
            let Some(guard) = relevant(sats, new_interval) else {
                continue;
            };
            results.push((valuation.clone(), update(sats, guard, new_interval)));
        }
    }
    results
}

/// Shared negative-family (NegSince/NegUntil) `time_update`: evaluates the
/// variant-specific `compute_sats` on `prev_tp` then on `current_tp` and merges
/// the resulting bounds. Consolidates 4 byte-identical local copies
/// (past_neg_since / future_neg_until x variant_a_b / variant_a_inf).
#[inline]
pub fn time_update_neg<F>(
    prev_tp: usize,
    current_tp: usize,
    extension: AntiIntervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    mut compute_sats: F,
) -> Option<(usize, usize)>
where
    F: FnMut(&mut ObservationSequence, TimeInterval, usize, AntiIntervals) -> Option<(usize, usize)>,
{
    let lower = compute_sats(obs_seq, interval, prev_tp, extension.clone());
    let higher = compute_sats(obs_seq, interval, current_tp, extension);

    match (lower, higher) {
        (Some((ll, _)), Some((_, rr))) => Some((ll, rr)),
        (None, Some((l, r))) | (Some((l, r)), None) => Some((l, r)),
        (None, None) => None,
    }
}

/// Overlap of a satisfaction's sequence span with its output span (0-variants).
#[inline]
pub fn overlap_0(seq_low: usize, seq_high: usize, out_low: usize, out_high: usize) -> Range<usize> {
    let lower = max(seq_low, out_low);
    let upper = min(seq_high, out_high);
    if lower <= upper {
        lower..upper
    } else {
        seq_low..seq_low
    }
}

/// Shared subscriber loop of `update_time_variant` (all positive variants):
/// iterates all subscriber satisfaction sets, applies `update` to each and
/// collects the non-empty results per valuation.
#[inline]
pub fn update_time_subscribers<Sats>(
    subscribers: &mut HashMap<Valuation, Sats>,
    skip: impl Fn(&Sats) -> bool,
    mut update: impl FnMut(&mut Sats) -> Vec<Range<usize>>,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    for (valuation, sats) in subscribers.iter_mut() {
        if skip(sats) {
            continue;
        }
        let res = update(sats);
        if !res.is_empty() {
            result.push((valuation.clone(), res));
        }
    }
    result
}

/// Shared skeleton of the four a-variant `update_time_sats` implementations
/// (past/future x a_b/a_inf). All mode/shape-specific behavior is injected:
/// the relevance queries (`select_sats`, `select_parked` -- the latter gets
/// both the caller's relevant interval and the alpha suffix/prefix interval
/// and picks the one its variant used), unparking, the per-index time update,
/// the grouping of the pending extensions, the fold and the final insert of
/// the unparked betas, a run of them at a time.
#[inline]
pub fn update_time_sats_a_skeleton<Sats, Sat>(
    sats: &mut Sats,
    new_interval_op: Option<Intervals>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_range: &Range<usize>,
    select_sats: impl Fn(&Sats, Intervals) -> Option<Range<usize>>,
    select_parked: impl Fn(&Sats, Intervals, Intervals) -> Option<Members>,
    unpark: impl Fn(&mut Sats, Members, Intervals, TimeInterval, &mut ObservationSequence) -> Vec<Sat>,
    time_update: impl Fn(&mut Sats, TimeInterval, &mut ObservationSequence, usize) -> Option<(usize, usize)>,
    group: impl Fn(&mut Sats, &[Pending]) -> (Vec<Pending>, Vec<Range<usize>>),
    fold: impl Fn(&mut Sats, &[Pending]) -> Vec<Range<usize>>,
    insert_sat: impl Fn(&mut Sats, Sat, &mut ObservationSequence) -> Vec<Range<usize>>,
) -> Vec<Range<usize>> {
    // Bail when the caller found no alpha interval at/after (past) or
    // at/before (future) the arriving tp (get_suffix/get_prefix == None).
    // For PARKED betas this skip is complete -- not just an optimization --
    // under the feeder contract that a tp's timestamp reaches time_input
    // at-or-before the tp's first data tuple (verify.rs run_once feeds ts
    // with the first-arriving tuple per tp; bin/main.rs feeds ts directly
    // before each segment; operators drain time_input before lhs/rhs).
    // Every output candidate of a parked beta lies inside its contiguous
    // alpha reach, so all timestamps needed to decide its window are exact
    // by the time the LAST key event (beta insert or alpha insert) is
    // processed, and that event's own scan unparks and emits. A time event
    // beyond the key's alpha region only carries bounds about tps outside
    // the output range and can never be the sole completer (adjudicated
    // NOT-A-BUG with differential fuzz + adversarial replays, 2026-07-15).
    // If a feeder ever delivers timestamps decoupled from (after) first
    // data, revisit this bail AND the resolved a>0 parked selector in
    // relevant_range_since_a_b, which excludes the beta's own tp.
    let Some(new_interval) = new_interval_op else {
        return Vec::new();
    };
    let relevant_interval = Interval(relevant_range.start, relevant_range.end);
    let range_opt = select_sats(sats, relevant_interval);
    let parked_opt = select_parked(sats, relevant_interval, new_interval);

    if range_opt.is_none() && parked_opt.is_none() {
        return vec![];
    }

    // unpark and insert
    let mut delayed_updates = Vec::new();
    if let Some(members) = parked_opt {
        for sat in unpark(sats, members, new_interval, interval, obs_seq) {
            delayed_updates.push(sat);
        }
    }

    let span = range_opt.unwrap_or(0..0);
    let mut pending_raw = Vec::with_capacity(span.len());
    for index in span {
        if let Some((new_lower, new_upper)) = time_update(sats, interval, obs_seq, index) {
            pending_raw.push(Pending::both(index, new_lower, new_upper));
        }
    }

    if pending_raw.is_empty() && delayed_updates.is_empty() {
        return vec![];
    }
    let (pending, mut grouped) = group(sats, &pending_raw);
    if pending.is_empty() && delayed_updates.is_empty() {
        return grouped;
    }

    let mut results = if !pending.is_empty() {
        fold(sats, &pending)
    } else {
        vec![]
    };
    for update in delayed_updates {
        results.append(&mut insert_sat(sats, update, obs_seq));
    }

    results.append(&mut grouped);
    results
}

#[cfg(test)]
mod compressed_updates_seq_tests {
    use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSatA, PastSatA};
    use crate::operators::data_structures::runs::fold::{group_extensions, Pending};
    use crate::operators::data_structures::runs::rules::{SinceTime, Until};

    // The grouping of time updates is unreachable under the verify harness
    // (time and alpha for a tp always arrive together, so per-run time
    // updates never chain); these tests are the only gate exercising it.

    fn chained() -> Vec<Pending> {
        vec![Pending::both(0, 2, 4), Pending::both(1, 4, 8), Pending::both(2, 8, 12)]
    }

    #[test]
    fn future_grouping_keeps_deepest_seq_not_max() {
        // Future family: seq is the BACKWARD contiguous-alpha anchor
        // (seq <= lowest_out); the merged run must inherit the deepest
        // drained member's (prev_tp, lowest_out, seq) triple. A max-fold
        // (blind copy of the 2026-07-15 past fix) would yield seq = 8 with
        // lowest_out = 2, permanently blocking downward extension via the
        // max(new_low, sat.seq) caps.
        let mut runs = vec![
            FutureSatA { prev_tp: 2, current_tp: 3, seq: 1, lowest_out: 2, highest_out: 3 },
            FutureSatA { prev_tp: 5, current_tp: 6, seq: 5, lowest_out: 5, highest_out: 6 },
            FutureSatA { prev_tp: 9, current_tp: 10, seq: 8, lowest_out: 9, highest_out: 12 },
        ];
        let (pending, gaps) = group_extensions::<_, Until>(&mut runs, &chained());

        assert_eq!(pending, vec![Pending::both(0, 2, 12)]);
        assert_eq!(gaps, vec![4..5, 7..9]);
        assert_eq!(runs.len(), 1);
        let run = &runs[0];
        assert_eq!(
            (run.prev_tp, run.current_tp, run.lowest_out, run.highest_out),
            (2, 10, 2, 12)
        );
        assert_eq!(run.seq, 1, "must keep the deepest member's seq, never a max-fold");
        assert!(run.seq <= run.lowest_out, "future invariant seq <= lowest_out");
    }

    #[test]
    fn past_grouping_max_folds_seq() {
        // Past family (2026-07-15 fix): seq is the FORWARD contiguous-alpha
        // reach; the merged run must carry max over all drained members and
        // the survivor. The largest seq (13) sits on a drained middle member:
        // the pre-fix dead-store code left 12, a plain first-member overwrite
        // would leave 4, a min-fold 4.
        let mut runs = vec![
            PastSatA { prev_tp: 2, current_tp: 3, lowest_out: 2, seq: 4, highest_out: 3 },
            PastSatA { prev_tp: 5, current_tp: 6, lowest_out: 5, seq: 13, highest_out: 6 },
            PastSatA { prev_tp: 9, current_tp: 10, lowest_out: 9, seq: 12, highest_out: 12 },
        ];
        let (pending, gaps) = group_extensions::<_, SinceTime>(&mut runs, &chained());

        assert_eq!(pending, vec![Pending::both(0, 2, 12)]);
        assert_eq!(gaps, vec![4..5, 7..9]);
        assert_eq!(runs.len(), 1);
        let run = &runs[0];
        assert_eq!(
            (run.prev_tp, run.current_tp, run.lowest_out, run.highest_out),
            (2, 10, 2, 12)
        );
        assert_eq!(run.seq, 13, "max-fold over drained members and survivor");
    }
}

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiPartialSequence, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{FutureSats0, FutureSatsA};
use crate::types::{Intervals, Valuation};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA, FutureSeqA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;
use std::cmp::{max, min};
use std::ops::Range;
use crate::core::run::Run;
use crate::operators::data_structures::runs::fold::{fold_extend, insert_run, Pending};
use crate::operators::data_structures::runs::parked::{one_by_one, Parked, Probe, StretchBound};
use crate::operators::data_structures::runs::record::Members;
use crate::operators::data_structures::runs::rules::{NotUntil, Until};
use crate::progress::settled::SettledCut;

/// Shared insert-beta for the negative-Until 0-shape variants (0_b, 0_inf).
#[inline]
pub fn insert_beta_neg_0(
    subscribers: &mut HashMap<Valuation, FutureSats0>,
    tuple: &Valuation,
    tp: usize,
) -> Vec<Range<usize>> {
    let Some(beta) = subscribers.get_mut(tuple) else {
        let p = FutureSats0 {
            satisfactions: vec![FutureSat0 {
                tp,
                seq: 0,
                lowest_out: tp,
                highest_out: tp,
            }],
            min_tp: Some(tp),
            max_tp: Some(tp),
        };
        subscribers.insert(tuple.clone(), p);
        return vec![tp..tp + 1];
    };

    beta.min_tp = min_tp(beta.min_tp, tp);
    beta.max_tp = max_tp(beta.max_tp, tp);
    insert_run::<_, Until>(
        &mut beta.satisfactions,
        FutureSat0 {
            tp,
            seq: 0,
            lowest_out: tp,
            highest_out: tp,
        },
    )
}

/// Shared insert-beta for the negative-Until a-shape variants (a_b, a_inf).
/// Fresh parked entries anchor their alpha-sequence at their own `tp` (no
/// alpha coverage observed yet), matching the positive a-variants'
/// `insert_beta_compute_sat` fallback (`seq = tp` when no adjacent alpha).
#[inline]
pub fn insert_beta_neg_a(
    subscribers: &mut HashMap<Valuation, FutureSatsA>,
    tuple: &Valuation,
    tp: usize,
) -> Vec<Range<usize>> {
    if let Some(beta) = subscribers.get_mut(tuple) {
        beta.min_tp = min_tp(beta.min_tp, tp);
        beta.max_tp = max_tp(beta.max_tp, tp);
        let res = insert_into_park(beta, FutureSeqA { tp, seq: tp });
        res
    } else {
        let mut p = FutureSatsA {
            satisfactions: vec![],
            min_tp: Some(tp),
            max_tp: Some(tp),
            parked: Parked::new(),
        };
        insert_into_park(&mut p, FutureSeqA { tp, seq: tp });
        subscribers.insert(tuple.clone(), p);
        vec![]
    }
}

/// Parks `sat` as a copy before every copy of its time point.
pub fn insert_into_park(sats: &mut FutureSatsA, sat: FutureSeqA) -> Vec<Range<usize>> {
    sats.parked.park(Run::point(sat.tp), StretchBound::At(sat.seq));
    vec![]
}

pub fn overlap_a(
    tp: usize,
    seq_low: usize,
    seq_high: usize,
    out_low: usize,
    out_high: usize,
) -> (Range<usize>, bool) {
    let lower = max(seq_low, out_low);
    let upper = min(seq_high, out_high);
    if lower <= upper && upper < tp {
        (lower..upper, true)
    } else {
        (seq_low..seq_low, false)
    }
}

pub fn generic_time_update_sats<F>(
    sats: &mut FutureSatsA,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
    compute_sat: F,
) -> Option<(usize, usize)>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let sat = sats.satisfactions.get_mut(index)?;

    if sat.prev_tp == sat.current_tp {
        let (new_low, new_up) = compute_sat(obs_seq, interval, sat.current_tp)?;
        let adj_low = max(new_low, sat.seq);
        let adj_up = min(new_up, sat.current_tp);

        let l = (adj_low < sat.lowest_out).then_some(adj_low);
        let r = (adj_up > sat.highest_out).then_some(adj_up);

        return match (l, r) {
            (Some(x), Some(y)) => Some((x, y)),
            (Some(x), None) | (None, Some(x)) => Some((x, x)),
            (None, None) => None,
        };
    }

    let prev_opt = compute_sat(obs_seq, interval, sat.prev_tp);
    let curr_opt = compute_sat(obs_seq, interval, sat.current_tp);

    let compute_bounds = |new_low: usize, new_up: usize| -> (Option<usize>, Option<usize>) {
        let capped_low = new_low.max(sat.seq);
        let l = (capped_low <= sat.current_tp && capped_low < sat.lowest_out).then_some(capped_low);
        let capped_up = new_up.min(sat.current_tp);
        let r = (capped_up <= sat.current_tp && capped_up > sat.highest_out).then_some(capped_up);
        (l, r)
    };

    match (prev_opt, curr_opt) {
        (Some((prev_low, prev_up)), Some((curr_low, curr_up))) => {
            let (ll, lr) = compute_bounds(prev_low, prev_up);
            let (ul, ur) = compute_bounds(curr_low, curr_up);

            let lower = ll.into_iter().chain(lr).min();
            let upper = ul.into_iter().chain(ur).max();

            match (lower, upper) {
                (Some(x), Some(y)) => Some((x, y)),
                (Some(x), None) | (None, Some(x)) => Some((x, x)),
                (None, None) => None,
            }
        }
        (Some((new_low, new_up)), None) | (None, Some((new_low, new_up))) => {
            let (l, r) = compute_bounds(new_low, new_up);
            match (l, r) {
                (Some(x), Some(y)) => Some((x, y)),
                (Some(x), None) | (None, Some(x)) => Some((x, x)),
                (None, None) => None,
            }
        }
        (None, None) => None,
    }
}

pub fn generic_unpark_sats<F>(
    sats: &mut FutureSatsA,
    members: Members,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    compute_sat: F,
) -> Vec<FutureSatA>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let (lower, upper) = new_interval.flatten();
    let placed = sats.parked.release(
        members,
        one_by_one(|tp, bound: &mut StretchBound| {
            let seq = bound.at(tp);
            let connect = tp <= upper || tp == upper + 1 || upper >= seq || upper + 1 == seq;
            let relevant = lower <= seq || tp < upper;
            if !(relevant && connect) {
                return Probe::Waiting;
            }

            // the alpha stretch before the beta starts where the interval
            // starts (at the beta at the latest), also for a beta that stays
            // parked
            let seq = min(tp, lower);
            *bound = StretchBound::At(seq);
            let Some((new_low, new_up)) = compute_sat(obs_seq, interval, tp) else {
                return Probe::Waiting;
            };
            let adj_new_low = max(new_low, seq);
            let adj_new_up = min(new_up, tp);
            let to_high = adj_new_low > new_up || adj_new_up > new_up;
            let to_low = adj_new_low < new_low || adj_new_up < new_low;
            if to_high || to_low {
                return Probe::Waiting;
            }

            Probe::Placed(FutureSatA {
                prev_tp: tp,
                current_tp: tp,
                seq,
                lowest_out: adj_new_low,
                highest_out: adj_new_up,
            })
        }),
    );
    placed.into_iter().map(|(_, sat)| sat).collect()
}

pub fn generic_insert_alpha_sats_update_sat_a<F>(
    sats: &mut FutureSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
    compute_sat: F,
) -> Option<(usize, usize)>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();

    let connects_to_tp = upper + 1 == sat.seq || upper >= sat.seq;
    let relevant = lower < sat.seq || sat.current_tp < upper;
    if !(connects_to_tp && relevant) {
        return None;
    }

    let mut lower_op = None;
    let mut upper_op = None;

    if let Some((new_low, new_up)) = compute_sat(obs_seq, interval, sat.current_tp) {
        sat.seq = min(lower, sat.seq);
        let adj_low = new_low.max(sat.seq);
        let adj_up = new_up.min(sat.current_tp);

        upper_op = (adj_up > sat.highest_out).then_some(adj_up);
        lower_op = (adj_low < sat.lowest_out).then_some(adj_low);
    }

    if sat.prev_tp != sat.current_tp {
        if let Some((new_low, _)) = compute_sat(obs_seq, interval, sat.prev_tp) {
            let adj_low = new_low.max(sat.seq);
            // Improve-only, matching the past-Since a-variants and
            // generic_time_update_sats: a bound already justified by the
            // current_tp computation must not be discarded when the prev_tp
            // computation yields nothing better.
            if adj_low < sat.lowest_out {
                lower_op = Some(adj_low);
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(x)) | (Some(x), None) => Some((x, x)),
        (None, None) => None,
    }
}

/// Time rule for the bounded NOT UNTIL variants. `dead_below` is the first tp
/// whose timestamp reaches ts(frontier_tp) - b (safe_cut_off). A beta still
/// to come lies above the cut, so its window starts at or above that
/// timestamp: no position below `dead_below` can get a verdict again, which
/// is also where the operator holds its output capability. Runs whose output
/// lies below it, parked betas below it (every position they could emit lies
/// at or below their tp, and compute_sats already ran with all of it known)
/// and the alpha positions below it are dead. Returns whether the key then
/// holds nothing: no subscriber and no alpha at or above `dead_below`. The
/// alpha at `dead_below - 1` can survive only as the start of the last run,
/// which holds_no_alpha_above accounts for.
fn clean_up_neg_future_dead_below<S>(
    satisfactions: &mut AntiPartialSequence,
    subscribers: &mut HashMap<Vec<Constant>, S>,
    dead_below: usize,
    mut drain: impl FnMut(&mut S, usize) -> bool,
) -> bool {
    if dead_below == 0 {
        return false;
    }
    subscribers.retain(|_, subs| drain(subs, dead_below));
    satisfactions.clean_up(dead_below - 1);
    subscribers.is_empty() && satisfactions.holds_no_alpha_above(dead_below - 1)
}

#[inline]
pub fn clean_up_neg_future_0(
    satisfactions: &mut AntiPartialSequence,
    subscribers: &mut HashMap<Vec<Constant>, FutureSats0>,
    frontier_tp: usize,
    dead_below: Option<usize>,
) -> CleanUp {
    if let Some(gap_tp) = satisfactions.has_gap(frontier_tp) {
        subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                // Expire on the OUTPUT top, not on `tp` (see FutureSat0). The
                // neg 0-shape merges through the same insert
                // that min-folds `tp`, so it inherits the same hazard: an entry
                // dropped while its emitted output still reaches at or above
                // the gap gets its positions re-derived and re-emitted.
                |beta| beta.highest_out < gap_tp,
                |fs| fs.tp,
            );
            !subs.satisfactions.is_empty()
        });

        satisfactions.clean_up(gap_tp);
    }
    // The sequence always ends in an unbounded NOT-alpha run, so it is never
    // empty, and without a time bound the key must keep its last alpha: a
    // beta arbitrarily far ahead reaches back to it. Only the bounded
    // variants ever let a key go.
    let done = dead_below.map_or(false, |dead_below| {
        clean_up_neg_future_dead_below(satisfactions, subscribers, dead_below, |subs, dead_below| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                |beta| beta.highest_out < dead_below,
                |fs| fs.tp,
            );
            !subs.satisfactions.is_empty()
        })
    });
    if done {
        CleanUp::CleanUp
    } else {
        CleanUp::Keep
    }
}

#[inline]
pub fn clean_up_neg_future_a(
    satisfactions: &mut AntiPartialSequence,
    subscribers: &mut HashMap<Vec<Constant>, FutureSatsA>,
    frontier_tp: usize,
    dead_below: Option<usize>,
) -> CleanUp {
    if let Some(gap_tp) = satisfactions.has_gap(frontier_tp) {
        subscribers.retain(|_, subs| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                |beta| beta.current_tp < gap_tp,
                |fs| fs.prev_tp,
            );
            // Fold the parked minimum back into min_tp (see drain core comment;
            // the parked list ascends by tp) — keeps the operator's min_tp()
            // quick-reject sound for parked entries below the alpha frontier.
            if let Some((tp, _)) = subs.parked.first() {
                subs.min_tp = Some(subs.min_tp.map_or(tp, |m| m.min(tp)));
            }
            !subs.satisfactions.is_empty() || !subs.parked.is_empty()
        });

        satisfactions.clean_up(gap_tp);
    }
    // See clean_up_neg_future_0: only the bounded variants let a key go.
    let done = dead_below.map_or(false, |dead_below| {
        clean_up_neg_future_dead_below(satisfactions, subscribers, dead_below, |subs, dead_below| {
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                |beta| beta.highest_out < dead_below,
                |fs| fs.prev_tp,
            );
            let parked_before = subs.parked.len();
            subs.parked.drop_dead(one_by_one(|tp, _| if tp >= dead_below { Probe::<()>::Waiting } else { Probe::Dead }));
            if subs.parked.len() != parked_before {
                subs.min_tp = subs.exact_min_tp();
            } else if let Some((tp, _)) = subs.parked.first() {
                subs.min_tp = Some(subs.min_tp.map_or(tp, |m| m.min(tp)));
            }
            !subs.satisfactions.is_empty() || !subs.parked.is_empty()
        })
    });
    if done {
        CleanUp::CleanUp
    } else {
        CleanUp::Keep
    }
}

/// Shared negative-Until compute_beta for the 0-lower-bound variants (0_b / 0_inf).
/// `make_update` maps (beta tp, alpha anti-interval) to the run's new
/// lowest output (0_b: capped by the time window; 0_inf: the start of the
/// anti-interval).
pub(crate) fn compute_beta_neg_0<F>(
    subscribers: &mut HashMap<Vec<Constant>, FutureSats0>,
    alpha_sats: &mut AntiPartialSequence,
    cut: &SettledCut,
    cursor: Option<&mut usize>,
    mut make_update: F,
) -> Vec<(Valuation, Vec<Range<usize>>)>
where
    F: FnMut(usize, AntiIntervals) -> Option<usize>,
{
    // Frontier-finality scan cursor (0_inf only; 0_b passes None because its
    // make_update consults obs_seq, whose answers refine over time). The
    // future query future_from_to(b.tp) depends only on the run low bound of
    // the anti-run containing tp; alpha holes below the frontier are
    // permanent, so once an entry with tp < F has been processed its query
    // result is frozen and re-processing is a strict no-op (new_lowest >=
    // lowest_out, no adjacent pred to merge, no emission). The prefix with
    // tp < cursor can therefore be skipped verbatim; dropping its no-op
    // updates leaves the fold's emissions unchanged because a future fold
    // applies every pending extension in turn and a no-op swallows nothing.
    let skip_below = cursor.as_ref().map_or(0, |c| **c);
    let mut result = Vec::new();
    for (tuple, beta) in subscribers.iter_mut() {
        let mut updates = Vec::new();
        // Entries are sorted by tp; resume after the frozen prefix (VALUE
        // cursor + partition_point: immune to index shifts from merges and
        // cleanup drains). enumerate().skip keeps absolute indices.
        let start = beta.satisfactions.partition_point(|b| b.tp < skip_below);
        for (index, b) in beta.satisfactions.iter().enumerate().skip(start) {
            // PER-RECORD gate on the evidence BELOW the record. A beta at b.tp
            // satisfies an anchor i < b.tp when alpha is absent on [i, b.tp):
            // its own position is irrelevant (future_from_to already skips an
            // alpha there), but every position the run reaches down to must be
            // settled, or an alpha arriving there later would have cut it.
            // Reading only below `settled_down_from(b.tp)` gives both: the
            // record is admitted while its own position is still live (its
            // claim need not have arrived, the limit does not wait for it), and
            // a live island below it bounds the run instead of being read as
            // alpha-free. The tail's first time-point can still be a record,
            // so the scan stops only above it.
            if b.tp > cut.scan_end() {
                break;
            }
            let low = cut.settled_down_from(b.tp);
            if low < b.tp {
                if let Some(intervals) = alpha_sats.future_from_to(b.tp) {
                    if let Some(new_low) = make_update(b.tp, intervals.clamp_lower(low)) {
                        updates.push(Pending::down(index, new_low));
                    }
                }
            }
        }
        let res = fold_extend::<_, NotUntil>(&mut beta.satisfactions, &updates).emitted;
        if !res.is_empty() {
            result.push((tuple.clone(), res));
        }
    }
    if let Some(c) = cursor {
        // PERMANENT skip cursor: only below the lowest LIVE time-point, since
        // an entry capped at an island resumes once that island clears.
        *c = max(*c, cut.floor());
    }
    result
}

#[cfg(test)]
mod merge_update_tests {
    use super::*;

    fn sat(tp: usize, seq: usize, lowest_out: usize, highest_out: usize) -> FutureSat0 {
        FutureSat0 { tp, seq, lowest_out, highest_out }
    }

    fn sats(v: Vec<FutureSat0>) -> FutureSats0 {
        FutureSats0 { satisfactions: v, min_tp: None, max_tp: None }
    }

    // A time update reaching into the deepest of several bridged runs: the merged
    // run must keep the deepest run's bottom and its (tp, seq) anchor pair, and
    // emit exactly the gaps between the bridged runs — nothing twice, nothing
    // inverted.
    #[test]
    fn multi_pred_merge_extension_inside_deepest() {
        let mut s = sats(vec![sat(1, 1, 2, 3), sat(6, 6, 6, 7), sat(10, 9, 10, 12)]);
        let res = fold_extend::<_, Until>(&mut s.satisfactions, &[Pending::down(2, 3)]).emitted;
        assert_eq!(res, vec![8..10, 4..6]);
        assert_eq!(s.satisfactions.len(), 1);
        let m = &s.satisfactions[0];
        assert_eq!((m.tp, m.seq, m.lowest_out, m.highest_out), (1, 1, 2, 12));
    }

    // Extension below every bridged run: the bottom extends to new_lowest, the
    // anchors still come from the deepest run.
    #[test]
    fn multi_pred_merge_extension_below_all() {
        let mut s = sats(vec![sat(1, 1, 2, 3), sat(6, 6, 6, 7), sat(10, 9, 10, 12)]);
        let res = fold_extend::<_, Until>(&mut s.satisfactions, &[Pending::down(2, 0)]).emitted;
        assert_eq!(res, vec![8..10, 4..6, 0..2]);
        let m = &s.satisfactions[0];
        assert_eq!((m.tp, m.seq, m.lowest_out, m.highest_out), (1, 1, 0, 12));
    }
}

use crate::operators::data_structures::observation_sequence::{window_offsets, ObservationSequence};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiPartialSequence, AntiSatisfactionDs};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{drain_expired_sats_prefix, time_update_neg};
use crate::operators::data_structures::types::CleanUp;
use crate::parser::formula_syntax_tree::Constant;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{FutureSats0, FutureSatsA};
use crate::types::{Intervals, Valuation};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA};
use crate::timeunits::TimeInterval;
use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::runs::range_insert::{insert_released, Placement};
use crate::operators::data_structures::runs::fold::{fold_extend, Pending};
use crate::operators::data_structures::runs::parked::{alike_answers, before_cuts, one_by_one, ParkedRun, Probe, StretchBound};
use crate::operators::data_structures::runs::record::Members;
use crate::operators::data_structures::runs::rules::{NotUntil, Until};
use crate::progress::settled::SettledCut;

/// A beta of a NOT UNTIL subscriber whose window starts at 0 holds the
/// record of its own position; the negations keep no alpha stretch in their
/// records (`seq` 0).
pub(crate) fn negated_beta_0(tp: usize) -> Placement<FutureSat0, ()> {
    Placement::Places(FutureSat0 { tp, seq: 0, lowest_out: tp, highest_out: tp })
}

/// A beta of a NOT UNTIL subscriber whose window starts above 0 parks, the
/// start of its alpha stretch at its own time point: no alpha coverage is
/// observed yet, as for the positive windows' records when no alpha is
/// adjacent.
pub(crate) fn negated_beta_a(tp: usize) -> Placement<FutureSatA, StretchBound> {
    Placement::Parks(StretchBound::At(tp))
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

/// The record of the parked beta at `tp` whose alpha stretch starts at
/// `seq`, as an unpark places it and as a conversion makes it: its positions
/// from the first that both its window and the stretch reach up to the last
/// that both the beta and its window reach; `None` when they do not fit in
/// the window, or when the stretch starts above the beta. `compute_sat`
/// gives the window.
pub(crate) fn unparked_record<F>(
    tp: usize,
    seq: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    compute_sat: F,
) -> Option<FutureSatA>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let (new_low, new_up) = compute_sat(obs_seq, interval, tp)?;
    let adj_low = max(new_low, seq);
    let adj_up = min(new_up, tp);
    // a stretch that starts above the beta gives it no position; an unpark
    // starts the stretch at the beta at the latest
    if adj_low > new_up || adj_up < new_low || adj_low > adj_up {
        return None;
    }
    Some(FutureSatA {
        prev_tp: tp,
        current_tp: tp,
        seq,
        lowest_out: adj_low,
        highest_out: adj_up,
    })
}

/// What the alpha stretch `[lower, upper]` makes of the parked beta at `tp`
/// whose bound is `bound`: it stays as it is unless the beta's alpha stretch
/// connects to it and it is relevant to the beta; then the beta's stretch
/// starts where the interval starts (at the beta at the latest), also for a
/// beta that stays parked, and the beta is placed when its record fits
/// (`unparked_record`).
pub(crate) fn unpark_answer<F>(
    tp: usize,
    bound: &mut StretchBound,
    (lower, upper): (usize, usize),
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    compute_sat: F,
) -> Probe<()>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let seq = bound.at(tp);
    let connect = tp <= upper || tp == upper + 1 || upper >= seq || upper + 1 == seq;
    let relevant = lower <= seq || tp < upper;
    if !(relevant && connect) {
        return Probe::Waiting;
    }
    let seq = min(tp, lower);
    *bound = StretchBound::At(seq);
    match unparked_record(tp, seq, interval, obs_seq, compute_sat) {
        Some(_) => Probe::Placed(()),
        None => Probe::Waiting,
    }
}

/// The parked betas `members` that the alpha stretch `new_interval` places
/// leave the list (`unpark_answer`), an alike run at a time: a run's members
/// answer alike between the time points where their connection to the
/// stretch, their relevance and the start of their stretch change, inside a
/// piece of their window's timestamps, where the members that are placed come
/// last. Returns the placed members, in list order, with the bound their
/// records read.
pub fn generic_unpark_sats<F>(
    sats: &mut FutureSatsA,
    members: Members,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    compute_sat: F,
) -> Vec<ParkedRun<StretchBound>>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let (lower, upper) = new_interval.flatten();
    let cuts = [upper, upper.saturating_add(2), lower];
    let offsets = window_offsets(interval, Future);
    let placed = sats.parked.release(members, |rest, bound| {
        let end = before_cuts(rest.lo, obs_seq.window_piece_end(rest.lo, rest.hi, &offsets), &cuts);
        alike_answers(rest.lo, end, bound, |tp, bound| unpark_answer(tp, bound, (lower, upper), interval, obs_seq, &compute_sat))
    });
    placed.into_iter().map(|(run, ())| run).collect()
}

/// The parked betas `run` that an alpha stretch placed go into the
/// subscriber's run list, each with its record (`unparked_record`).
pub fn generic_insert_unparked<F>(
    sats: &mut FutureSatsA,
    run: ParkedRun<StretchBound>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    compute_sat: F,
) -> Vec<Range<usize>>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    insert_released::<_, Until>(&mut sats.satisfactions, run, &window_offsets(interval, Future), obs_seq, |tp, seq, obs| {
        unparked_record(tp, seq, interval, obs, &compute_sat).expect("a placed beta's record fits its window")
    })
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
            // the parked list ascends by tp) — keeps the key's slot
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

/// The update pass of a NOT UNTIL subscriber whose window starts above 0
/// (a_b / a_inf): the extension of each of its `records`, in order, while
/// the record's lower end lies at or below the cut's scan end. Below, a
/// record reaches down as the stretch below it settles. Above, the window of
/// its last beta ends where `compute_sats` reads it under the timestamps
/// known now: while the beta's timestamp, or one the window's end reads, is
/// unknown, the window is read as narrow as they allow, and the record
/// reaches up as they arrive.
pub(crate) fn negated_record_updates(
    records: &[FutureSatA],
    evidence: &mut AntiPartialSequence,
    interval: TimeInterval,
    cut: &SettledCut,
    obs_seq: &mut ObservationSequence,
    compute_sats: fn(&mut ObservationSequence, TimeInterval, usize, AntiIntervals) -> Option<(usize, usize)>,
) -> Vec<Pending> {
    let mut updates = Vec::new();
    for (index, b) in records.iter().enumerate() {
        let lower = min(b.prev_tp, b.lowest_out);
        if lower > cut.scan_end() {
            break;
        }
        let low = cut.settled_down_from(lower);
        let down = if low < lower {
            evidence.future_from_to(lower).and_then(|intervals| {
                time_update_neg(b.prev_tp, b.current_tp, intervals.clamp_lower(low), interval, obs_seq, compute_sats)
            })
        } else {
            None
        };
        let up = evidence
            .future_from_to(b.current_tp)
            .and_then(|intervals| {
                let low = cut.settled_down_from(b.current_tp);
                compute_sats(obs_seq, interval, b.current_tp, intervals.clamp_lower(low))
            })
            .map(|(_, high)| high)
            .filter(|&high| high > b.highest_out);
        match (down, up) {
            (Some((new_low, new_high)), up) => {
                updates.push(Pending::both(index, new_low, up.map_or(new_high, |up| up.max(new_high))))
            }
            (None, Some(high)) => updates.push(Pending::both(index, b.lowest_out, high)),
            (None, None) => {}
        }
    }
    updates
}

#[cfg(test)]
mod merge_update_tests {
    use super::*;
    use crate::operators::data_structures::runs::rules::Until;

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

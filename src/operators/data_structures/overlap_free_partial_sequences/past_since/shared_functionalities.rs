use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::PastSatsA;
use crate::operators::data_structures::runs::fold::{fold_extend, Pending};
use crate::operators::data_structures::runs::rules::Since;
use crate::types::Intervals;
use crate::operators::data_structures::observation_sequence::{window_offsets, ObservationSequence};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA};
use crate::timeunits::TimeInterval;
use crate::types::Intervals::{Interval, Literal};
use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{select, select_parked};
use crate::operators::data_structures::runs::parked::{alike_answers, before_cuts, ParkedRun, Probe, StretchBound};
use crate::operators::data_structures::runs::range_insert::{insert_released, Placement};
use crate::operators::data_structures::runs::record::{Band, Members};

/// Drops the alpha positions no verdict can still use. A retained beta at tp j
/// uses only the alpha run above j, and every beta that can still arrive lies
/// above the cut and uses only alpha above itself. So everything at or below
/// min(oldest retained beta - 1, cut) is dead, also when no beta is retained
/// or every retained one lies above the cut: without that, a key that only
/// ever saw alpha facts kept its whole alpha sequence and was never removed.
/// `oldest_beta` is usize::MAX when no beta is retained.
pub fn trim_dead_alpha(satisfactions: &mut PartialSequence, oldest_beta: usize, cut: usize) {
    if oldest_beta == 0 {
        return;
    }
    satisfactions.clean_up((oldest_beta - 1).min(cut));
}

pub fn insert_beta_relevant_sequence(beta_alpha: &PartialSequence, tp: usize) -> Intervals {
    match beta_alpha.get_seq_suffix(tp) {
        None => Literal(tp),
        Some(intervals) => match intervals {
            Literal(a) => {
                if a + 1 == tp {
                    Interval(tp, a)
                } else {
                    Literal(tp)
                }
            }
            Interval(a, b) => {
                if tp + 1 < a || tp >= b {
                    Literal(tp)
                } else {
                    Interval(tp, b)
                }
            }
        },
    }
}

pub fn init_sat_0(tp: usize, lowest_out: usize, seq: usize, highest_out: usize) -> PastSat0 {
    PastSat0 {
        tp,
        lowest_out,
        seq,
        highest_out,
    }
}

pub fn init_sat_a(tp: usize, lowest_out: usize, seq: usize, highest_out: usize) -> PastSatA {
    PastSatA {
        prev_tp: tp,
        current_tp: tp,
        lowest_out,
        seq,
        highest_out,
    }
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
    if lower <= upper && lower > tp {
        (lower..upper, true)
    } else {
        (seq_low..seq_low, false)
    }
}

/// What the per-point insert does with the beta whose record `sat` the
/// a-shape variants computed: a record whose positions meet the alpha stretch
/// after the beta (`init`) goes into the run list; otherwise the beta parks
/// with the end of that alpha stretch.
pub(crate) fn placement_a(sat: PastSatA, init: bool) -> Placement<PastSatA, StretchBound> {
    if init {
        Placement::Places(sat)
    } else {
        Placement::Parks(StretchBound::At(sat.seq))
    }
}

/// What the alpha stretch `[lower, upper]` makes of the parked beta at `tp`
/// whose bound is `bound`: it stays as it is unless the beta's alpha stretch
/// connects to it and the stretch concerns the beta (`relevant`); then the
/// beta's stretch reaches `upper` at least, also for a beta that stays
/// parked, and the beta is placed when its record fits (`record`).
pub(crate) fn unpark_answer<R>(
    tp: usize,
    bound: &mut StretchBound,
    (lower, upper): (usize, usize),
    relevant: bool,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    record: &R,
) -> Probe<()>
where
    R: Fn(usize, usize, TimeInterval, &mut ObservationSequence) -> Option<PastSatA>,
{
    let seq = bound.at(tp);
    // A stretch that does not connect must never fold into `seq`: that would
    // make the alphas reach across a gap. A stretch entirely below the
    // recorded reach (`seq > upper`) tells nothing new; letting it through
    // for a parked beta with tp < seq made runs whose highest output lies
    // below their lowest, and the next time update emitted from there on,
    // below the window's start (verdicts at and before the beta's own time
    // point that do not hold). `seq == upper` is still taken, so that a later
    // timestamp can still open the window for this beta.
    let not_connect = (seq < lower && seq + 1 != lower) || seq > upper;
    if !relevant || not_connect {
        return Probe::Waiting;
    }
    let seq = max(upper, seq);
    *bound = StretchBound::At(seq);
    match record(tp, seq, interval, obs_seq) {
        Some(_) => Probe::Placed(()),
        None => Probe::Waiting,
    }
}

/// The parked betas `members` that the alpha stretch `new_interval` places
/// leave the list (`unpark_answer`), an alike run at a time: a run's members
/// answer alike between the time points `cuts`, where their connection to
/// the stretch and whether it concerns them (`relevant`) change, inside a
/// piece of their window's timestamps, where the members that are placed
/// come first. `record` gives the record of a placed beta (`unparked_record`
/// of the variant). Returns the placed members, in list order, with the bound
/// their records read.
pub(crate) fn generic_unpark_sats<R>(
    sats: &mut PastSatsA,
    members: Members,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    cuts: &[usize],
    relevant: impl Fn(usize) -> bool,
    record: R,
) -> Vec<ParkedRun<StretchBound>>
where
    R: Fn(usize, usize, TimeInterval, &mut ObservationSequence) -> Option<PastSatA>,
{
    let (lower, upper) = new_interval.flatten();
    let offsets = window_offsets(interval, Past);
    let placed = sats.parked.release(members, |rest, bound| {
        let end = before_cuts(rest.lo, obs_seq.window_piece_end(rest.lo, rest.hi, &offsets), cuts);
        alike_answers(rest.lo, end, bound, |tp, bound| {
            unpark_answer(tp, bound, (lower, upper), relevant(tp), interval, obs_seq, &record)
        })
    });
    placed.into_iter().map(|(run, ())| run).collect()
}

/// The parked betas `run` that an alpha stretch placed go into the
/// subscriber's run list, each with the record `record` gives it
/// (`unparked_record` of the variant).
pub(crate) fn generic_insert_unparked<R>(
    sats: &mut PastSatsA,
    run: ParkedRun<StretchBound>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    record: R,
) -> Vec<Range<usize>>
where
    R: Fn(usize, usize, TimeInterval, &mut ObservationSequence) -> Option<PastSatA>,
{
    insert_released::<_, Since>(&mut sats.satisfactions, run, &window_offsets(interval, Past), obs_seq, |tp, seq, obs| {
        record(tp, seq, interval, obs).expect("a placed beta's record fits its window")
    })
}

/// Shared alpha-insert update for the past a-family variants (`a_b` / `a_inf`).
/// The two former copies were byte-identical apart from which band selects
/// the runs and the parked betas and which file-local `unpark_sats` /
/// `insert_alpha_sats_update_sat` they used; those are parameters. The
/// parked betas the stretch places go into the runs first (`insert_unparked`,
/// a run of them at a time), then the runs the band selects take the
/// stretch.
#[inline]
pub fn insert_alpha_sats_update_a_generic(
    sats: &mut PastSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    band: Band,
    unpark_sats: fn(
        &mut PastSatsA,
        Members,
        Intervals,
        TimeInterval,
        &mut ObservationSequence,
    ) -> Vec<ParkedRun<StretchBound>>,
    insert_unparked: fn(&mut PastSatsA, ParkedRun<StretchBound>, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    update_sat: fn(
        &mut PastSatsA,
        Intervals,
        TimeInterval,
        &mut ObservationSequence,
        usize,
    ) -> Option<(usize, usize)>,
) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    if let Some(members) = select_parked(&sats.parked, band, new_interval) {
        for run in unpark_sats(sats, members, new_interval, interval, obs_seq) {
            res.append(&mut insert_unparked(sats, run, interval, obs_seq));
        }
    }

    let Some(span) = select(&sats.satisfactions, band, new_interval) else {
        return res;
    };
    let mut pending = Vec::with_capacity(span.len());
    for index in span {
        if let Some((new_lower, new_upper)) =
            update_sat(sats, new_interval, interval, obs_seq, index)
        {
            pending.push(Pending::both(index, new_lower, new_upper));
        }
    }

    if pending.is_empty() {
        return res;
    }

    let mut results = fold_extend::<_, Since>(&mut sats.satisfactions, &pending).emitted;
    results.append(&mut res);
    results
}

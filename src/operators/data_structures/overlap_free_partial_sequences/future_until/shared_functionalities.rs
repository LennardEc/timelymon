use crate::operators::data_structures::runs::fold::{fold_extend, Pending};
use crate::operators::data_structures::runs::rules::Until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::types::{Intervals, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::observation_sequence::{window_offsets, ObservationSequence};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA, FutureSeqA};
use crate::timeunits::TimeInterval;
use crate::types::Intervals::{Interval, Literal};
use std::cmp::min;
use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{select, select_parked};
use crate::operators::data_structures::runs::parked::{alike_answers, ParkedRun, Probe, StretchBound};
use crate::operators::data_structures::runs::range_insert::Placement;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_functions::{generic_insert_unparked, unparked_record};
use crate::operators::data_structures::runs::record::{Band, Members};
use crate::operators::future_temporal::until_due::{parked_resolution, settled_alike_end};
use crate::progress::settled::SettledCut;
use crate::core::run::Run;

pub fn insert_beta_relevant_sequence(beta_alpha: &PartialSequence, tp: usize) -> Intervals {
    match beta_alpha.get_seq_prefix(tp) {
        None => Literal(tp),
        Some(intervals) => match intervals {
            Literal(a) => {
                if a == tp {
                    Literal(tp)
                } else {
                    if a + 1 == tp {
                        Interval(a, tp)
                    } else {
                        Literal(tp)
                    }
                }
            }
            Interval(a, b) => {
                if tp == b || (b + 1) == tp {
                    Interval(a, tp)
                } else {
                    Literal(tp)
                }
            }
        },
    }
}

pub fn init_sat_0(tp: usize, seq: usize, lowest_out: usize, highest_out: usize) -> FutureSat0 {
    FutureSat0 {
        tp,
        seq,
        lowest_out,
        highest_out,
    }
}

pub fn init_sat_a(tp: usize, seq: usize, lowest_out: usize, highest_out: usize) -> FutureSatA {
    FutureSatA {
        prev_tp: tp,
        current_tp: tp,
        seq,
        lowest_out,
        highest_out,
    }
}

/// What the per-point insert does with the beta whose record `sat` the
/// a-shape variants computed: a record whose positions meet the alpha stretch
/// before the beta (`init`) goes into the run list; otherwise the beta parks
/// with the start of that alpha stretch.
pub(crate) fn placement_a(sat: FutureSatA, init: bool) -> Placement<FutureSatA, StretchBound> {
    if init {
        Placement::Places(sat)
    } else {
        Placement::Parks(StretchBound::At(sat.seq))
    }
}

/// Shared alpha-insert update for the future a-family variants (`a_b` / `a_inf`).
/// The two former copies were byte-identical apart from which band selects
/// the runs and the parked betas and which file-local `unpark_sats` /
/// `insert_alpha_sats_update_sat` they used; those are parameters. The
/// parked betas the stretch places go into the runs first (`insert_unparked`,
/// a run of them at a time), then the runs the band selects take the
/// stretch.
#[inline]
pub fn insert_alpha_sats_update_a_generic(
    sats: &mut FutureSatsA,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    band: Band,
    unpark_sats: fn(
        &mut FutureSatsA,
        Members,
        Intervals,
        TimeInterval,
        &mut ObservationSequence,
    ) -> Vec<ParkedRun<StretchBound>>,
    insert_unparked: fn(&mut FutureSatsA, ParkedRun<StretchBound>, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    update_sat: fn(
        &mut FutureSatsA,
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

    let mut results = fold_extend::<_, Until>(&mut sats.satisfactions, &pending).emitted;
    results.append(&mut res);
    results
}

/// End-of-stream conversion of parked betas, shared by the positive Until
/// a-variants (a_b / a_inf differ only in `compute_sat`). Called exactly once,
/// when every input frontier of the operator is empty: the ObservationSequence
/// is final, so a parked beta that is resolvable now will never be revisited
/// by a later alpha- or time-input unpark. Each convertible entry gets the
/// record an unpark gives it (`unparked_record`) and is inserted via
/// the run insert, so ranges already emitted mid-stream are not
/// emitted again. Unresolvable entries (no adjacent alpha run, window below
/// the run) produce no verdicts and stay parked; the caller drops the state
/// right afterwards. The entries are answered an alike run at a time
/// (`converts_alike`), and the converted ones go in a run at a time.
pub fn flush_parked_a_generic<F>(
    satisfactions: &PartialSequence,
    subscribers: &mut HashMap<Valuation, FutureSatsA>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    compute_sat: F,
) -> Vec<(Valuation, Vec<Range<usize>>)>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let mut result = Vec::new();
    for (tuple, subs) in subscribers.iter_mut() {
        let Some(every) = subs.parked.within(0, usize::MAX) else {
            continue;
        };
        // a beta that does not convert stays, with the start of its alpha
        // stretch as the conversion re-anchored it
        let converted = subs.parked.release(every, |rest, bound| {
            let end = converts_alike(satisfactions, rest, interval, obs_seq);
            alike_answers(rest.lo, end, bound, |tp, bound| {
                match convert_parked(satisfactions, interval, obs_seq, &compute_sat, FutureSeqA { tp, seq: bound.at(tp) }) {
                    Ok(run) => {
                        *bound = StretchBound::At(run.seq);
                        Probe::Placed(())
                    }
                    Err(sat) => {
                        *bound = StretchBound::At(sat.seq);
                        Probe::Waiting
                    }
                }
            })
        });
        let mut ranges = Vec::new();
        for (run, ()) in converted {
            ranges.append(&mut generic_insert_unparked(subs, run, interval, obs_seq, &compute_sat));
        }
        if !ranges.is_empty() {
            result.push((tuple.clone(), ranges));
        }
    }
    result
}

/// A parked beta converted against the alpha sequence and timestamps as they
/// stand, with the record an unpark gives it (`unparked_record`): the run it
/// becomes, or the beta back when it is not convertible, each with the start
/// of its alpha stretch re-anchored.
pub(crate) fn convert_parked<F>(
    satisfactions: &PartialSequence,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    compute_sat: &F,
    mut sat: FutureSeqA,
) -> Result<FutureSatA, FutureSeqA>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    // Re-anchor against the final alpha sequence, exactly like
    // insert_beta does on arrival.
    if let Interval(seq_low, _) = insert_beta_relevant_sequence(satisfactions, sat.tp) {
        sat.seq = min(sat.seq, seq_low);
    }
    unparked_record(sat.tp, sat.seq, interval, obs_seq, compute_sat).ok_or(sat)
}

/// The last of the parked members `rest` up to which a conversion answers
/// alike: inside a piece of the alpha runs, where the members re-anchor the
/// start of their alpha stretch in one form, and of the timestamps their
/// window reads, where the members that convert come last.
fn converts_alike(satisfactions: &PartialSequence, rest: Run, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> usize {
    obs_seq.window_piece_end(rest.lo, rest.hi, &window_offsets(interval, Future)).min(satisfactions.piece_end(rest.lo))
}

/// Due-window visit of a positive Until a-variant: resolve every parked beta
/// whose conversion reads only settled time points with frozen timestamps
/// (its resolution window, `parked_resolution`, settled in `cut`, given the
/// alpha sequence), so that its outcome is final. Without an alpha or time
/// event reaching it any more, an event-driven unpark never comes; the
/// end-of-stream flush would decide it exactly as now. With `convert` it
/// becomes a run as the flush would make it, merged with the subscriber's
/// runs (which are the dedup memory of what was emitted, so a run whose
/// window is settled can go only after this), and the verdict ranges it adds
/// are returned; otherwise (an operator without the flush) it goes. A parked
/// beta that does not convert emitted nothing and never will: it goes either
/// way. The members are answered an alike run at a time: inside a piece of
/// what the resolution window reads (`resolution_alike`) their windows are
/// settled alike (`settled_alike_end`), and a conversion answers alike
/// (`converts_alike`).
pub fn resolve_parked_a_generic<F>(
    satisfactions: &PartialSequence,
    subscribers: &mut HashMap<Valuation, FutureSatsA>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    cut: &SettledCut,
    convert: bool,
    compute_sat: F,
) -> Vec<(Valuation, Vec<Range<usize>>)>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize) -> Option<(usize, usize)>,
{
    let b = interval.get_end();
    let mut result = Vec::new();
    for (tuple, subs) in subscribers.iter_mut() {
        let Some(every) = subs.parked.within(0, usize::MAX) else {
            continue;
        };
        let before = subs.parked.len();
        let converted = subs.parked.release(every, |rest, bound| {
            let mut end = resolution_alike(satisfactions, rest, interval, obs_seq);
            if convert {
                end = end.min(converts_alike(satisfactions, rest, interval, obs_seq));
            }
            let window = parked_resolution(b, satisfactions, bound.at(rest.lo), rest.lo, obs_seq);
            let end = settled_alike_end(cut, rest.lo, end, window);
            alike_answers(rest.lo, end, bound, |tp, bound| {
                if !parked_resolution(b, satisfactions, bound.at(tp), tp, obs_seq).settled_in(cut) {
                    return Probe::Waiting;
                }
                if !convert {
                    return Probe::Dead;
                }
                match convert_parked(satisfactions, interval, obs_seq, &compute_sat, FutureSeqA { tp, seq: bound.at(tp) }) {
                    Ok(run) => {
                        *bound = StretchBound::At(run.seq);
                        Probe::Placed(())
                    }
                    Err(_) => Probe::Dead,
                }
            })
        });
        let mut ranges = Vec::new();
        for (run, ()) in converted {
            ranges.append(&mut generic_insert_unparked(subs, run, interval, obs_seq, &compute_sat));
        }
        if subs.parked.len() != before {
            subs.min_tp = subs.exact_min_tp();
        }
        if !ranges.is_empty() {
            result.push((tuple.clone(), ranges));
        }
    }
    result
}

/// The last of the parked members `rest` up to which the ends of their
/// resolution windows (`parked_resolution`) do not fall and rise by at most
/// one time point per member, and the finish is known for all or for none
/// (`settled_alike_end`): inside a piece of the timestamps the windows read,
/// the member's own and those just past b below it, or, for a window without
/// an end, the member's own and that of the time point before it, where the
/// window starts when no alpha precedes the member, inside a piece of the
/// alpha runs.
fn resolution_alike(satisfactions: &PartialSequence, rest: Run, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> usize {
    match interval.get_end() {
        Some(b) => {
            let b = b as isize;
            obs_seq.window_piece_end(rest.lo, rest.hi, &[0, -b, -b - 1])
        }
        None => {
            let end = obs_seq.window_piece_end(rest.lo, rest.hi, &[0, -1]).min(satisfactions.piece_end(rest.lo));
            match rest.lo {
                0 => end,
                first => end.min(obs_seq.neighbour_piece_end(first, rest.hi, -1)),
            }
        }
    }
}

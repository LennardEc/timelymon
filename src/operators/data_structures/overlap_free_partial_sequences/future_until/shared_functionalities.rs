use crate::operators::data_structures::runs::fold::{fold_extend, insert_run, Pending};
use crate::operators::data_structures::runs::rules::Until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSatsA;
use crate::types::{Intervals, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA, FutureSeqA};
use crate::timeunits::TimeInterval;
use crate::types::Intervals::{Interval, Literal};
use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{select, select_parked};
use crate::operators::data_structures::runs::parked::{one_by_one, Probe, StretchBound};
use crate::operators::data_structures::runs::range_insert::Placement;
use crate::operators::data_structures::runs::record::{Band, Members};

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
/// `insert_alpha_sats_update_sat` they used; those are parameters.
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
    ) -> Vec<FutureSatA>,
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
        for sat in unpark_sats(sats, members, new_interval, interval, obs_seq) {
            res.append(&mut insert_run::<_, Until>(&mut sats.satisfactions, sat));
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
/// by a later alpha- or time-input unpark. Each convertible entry goes through
/// the same bounds checks as `generic_unpark_sats` and is inserted via
/// the run insert, so ranges already emitted mid-stream are not
/// emitted again. Unresolvable entries (no adjacent alpha run, window below
/// the run) produce no verdicts and stay parked; the caller drops the state
/// right afterwards.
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
        let converted = subs.parked.release(
            every,
            one_by_one(|tp, bound: &mut StretchBound| {
                match convert_parked(satisfactions, interval, obs_seq, &compute_sat, FutureSeqA { tp, seq: bound.at(tp) }) {
                    Ok(run) => Probe::Placed(run),
                    Err(sat) => {
                        *bound = StretchBound::At(sat.seq);
                        Probe::Waiting
                    }
                }
            }),
        );
        let mut ranges = Vec::new();
        for (_, sat) in converted {
            ranges.append(&mut insert_run::<_, Until>(&mut subs.satisfactions, sat));
        }
        if !ranges.is_empty() {
            result.push((tuple.clone(), ranges));
        }
    }
    result
}

/// A parked beta converted against the alpha sequence and timestamps as they
/// stand, through the same bounds checks as `generic_unpark_sats`: the run it
/// becomes, or the beta back when it is not convertible.
fn convert_parked<F>(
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
    let Some((new_low, new_up)) = compute_sat(obs_seq, interval, sat.tp) else {
        return Err(sat);
    };
    let adj_low = max(new_low, sat.seq);
    let adj_up = min(new_up, sat.tp);
    // Same consistency window as generic_unpark_sats.
    if adj_low > new_up || adj_up < new_low || adj_low > adj_up {
        return Err(sat);
    }
    Ok(FutureSatA {
        prev_tp: sat.tp,
        current_tp: sat.tp,
        seq: sat.seq,
        lowest_out: adj_low,
        highest_out: adj_up,
    })
}

/// Due-window visit of a positive Until a-variant: resolve every parked beta
/// whose conversion reads only settled time points with frozen timestamps
/// (`settled`, given the alpha sequence), so that its outcome is final. Without an alpha or time event
/// reaching it any more, an event-driven unpark never comes; the end-of-stream
/// flush would decide it exactly as now. With `convert` it becomes a run as
/// the flush would make it, merged with the subscriber's runs (which are the
/// dedup memory of what was emitted, so a run whose window is settled can go
/// only after this), and the verdict ranges it adds are returned; otherwise
/// (an operator without the flush) it goes. A parked beta that does not
/// convert emitted nothing and never will: it goes either way.
pub fn resolve_parked_a_generic<F>(
    satisfactions: &PartialSequence,
    subscribers: &mut HashMap<Valuation, FutureSatsA>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    mut settled: impl FnMut(&PartialSequence, &FutureSeqA, &mut ObservationSequence) -> bool,
    convert: bool,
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
        let before = subs.parked.len();
        let converted = subs.parked.release(
            every,
            one_by_one(|tp, bound: &mut StretchBound| {
                let sat = FutureSeqA { tp, seq: bound.at(tp) };
                if !settled(satisfactions, &sat, obs_seq) {
                    return Probe::Waiting;
                }
                if !convert {
                    return Probe::Dead;
                }
                match convert_parked(satisfactions, interval, obs_seq, &compute_sat, sat) {
                    Ok(run) => Probe::Placed(run),
                    Err(_) => Probe::Dead,
                }
            }),
        );
        let mut ranges = Vec::new();
        for (_, sat) in converted {
            ranges.append(&mut insert_run::<_, Until>(&mut subs.satisfactions, sat));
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

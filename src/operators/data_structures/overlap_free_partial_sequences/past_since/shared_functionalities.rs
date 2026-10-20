use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_functions::insert_into_park;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{PastSats0, PastSatsA};
use crate::operators::data_structures::runs::fold::{fold_extend, insert_run, Pending};
use crate::operators::data_structures::runs::rules::Since;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::types::{Intervals, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA, PastSeqA};
use crate::timeunits::TimeInterval;
use crate::types::Intervals::{Interval, Literal};
use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{select, select_parked};
use crate::operators::data_structures::runs::parked::Parked;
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

/// Consolidated body of the 0-shape `insert_into_sats` (variant_0_b and variant_0_inf).
#[inline]
pub fn insert_into_sats_0(
    subscribers: &mut HashMap<Valuation, PastSats0>,
    valuation: &Valuation,
    sat: PastSat0,
) -> Vec<Range<usize>> {
    let Some(sats) = subscribers.get_mut(valuation) else {
        let res = sat.lowest_out..sat.highest_out + 1;
        let new_sats = PastSats0 {
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            satisfactions: vec![sat],
        };
        subscribers.insert(valuation.clone(), new_sats);
        return vec![res];
    };

    sats.min_tp = min_tp(sats.min_tp, sat.tp);
    sats.max_tp = max_tp(sats.max_tp, sat.tp);
    insert_run::<_, Since>(&mut sats.satisfactions, sat)
}

/// Consolidated body of the a-shape `insert_into_sats` (variant_a_b and variant_a_inf).
#[inline]
pub fn insert_into_sats_a(
    subscribers: &mut HashMap<Valuation, PastSatsA>,
    valuation: &Valuation,
    sat: PastSatA,
    init: bool,
) -> Vec<Range<usize>> {
    if let Some(sats) = subscribers.get_mut(valuation) {
        sats.min_tp = min_tp(sats.min_tp, sat.current_tp);
        sats.max_tp = max_tp(sats.max_tp, sat.current_tp);
        let res = if init {
            insert_run::<_, Since>(&mut sats.satisfactions, sat)
        } else {
            insert_into_park(sats, PastSeqA { tp: sat.current_tp, seq: sat.seq })
        };
        res
    } else {
        if init {
            let res = sat.lowest_out..sat.highest_out + 1;
            let new_sats = PastSatsA {
                parked: Parked::new(),
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                satisfactions: vec![sat],
            };
            subscribers.insert(valuation.clone(), new_sats);
            vec![res]
        } else {
            let mut new_sats = PastSatsA {
                satisfactions: vec![],
                min_tp: Some(sat.current_tp),
                max_tp: Some(sat.current_tp),
                parked: Parked::new(),
            };
            insert_into_park(&mut new_sats, PastSeqA { tp: sat.current_tp, seq: sat.seq });
            subscribers.insert(valuation.clone(), new_sats);
            vec![]
        }
    }
}

/// Shared alpha-insert update for the past a-family variants (`a_b` / `a_inf`).
/// The two former copies were byte-identical apart from which band selects
/// the runs and the parked betas and which file-local `unpark_sats` /
/// `insert_alpha_sats_update_sat` they used; those are parameters.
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
    ) -> Vec<PastSatA>,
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
        for sat in unpark_sats(sats, members, new_interval, interval, obs_seq) {
            res.append(&mut insert_run::<_, Since>(&mut sats.satisfactions, sat));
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

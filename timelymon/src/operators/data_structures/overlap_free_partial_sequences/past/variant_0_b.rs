use std::collections::BTreeSet;
use std::ops::Range;
use operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use operators::data_structures::overlap_free_partial_sequences::past::overlap_free_partial_sequence::{BetaAlphaSequence, Sats, SearchableSats};
use operators::data_structures::overlap_free_partial_sequences::ReducedPartialSequence::ReducedSatisfactionDs;
use operators::data_structures::overlap_free_partial_sequences::types::Sat;
use operators::data_structures::shared_functionalities::{max_tp, min_tp};
use timeunits::TimeInterval;
use types::{Intervals, Valuation};
use types::Intervals::{Interval, Literal};

// insert beta
// beta, time point,
pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequence, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Range<usize>) {
    // deduplicate here
    if let Some(sats) = beta_alpha.subscribers.get(&valuation) {
        if sats.timepoints.contains(&tp) {
            return (valuation, 0..0)
        }
    }

    // find relevant partial sequence
    let relevant_seq = insert_beta_relevant_sequence(beta_alpha, tp);

    // compute satisfactions
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);

    // insert into sats
    insert_into_sats(beta_alpha, valuation, sat)
}

fn insert_beta_relevant_sequence(beta_alpha: &mut BetaAlphaSequence, tp: usize) -> Intervals {
    match beta_alpha.satisfactions.get(tp) {
        None => Literal(tp as u64),
        Some(intervals) => match intervals {
            Literal(a) => {
                if a + 1 == tp as u64 {
                    Interval(tp as u64, a)
                } else {
                    Literal(tp as u64)
                }
            }
            Interval(a, b) => {
                let is_a = a + 1 == tp as u64;
                let is_b = (tp as u64) < b;
                if is_a && is_b {
                    Interval(tp as u64, b)
                } else {
                    Literal(tp as u64)
                }
            }
        }
    }
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Sat {
    match relevant_seq {
        Interval(seq_low, seq_up) => {
            match obs_seq.associated_interval_tp(tp) {
                InfinityIntervalsReturn::Literal(beta_ts) => {
                    let lower_bound_ts = beta_ts + interval.get_raw_start();
                    let upper_bound_ts = beta_ts + interval.get_raw_end();
                    match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                        InfinityIntervalsReturn::Literal(b) => {
                            init_sat(tp, seq_low as usize, b, seq_up as usize, b)
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            init_sat(tp, seq_low as usize, a, seq_up as usize, b)
                        }
                        _ => {
                            init_sat(tp, seq_low as usize, tp, seq_up as usize, tp)
                        }
                    }
                }
                InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                    let snd_lower_bound_ts = up_ts + interval.get_raw_start();
                    let fst_upper_bound_ts = low_ts + interval.get_raw_end();
                    match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                        InfinityIntervalsReturn::Literal(b) => {
                            init_sat(tp, seq_low as usize, b, seq_up as usize, b)
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            init_sat(tp, seq_low as usize, a, seq_up as usize, b)
                        }
                        _ => {
                            init_sat(tp, seq_low as usize, tp, seq_up as usize, tp)
                        }
                    }
                }
                _ => {
                    init_sat(tp, tp, tp, tp, tp)
                }
            }
        }
        Literal(_) => {
            init_sat(tp, tp, tp, tp, tp)
        }
    }
}

fn init_sat(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize) -> Sat {
    Sat { tp, lowest_seq, lowest_out, highest_seq, highest_out, init: true}
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequence, valuation: Valuation, sat: Sat) -> (Valuation, Range<usize>) {
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        //insert into sats
        sats.timepoints.insert(sat.tp);
        sats.min_tp = min_tp(sats.min_tp, sat.tp);
        sats.max_tp = max_tp(sats.max_tp, sat.tp);

        todo!()
    } else {
        let res = sat.lowest_out..sat.highest_out;
        let tps = BTreeSet::from([sat.tp]);
        let new_sats = Sats {
            timepoints: tps,
            parked: vec![],
            min_tp: Some(sat.tp),
            max_tp: Some(sat.tp),
            beta_satisfactions_sat: vec![sat],
        };
        beta_alpha.subscribers.insert(valuation.clone(), new_sats);
        (valuation, res)
    }
}

// insert alpha
pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequence, tp: usize, ts: usize, obs_seq: ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_interval_op = beta_alpha.satisfactions.insert(tp);
    if new_interval_op.is_none() {
        return vec![]
    }

    let new_interval = new_interval_op.unwrap();
    for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
        // find relevant entries
        if let Some(indices) = sats.relevant_sats_0_b(new_interval) {
            // perform the update
        }
    }

    vec![]
}
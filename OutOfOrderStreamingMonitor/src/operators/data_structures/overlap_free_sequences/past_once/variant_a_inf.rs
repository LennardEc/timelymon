use std::cmp::{min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfactionAInf, OverlapFreeSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_inf(betas: &mut BetaSatisfactionAInf, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![] }
    let (start, end, init) = process_data_once_a_inf(tp, betas.max_tp, time_interval, obs_seq);
    once_insert_a_inf(betas, tp, start, end, init)
}

fn once_insert_a_inf(betas: &mut BetaSatisfactionAInf, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    // if tp smaller
    if betas.timepoints.contains(&tp) { return vec![] }

    betas.timepoints.insert(tp);
    if betas.satisfactions_sat_0.is_empty() {
        betas.satisfactions_sat_0.push(PastSat0::new((tp, lowest, highest, init)));
        if init {
            betas.min_tp = min_tp(betas.min_tp, lowest);
            betas.max_tp = max_tp(betas.max_tp, highest);
        }
        //println!("Case 0 {x}\n   After {:?}\n", betas.satisfactions_sat_0);
        return if init { vec![lowest..highest + 1] } else { vec![] }
    }

    betas.min_tp = min_tp(betas.min_tp, lowest);
    betas.max_tp = max_tp(betas.max_tp, highest);

    let mut result = Vec::new();
    let beta = betas.satisfactions_sat_0.get_mut(0).unwrap();
    if beta.init && init {
        if beta.lowest > lowest {
            result.push(lowest..beta.lowest);
            beta.lowest = lowest;
        }

        if beta.highest < highest {
            result.push(beta.highest+1..highest+1);
            beta.highest = highest;
        }

        beta.tp = min(beta.tp, tp);
        //println!("Case 1\n Before {x}\n  After {:?}\n", betas.satisfactions_sat_0);
        return result
    }

    if beta.init && !init {
        // only check for tp change
        beta.tp = min(beta.tp, tp);
        //println!("Case 2\n Before {x}\n  After {:?}\n", betas.satisfactions_sat_0);
        return result
    }

    if !beta.init && init {
        // overwrite old beta
        beta.tp = min(beta.tp, tp);
        result.push(lowest..highest+1);
        beta.lowest = lowest;
        beta.highest = highest;
        beta.init = true;
        //println!("Case 3\n Before {x}\n  After {:?}\n", betas.satisfactions_sat_0);
        return result
    }

    if !beta.init && !init {
        // only safe lowest tp
        beta.tp = min(beta.tp, tp);
        //println!("Case 4\n Before {x}\n  After {:?}\n", betas.satisfactions_sat_0);
        return result
    }
    //println!("Case 5\n Before {x}\n  After {:?}\n", betas.satisfactions_sat_0);
    result
}

fn process_data_once_a_inf(tp: usize, highest: Option<usize>, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> (usize, usize, bool) {
    let res = match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            match obs_seq.associated_lower_bound_ts(beta_ts + interval.get_raw_start()) {
                Literal(a) | Interval(a, _) => {
                    if let Some(highest_tp) = highest { Some(a..highest_tp) } else { None }
                } _ => { None }
            }
        }
        Interval(_low_ts, up_ts) => {
            match obs_seq.associated_lower_bound_ts(up_ts + interval.get_raw_start()) {
                Literal(low) | Interval(low, _) => {
                    if let Some(highest_tp) = highest { Some(low..highest_tp) } else { None }
                } _ => {None}
            }
        }
        _ => {None}
    };
    if let Some(range) = res { (range.start, range.end, true) } else { (0, 0, false) }
}

pub fn update_variant_a_inf(betas: &mut BetaSatisfactionAInf, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    betas.set_max_tp(relevant_tp.end);
    process_time_once_a_inf(betas, time_interval, obs_seq)
}

fn process_time_once_a_inf(betas: &mut BetaSatisfactionAInf, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    if betas.satisfactions_sat_0.is_empty() { return res }

    let beta = betas.satisfactions_sat_0.get_mut(0).unwrap();
    let (start, end, init) = process_data_once_a_inf(beta.tp, betas.max_tp, time_interval, obs_seq);
    if !init { return res }

    if beta.init {
        if start < beta.lowest {
            let start_range = start..beta.lowest;
            beta.lowest = start;
            res.push(start_range);
        }

        if end > beta.highest {
            let end_range = (beta.highest+1)..end+1;
            beta.highest = end;
            res.push(end_range);
        }
    } else {
        beta.lowest = start;
        beta.highest = end;
        beta.init = true;
        res.push(start..end+1)
    }
    res
}
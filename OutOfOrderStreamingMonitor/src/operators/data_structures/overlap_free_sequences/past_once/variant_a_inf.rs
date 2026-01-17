use std::cmp::{min};
use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfactionAInf, OverlapFreeSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::types::PastSatAInf;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_inf(betas: &mut BetaSatisfactionAInf, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let (start, end, init) = process_data_once_a_inf(tp, betas.max_tp, time_interval, obs_seq);
    once_insert_a_inf(betas, tp, start, end, init)
}

fn once_insert_a_inf(betas: &mut BetaSatisfactionAInf, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    if !betas.initialized {
        betas.satisfactions = PastSatAInf::new((tp, lowest, highest, init));
        betas.initialized = true;
        if init {
            betas.min_tp = min_tp(betas.min_tp, lowest);
            betas.max_tp = max_tp(betas.max_tp, highest);
        }
        return if init { vec![lowest..highest + 1] } else { vec![] }
    }

    betas.min_tp = min_tp(betas.min_tp, lowest);
    betas.max_tp = max_tp(betas.max_tp, highest);

    let mut result = Vec::new();
    if betas.satisfactions.init && init {
        if betas.satisfactions.lowest > lowest {
            result.push(lowest..betas.satisfactions.lowest);
            betas.satisfactions.lowest = lowest;
        }

        if betas.satisfactions.highest < highest {
            result.push(betas.satisfactions.highest+1..highest+1);
            betas.satisfactions.highest = highest;
        }

        betas.satisfactions.tp = min(betas.satisfactions.tp, tp);
        return result
    }

    if betas.satisfactions.init && !init {
        betas.satisfactions.tp = min(betas.satisfactions.tp, tp);
        return result
    }

    if !betas.satisfactions.init && init {
        // overwrite old beta
        betas.satisfactions.tp = min(betas.satisfactions.tp, tp);
        result.push(lowest..highest+1);
        betas.satisfactions.lowest = lowest;
        betas.satisfactions.highest = highest;
        betas.satisfactions.init = true;
        return result
    }

    if !betas.satisfactions.init && !init {
        betas.satisfactions.tp = min(betas.satisfactions.tp, tp);
        return result
    }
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
    if !betas.initialized { return res }

    let (start, end, init) = process_data_once_a_inf(betas.satisfactions.tp, betas.max_tp, time_interval, obs_seq);
    if !init { return res }

    if betas.satisfactions.init {
        if start < betas.satisfactions.lowest {
            let start_range = start..betas.satisfactions.lowest;
            betas.satisfactions.lowest = start;
            res.push(start_range);
        }

        if end > betas.satisfactions.highest {
            let end_range = (betas.satisfactions.highest+1)..end+1;
            betas.satisfactions.highest = end;
            res.push(end_range);
        }
    } else {
        betas.satisfactions.lowest = start;
        betas.satisfactions.highest = end;
        betas.satisfactions.init = true;
        res.push(start..end+1)
    }
    res
}
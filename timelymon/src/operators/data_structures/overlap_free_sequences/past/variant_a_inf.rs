use std::cmp::{max, min};
use std::ops::Range;
use operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::BetaSatisfaction;
use operators::data_structures::overlap_free_sequences::past::shared_funcionalities::{max_tp, min_tp};
use timeunits::TimeInterval;
use types::Sat0;

pub fn insert_variant_a_inf(betas: &mut BetaSatisfaction, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        // call process_data_function
        let tmp_sats_opt = process_data_once_a_inf(tp, betas.max_tp, time_interval, obs_seq);
        // pass result to insertion
        let (start, end, init) = if let Some(range) = tmp_sats_opt {
            (range.start, range.end, true)
        } else {
            (0, 0, false)
        };

        //println!("  {:?}", (tp, start, end, init));
        (betas.insert_data)(betas, tp, start, end, init)
        //println!("  After Betas: {:?}", betas.satisfactions_sat_0);
        //println!("   Out: {:?}", x);
        //x
    } else {
        vec![]
    }
}

pub fn update_variant_a_inf(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, _relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    (betas.process_time)(betas, time_interval, obs_seq, 0..0)
}

pub fn once_insert_a_inf(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //println!("  Before Betas: {:?}", betas.satisfactions_sat_0);
    // if tp smaller
    if betas.satisfactions_sat_0.is_empty() {
        betas.timepoints.insert(tp);
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions_sat_0.push(Sat0::new((tp, lowest, highest, init)));

         return if init {
            vec![lowest..highest + 1]
        } else {
            vec![]
        }
    }

    if betas.timepoints.contains(&tp) {
        return vec![]
    }

    betas.timepoints.insert(tp);
    let mut result = Vec::new();
    if let Some(beta) = betas.satisfactions_sat_0.get_mut(0) {
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);

        if beta.init && init {
            // merge
            let new_lower = beta.lowest > lowest;
            let new_upper = beta.highest < highest;

            if new_lower {
                result.push(lowest..beta.lowest);
                beta.lowest = lowest;
            }

            if new_upper {
                result.push(beta.highest+1..highest+1);
                beta.highest = highest;
            }

            beta.tp = min(beta.tp, tp);
            return result
        }

        if beta.init && !init {
            // only check for tp change
            beta.tp = min(beta.tp, tp);
            return result
        }

        if !beta.init && init {
            // overwrite old beta
            beta.tp = min(beta.tp, tp);
            result.push(lowest..highest+1);
            beta.lowest = lowest;
            beta.highest = highest;
            beta.init = true;
            return result
        }

        if !beta.init && !init {
            // only safe lowest tp
            beta.tp = min(beta.tp, tp);
            return result
        }
    }
    //println!("  After Betas:  {:?}", betas.satisfactions_sat_0);
    //println!("  Insert out: {:?}", result);
    result
}

fn process_data_once_a_inf(tp: usize, highest: Option<usize>, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Option<Range<usize>> {
    match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            match obs_seq.associated_lower_bound_ts(lower_bound_ts) {
                Literal(a) => {
                    if let Some(highest_tp) = highest {
                        Some(a..highest_tp)
                    } else {
                        None
                    }
                }
                InfinityIntervalsReturn::Interval(low, _b) => {
                    if let Some(highest_tp) = highest {
                        Some(low..highest_tp)
                    } else {
                        None
                    }
                }
                _ => { None }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(_low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            // compute potential intersection
            match obs_seq.associated_lower_bound_ts(snd_lower_bound_ts) {
                Literal(low) => {
                    if let Some(highest_tp) = highest {
                        Some(low..highest_tp)
                    } else {
                        None
                    }
                }
                InfinityIntervalsReturn::Interval(low, _b) => {
                    if let Some(highest_tp) = highest {
                        Some(low..highest_tp)
                    } else {
                        None
                    }
                }
                _ => {None}
            }
        }
        _ => {None}
    }
}

pub fn process_time_once_a_inf(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, _range: Range<usize>) -> Vec<Range<usize>> {
    //println!("    Process Time");
    let mut res = Vec::new();
    if let Some(beta) = betas.satisfactions_sat_0.get_mut(0) {
        if let Some(new_out) = process_data_once_a_inf(beta.tp, betas.max_tp, time_interval, obs_seq) {
            //println!("    Beta: {:?}", beta);
            //println!("    New out: {:?}", new_out);
            if beta.init {
                let new_lower = new_out.start < beta.lowest;
                let new_upper = new_out.end > beta.highest;
                //println!("       New lower {new_lower}\n       New upper {new_upper}");

                if new_lower {
                    let start_range = new_out.start..beta.lowest;
                    beta.lowest = new_out.start;
                    res.push(start_range);
                }

                if new_upper {
                    let end_range = (beta.highest+1)..new_out.end+1;
                    beta.highest = new_out.end;
                    res.push(end_range);
                }
            } else {
                beta.lowest = new_out.start;
                beta.highest = new_out.end;
                beta.init = true;
                res.push(new_out.start..new_out.end+1)
            }
            //println!("    Beta: {:?}", beta);
        }
    }
    res
}

pub fn is_relevant_a_inf(_beta: &mut BetaSatisfaction, _tp: usize) -> bool {
    /*let r1 = if let Some(maximum) = beta.max_tp {
        tp > maximum
    } else {
        true
    };

    let r = if let Some(minimum) = beta.min_tp {
        tp >= minimum
    } else {
        true
    };

    r1 || r*/
    true
}
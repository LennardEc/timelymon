use std::cmp::{max, min};
use std::ops::Range;
use operators::data_structures::observation_sequence::ObservationSequence;
use operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::BetaSatisfaction;
use operators::data_structures::overlap_free_sequences::past::shared_funcionalities::{max_tp, min_tp};
use timeunits::TimeInterval;
use types::Sat0;

pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction, tp: usize, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    //println!("Insert");
    //println!("   Max {:?}", betas.max_tp);
    if !betas.timepoints.contains(&tp) {
        // call process_data_function
        let tmp_sats = process_data_once_0_inf(tp, betas.max_tp);
        // pass result to insertion
        (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end, !tmp_sats.is_empty())
    } else {
        vec![0..0]
    }
}
pub fn process_time_once_0_inf(betas: &mut BetaSatisfaction, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence, _range: Range<usize>) -> Vec<Range<usize>> {
    //println!("Update {:?}", betas.satisfactions_sat_0);
    let mut res = Vec::new();
    if let Some(max) = betas.max_tp {
        //println!("  Max: {:?}", max);
        if let Some(beta) = betas.satisfactions_sat_0.get_mut(0) {
            //println!("    Beta {:?}", beta);
            res.push(beta.highest+1..(max+1));
            beta.highest = max;
        }
    }

    //println!("    Out: {:?}", res);
    res
}

pub fn update_variant_0_inf(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, _relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    (betas.process_time)(betas, time_interval, obs_seq, 0..0)
}



fn process_data_once_0_inf(tp: usize, highest: Option<usize>) -> Range<usize> {
    if let Some(high) = highest {
        tp..high
    } else {
        tp..tp
    }
}

pub fn once_insert_0_inf(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    if betas.satisfactions_sat_0.is_empty() {
            betas.timepoints.insert(tp);
            betas.min_tp = min_tp(betas.min_tp, tp);
            betas.max_tp = max_tp(betas.max_tp, tp);
            betas.satisfactions_sat_0.push(Sat0::new((tp, lowest, highest, init)));
            return vec![lowest..highest + 1]
    }

    if betas.timepoints.contains(&tp) {
        return vec![]
    }

    betas.timepoints.insert(tp);
    let mut result = Vec::new();
    if let Some(beta) = betas.satisfactions_sat_0.get_mut(0) {
        let new_lower = beta.lowest > lowest;
        let new_upper = beta.highest < highest;

        if new_lower {
            result.push(lowest..beta.lowest);
        }

        if new_upper {
            result.push(beta.highest+1..highest+1);
        }

        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);

        beta.tp = min(beta.tp, tp);
        beta.lowest = min(beta.lowest, lowest);
        beta.highest = max(beta.highest, highest);
    }
    result
}

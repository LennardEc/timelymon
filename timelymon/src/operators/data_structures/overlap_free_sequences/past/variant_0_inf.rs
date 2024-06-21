use std::cmp::{max, min};
use std::ops::Range;
use operators::data_structures::observation_sequence::ObservationSequence;
use operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::BetaSatisfaction;
use operators::data_structures::overlap_free_sequences::past::shared_funcionalities::{max_tp, min_tp};
use timeunits::TimeInterval;
use types::Sat0;

pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        // call process_data_function
        //println!(" OBS_Seq {:?}", obs_seq.observations);
        //println!("Max TP {:?}", betas.max_tp);
        let tmp_sats = process_data_once_0_inf(tp, betas.max_tp, time_interval, obs_seq);
        //println!("Sats {:?}", tmp_sats);
        // pass result to insertion
        (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end, !tmp_sats.is_empty())
    } else {
        vec![0..0]
    }
}

fn process_data_once_0_inf(tp: usize, highest: Option<usize>, _interval: TimeInterval, _obs_seq : &mut ObservationSequence) -> Range<usize> {
    if let Some(high) = highest {
        tp..high+1
    } else {
        tp..tp
    }
}

pub fn once_insert_0_inf(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    //println!("   Before: {:?}", betas.satisfactions);
    let x = if betas.satisfactions_sat_a.is_empty() {
        //println!("     Case base");
        //println!("        {:?}", (tp, lowest, highest, init));
        betas.timepoints.insert(tp);
        betas.min_tp = min_tp(betas.min_tp, tp);
        betas.max_tp = max_tp(betas.max_tp, tp);
        betas.satisfactions_sat_a.push(Sat0::new((tp, lowest, highest, init)));
        vec![lowest..highest+1]
    } else {
        let mut result = Vec::new();
        if !betas.timepoints.contains(&tp) {
            if let Some(beta) = betas.satisfactions_sat_a.get_mut(0) {
                let new_lower = beta.lowest > lowest;
                let new_upper = beta.highest < highest;

                if new_lower {
                    result.push(lowest..beta.lowest);
                }

                if new_upper {
                    result.push(beta.highest+1..highest);
                }

                betas.min_tp = min_tp(betas.min_tp, tp);
                betas.max_tp = max_tp(betas.max_tp, tp);

                beta.tp = min(beta.tp, tp);
                beta.lowest = min(beta.lowest, lowest);
                beta.highest = max(beta.highest, highest);
            }
        }
        result
    };
    //println!("     Output: {:?}", x);
    //println!("   After: {:?}", betas.satisfactions);
    x
}

pub fn process_time_once_0_inf(betas: &mut BetaSatisfaction, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    //println!("  UPDATE");
    //println!("    Before {:?}", betas.satisfactions);
    let mut res = Vec::new();
    if let Some(max) = betas.max_tp {
        //println!("    Max {:?}", max);
        if let Some(beta) = betas.satisfactions_sat_a.get_mut(0) {
            res.push(beta.highest+1..(max+1));
            beta.highest = max;
        }
    }
    //println!("    After {:?}", betas.satisfactions);
    //println!("    Res   {:?}\n", res);
    res
}


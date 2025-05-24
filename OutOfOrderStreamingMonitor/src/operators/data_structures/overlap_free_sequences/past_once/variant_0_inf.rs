use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfaction0Inf};
use crate::operators::data_structures::overlap_free_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, new_max_tp};

// todo only store a single Option<PastSat0>, None is empty, else manipulate Some, atm the vector is either empty or a singleton,
// but the Size of PastSat0 is known at compile time, vec is not, could also be a flag to safe the wrap and unwrap time

pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction0Inf, tp: usize) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![] }
    let tmp_sats = process_data_once_0_inf(tp, betas.max_tp);
    betas.min_tp = min_tp(betas.min_tp, tmp_sats.start);
    betas.max_tp = max_tp(betas.max_tp, tmp_sats.end);
    once_insert_0_inf(betas, tp, tmp_sats.start, tmp_sats.end, !tmp_sats.is_empty())
}

fn process_data_once_0_inf(tp: usize, highest: Option<usize>) -> Range<usize> {
    if let Some(high) = highest { tp..high } else { tp..tp }
}

pub fn update_variant_0_inf(betas: &mut BetaSatisfaction0Inf, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    process_time_once_0_inf(betas, relevant_tp)
}

fn process_time_once_0_inf(betas: &mut BetaSatisfaction0Inf, range: Range<usize>) -> Vec<Range<usize>> {
    let (flag, max_tp) = new_max_tp(betas.max_tp, range.end);
    let mut res = Vec::new();
    if flag {
        betas.max_tp = max_tp;
        let max = betas.max_tp.unwrap();
        if let Some(beta) = betas.satisfactions_sat_0.get_mut(0) {
            if max > beta.highest { res.push(beta.highest + 1..(max + 1)); }
            beta.highest = max;
        }
    }
    res
}

fn once_insert_0_inf(betas: &mut BetaSatisfaction0Inf, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![] }

    betas.timepoints.insert(tp);
    if betas.satisfactions_sat_0.is_empty() {
        betas.satisfactions_sat_0.push(PastSat0::new((tp, lowest, highest, init)));
        return vec![lowest..highest + 1]
    }

    let mut result = Vec::new();
    let beta = betas.satisfactions_sat_0.get_mut(0).unwrap();
    if beta.lowest > lowest { result.push(lowest..beta.lowest); }
    if beta.highest < highest { result.push(beta.highest+1..highest+1); }

    beta.tp = min(beta.tp, tp);
    beta.lowest = min(beta.lowest, lowest);
    beta.highest = max(beta.highest, highest);
    result
}
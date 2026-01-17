use std::ops::Range;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfaction0Inf};
use crate::operators::data_structures::shared_functionalities::{max_tp, new_max_tp};

pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction0Inf, tp: usize) -> Vec<Range<usize>> {
    let tmp_sats = process_data_once_0_inf(tp, betas.max_tp);
    betas.max_tp = max_tp(betas.max_tp, tmp_sats.end);
    once_insert_0_inf(betas, tmp_sats.start, tmp_sats.end)
}

fn process_data_once_0_inf(tp: usize, highest: Option<usize>) -> Range<usize> {
    if let Some(high) = highest { tp..high } else { tp..tp }
}

pub fn update_variant_0_inf(betas: &mut BetaSatisfaction0Inf, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    process_time_once_0_inf(betas, relevant_tp)
}

fn process_time_once_0_inf(betas: &mut BetaSatisfaction0Inf, range: Range<usize>) -> Vec<Range<usize>> {
    let (flag, max_tp) = new_max_tp(betas.max_tp, range.end);
    let mut res = Vec::with_capacity(1);
    if flag {
        betas.max_tp = max_tp;
        let max = betas.max_tp.unwrap();
        if max > betas.highest { res.push(betas.highest + 1..(max + 1)); }
        betas.highest = max;
    }
    res
}

fn once_insert_0_inf(betas: &mut BetaSatisfaction0Inf, lowest: usize, highest: usize) -> Vec<Range<usize>> {
    if !betas.initialized {
        betas.initialized = true;
        betas.highest = highest;
        betas.lowest = lowest;
        return vec![lowest..highest + 1]
    }

    let mut result = Vec::new();
    if betas.lowest > lowest {
        result.push(lowest..betas.lowest);
        betas.lowest = lowest;
    }
    if betas.highest < highest {
        result.push(betas.highest+1..highest+1);
        betas.highest = highest;
    }

    result
}
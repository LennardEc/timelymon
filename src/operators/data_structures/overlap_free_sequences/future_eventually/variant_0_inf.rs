use std::ops::Range;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::BetaSatisfaction0Inf;
use crate::operators::data_structures::shared_functionalities::max_tp;

pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction0Inf, tp: usize) -> Vec<Range<usize>> {
    let highest = tp;

    betas.min_tp = Some(0);
    betas.max_tp = max_tp(betas.max_tp, highest);

    if !betas.init {
        betas.lowest = 0;
        betas.highest = highest;
        betas.init = true;
        return vec![betas.lowest..highest + 1];
    }

    if highest <= betas.highest {
        return vec![];
    }

    let mut result = Vec::new();
    result.push(betas.highest + 1..highest + 1);
    betas.highest = highest;
    result
}

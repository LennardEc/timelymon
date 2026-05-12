use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::BetaSatisfaction0Inf;
use crate::operators::data_structures::shared_functionalities::{max_tp, new_max_tp};
use std::ops::Range;

pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction0Inf, tp: usize) -> Vec<Range<usize>> {
    let tmp_sats = if let Some(high) = betas.max_tp {
        tp..high
    } else {
        tp..tp
    };
    betas.max_tp = max_tp(betas.max_tp, tmp_sats.end);

    let lowest = tmp_sats.start;
    let highest = tmp_sats.end;

    if !betas.initialized {
        betas.initialized = true;
        betas.highest = highest;
        betas.lowest = lowest;
        return vec![lowest..highest + 1];
    }

    let mut result = Vec::new();
    if betas.lowest > lowest {
        result.push(lowest..betas.lowest);
        betas.lowest = lowest;
    }
    if betas.highest < highest {
        result.push(betas.highest + 1..highest + 1);
        betas.highest = highest;
    }

    result
}

pub fn update_variant_0_inf(
    betas: &mut BetaSatisfaction0Inf,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let (flag, max_tp) = new_max_tp(betas.max_tp, range.end);
    let mut res = Vec::with_capacity(1);
    if flag {
        betas.max_tp = max_tp;
        let max = betas.max_tp.unwrap();
        if max > betas.highest {
            res.push(betas.highest + 1..(max + 1));
        }
        betas.highest = max;
    }
    res
}

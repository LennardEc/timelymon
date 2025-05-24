use std::ops::Range;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::BetaSatisfaction0Inf;
use crate::operators::data_structures::overlap_free_sequences::types::FutureSat0;
use crate::operators::data_structures::shared_functionalities::max_tp;

pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction0Inf, tp: usize) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![] }

    let lowest = 0;
    let highest = tp;
    betas.timepoints.insert(tp);

    betas.min_tp = Some(lowest);
    betas.max_tp = max_tp(betas.max_tp,highest);

    if !betas.init {
        betas.satisfactions_sat_0 = FutureSat0::new((tp, lowest, highest));
        betas.init = true;
        return vec![lowest..highest+1]
    }

    if highest <= betas.satisfactions_sat_0.highest { return vec![] }

    let mut result = Vec::new();
    result.push(betas.satisfactions_sat_0.highest+1..highest+1);
    betas.satisfactions_sat_0.tp = tp;
    betas.satisfactions_sat_0.highest = highest;
    result
}
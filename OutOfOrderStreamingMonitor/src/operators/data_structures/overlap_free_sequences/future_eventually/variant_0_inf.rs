use std::ops::Range;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::BetaSatisfaction0Inf;
use crate::operators::data_structures::overlap_free_sequences::types::FutureSat0;

// todo can be expressed as a Single Option<usize> or usize and flag, each number <= highest, can be discarded, each number larger
// will replace highest and produce the output as the difference
pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction0Inf, tp: usize) -> Vec<Range<usize>> {
    if betas.timepoints.contains(&tp) { return vec![] }

    let lowest = 0;
    let highest = tp;
    betas.timepoints.insert(tp);
    if betas.satisfactions_sat_0.is_empty() {
        betas.satisfactions_sat_0.push(FutureSat0::new((tp, lowest, highest)));
        return vec![lowest..highest+1]
    }

    let beta = betas.satisfactions_sat_0.get_mut(0).unwrap();
    if highest <= beta.highest { return vec![] }

    let mut result = Vec::new();
    result.push(beta.highest+1..highest+1);
    beta.tp = tp;
    beta.highest = highest;
    result
}
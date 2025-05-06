use std::ops::Range;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::BetaSatisfaction0;
use crate::operators::data_structures::overlap_free_sequences::types::FutureSat0;
use crate::timeunits::TimeInterval;

// todo can be expressed as a Single Option<usize> or usize and flag, each number <= highest, can be discarded, each number larger
// will replace highest and produce the output as the difference
pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction0, tp: usize, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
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

pub fn process_time_eventually_0_inf(_betas: &mut BetaSatisfaction0, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence, _range: Range<usize>) -> Vec<Range<usize>> { vec![] }

pub fn update_variant_0_inf(_betas: &mut BetaSatisfaction0, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence, _relevant_tp: Range<usize>) -> Vec<Range<usize>> { vec![] }

pub fn eventually_insert_0_inf(_betas: &mut BetaSatisfaction0, _tp: usize, _lowest: usize, _highest: usize) -> Vec<Range<usize>> { vec![] }

pub fn is_relevant_0_inf(_beta: &mut BetaSatisfaction0, _tp: usize) -> bool { false }
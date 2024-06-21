use std::ops::Range;
use operators::data_structures::observation_sequence::ObservationSequence;
use operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::BetaSatisfaction;
use timeunits::TimeInterval;

pub fn insert_variant_a_inf(betas: &mut BetaSatisfaction, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    if !betas.timepoints.contains(&tp) {
        // call process_data_function
        //println!(" OBS_Seq {:?}", obs_seq.observations);
        let tmp_sats = process_data_once_a_inf(tp, betas.max_tp, time_interval, obs_seq);
        //println!(" {:?}", tmp_sats);
        // pass result to insertion
        (betas.insert_data)(betas, tp, tmp_sats.start, tmp_sats.end, !tmp_sats.is_empty())
    } else {
        vec![0..0]
    }
}


pub fn once_insert_a_inf(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    todo!()
}

fn process_data_once_a_inf(tp: usize, highest: Option<usize>, _interval: TimeInterval, _obs_seq : &mut ObservationSequence) -> Range<usize> {
    todo!()
}


pub fn process_time_once_a_inf(betas: &mut BetaSatisfaction, _time_interval: TimeInterval, _obs_seq: &mut ObservationSequence, range: Range<usize>) -> Vec<Range<usize>> {
    todo!()
}
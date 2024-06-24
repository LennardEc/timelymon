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

pub fn update_variant_a_inf(betas: &mut BetaSatisfaction, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
    /*let (lower_sats, upper_sats) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.satisfactions_sat_a, betas.min_tp, betas.max_tp);
    let (lower_park, upper_park) = range_a_b(relevant_tp.start, relevant_tp.end, &betas.parked, betas.min_tp, betas.max_tp);
    if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_none() && upper_park.is_none() {
        return vec![0..0]
    } else if lower_sats.is_some() && upper_sats.is_some() && lower_park.is_none() && upper_park.is_none() {
        // no parked values
        let lower_ind = lower_sats.unwrap();
        let upper_ind = upper_sats.unwrap();
        (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1)
    } else if lower_sats.is_none() && upper_sats.is_none() && lower_park.is_some() && upper_park.is_some() {

        let mut res = Vec::new();
        let lower_parked_ind = lower_park.unwrap();
        let upper_parked_ind = upper_park.unwrap();
        for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
            let mut tmp = (betas.insert_data)(betas, sats_tp, sats_range.start, sats_range.end, true);
            res.append(&mut tmp);
        }
        res
    } else {
        let mut res = Vec::new();
        let lower_ind = lower_sats.unwrap();
        let upper_ind = upper_sats.unwrap();
        let mut x = (betas.process_time)(betas, time_interval, obs_seq, lower_ind..upper_ind+1);
        res.append(&mut x);

        // parked values
        let lower_parked_ind = lower_park.unwrap();
        let upper_parked_ind = upper_park.unwrap();
        for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, lower_parked_ind..upper_parked_ind+1) {
            let mut tmp = (betas.insert_data)(betas, sats_tp, sats_range.start, sats_range.end, true);
            res.append(&mut tmp);
        }
        res
    }*/
    todo!()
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
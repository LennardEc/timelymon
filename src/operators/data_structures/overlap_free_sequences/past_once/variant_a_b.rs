use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfactionA, OverlapFreeSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::run_band;
use crate::operators::data_structures::runs::fold::{fold_grouped, insert_run, Pending};
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::runs::rules::Once;
use crate::operators::data_structures::overlap_free_sequences::shared_logic::{park_a_b_generic, process_unpark_a_b_generic};
use crate::operators::data_structures::overlap_free_sequences::types::PastSatA;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_b(
    betas: &mut BetaSatisfactionA,
    tp: usize,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let (start, end, init) = process_data_once_a_b(tp, time_interval, obs_seq);
    once_insert_a_b(betas, tp, start, end, init)
}

fn process_data_once_a_b(
    tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> (usize, usize, bool) {
    match handle_once_time_a_b(tp, obs_seq, interval) {
        Some(range) => (range.start, range.end, true),
        None => (0, 0, false),
    }
}

fn once_insert_a_b(
    betas: &mut BetaSatisfactionA,
    tp: usize,
    lowest: usize,
    highest: usize,
    init: bool,
) -> Vec<Range<usize>> {
    //park or insert
    if !init {
        return park_a_b_generic(
            &mut betas.parked,
            &mut betas.min_tp_parked,
            &mut betas.max_tp_parked,
            tp,
            PastSatA::new((tp, lowest, highest)),
        );
    }

    betas.min_tp = min_tp(betas.min_tp, tp);
    betas.max_tp = max_tp(betas.max_tp, highest);
    insert_run::<_, Once>(&mut betas.satisfactions, PastSatA::new((tp, lowest, highest)))
}

fn process_unpark_once_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<(usize, Range<usize>)> {
    process_unpark_a_b_generic(
        &mut betas.parked,
        &mut betas.min_tp_parked,
        &mut betas.max_tp_parked,
        time_interval,
        obs_seq,
        range,
        handle_once_time_a_b,
    )
}

pub fn update_variant_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    let sats = run_band(
        relevant_tp.start,
        relevant_tp.end,
        &betas.satisfactions,
        Band::Witnesses,
        betas.min_tp,
        betas.max_tp,
    );
    let parked = run_band(
        relevant_tp.start,
        relevant_tp.end,
        &betas.parked,
        Band::Witnesses,
        betas.min_tp_parked,
        betas.max_tp_parked,
    );

    // the runs first, then the parked betas the band places
    let mut res = match sats {
        Some(span) => process_time_once_a_b(betas, time_interval, obs_seq, span),
        None => Vec::new(),
    };
    if let Some(span) = parked {
        for (sats_tp, sats_range) in process_unpark_once_a_b(betas, time_interval, obs_seq, span) {
            res.append(&mut once_insert_a_b(
                betas,
                sats_tp,
                sats_range.start,
                sats_range.end,
                true,
            ));
        }
    }
    res
}

fn process_time_once_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let mut pending = Vec::new();
    for index in range {
        let sat = betas.satisfactions[index].clone();
        let reach = if sat.lowest_tp == sat.highest_tp {
            handle_once_time_a_b(sat.highest_tp, obs_seq, time_interval)
        } else {
            handle_once_time_a_b_2(sat, obs_seq, time_interval)
        };
        if let Some(r) = reach {
            pending.push(Pending::both(index, r.start, r.end));
        }
    }

    let Some(&Pending { highest: Some(last_upper), .. }) = pending.last() else {
        return vec![];
    };
    betas.set_max_tp(last_upper);
    fold_grouped::<_, Once>(&mut betas.satisfactions, &pending)
}

fn handle_once_time_a_b(
    beta_tp: usize,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<Range<usize>> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
    match obs_seq.associated_interval_ts_exact(
        up_ts + interval.get_start(),
        low_ts + interval.get_raw_end(),
        Past,
    ) {
        Literal(b) => Some(b..b),
        Interval(a, b) => Some(a..b),
        _ => None,
    }
}

fn handle_once_time_a_b_2(
    beta: PastSatA,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<Range<usize>> {
    let lower_range = handle_once_time_a_b(beta.lowest_tp, obs_seq, interval);
    let upper_range = handle_once_time_a_b(beta.highest_tp, obs_seq, interval);
    match (lower_range.clone(), upper_range.clone()) {
        (None, None) => None,
        (Some(_), None) => lower_range,
        (None, Some(_)) => upper_range,
        (Some(i), Some(j)) => Some(i.start..j.end),
    }
}

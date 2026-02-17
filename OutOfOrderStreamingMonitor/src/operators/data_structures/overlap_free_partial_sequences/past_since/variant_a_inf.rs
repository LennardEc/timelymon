use std::cmp::{max, min};
use std::ops::Range;
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{BetaAlphaSequenceAInf, PastSatsA, SearchableSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::shared_functionalities::{find_index_sat_a, find_neighbours_sat_a, init_sat_a, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::compressed_updates_past_ab;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSatA};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, overlaps_or_adjacent, remove_loop_past_generic};
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

pub fn insert_beta_variant(beta_alpha: &mut BetaAlphaSequenceAInf, valuation: Valuation, tp: usize, obs_seq: &mut ObservationSequence) -> (Valuation, Vec<Range<usize>>) {
    let relevant_seq = insert_beta_relevant_sequence(&beta_alpha.satisfactions, tp);
    let sat = insert_beta_compute_sat(relevant_seq, obs_seq, beta_alpha.interval, tp);
    insert_into_sats(beta_alpha, valuation.clone(), sat)
}

fn overlap(tp: usize, seq_low: usize, seq_high: usize, out_low: usize, out_high: usize) -> (Range<usize>, bool)  {
    let lower = max(seq_low, out_low);
    let upper = min(seq_high, out_high);
    if lower <= upper && lower > tp { (lower..upper, true) } else { (seq_low..seq_low, false) }
}

fn insert_beta_compute_sat(relevant_seq: Intervals, obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> PastSatA {
    let (seq_low, seq_up) = if let Interval(seq_low, seq_up) = relevant_seq { (seq_low, seq_up) } else { (tp, tp) };

    let (out_low, out_up) = if let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) {
        match obs_seq.associated_lower_bound_ts(up_ts + interval.get_raw_start()) {
            InfinityIntervalsReturn::Literal(b) => (b, b),
            InfinityIntervalsReturn::Interval(a, b) => (a, b),
            InfinityIntervalsReturn::Empty => (tp, tp)
        }
    } else { (tp, tp) };

    let (actual_out, init) = overlap(tp, seq_low, seq_up, out_low, out_up);
    init_sat_a(tp, seq_low, actual_out.start, seq_up, actual_out.end, init)
}

fn insert_into_sats(beta_alpha: &mut BetaAlphaSequenceAInf, valuation: Valuation, sat: PastSatA) -> (Valuation, Vec<Range<usize>>) {
    if let Some(sats) = beta_alpha.subscribers.get_mut(&valuation) {
        sats.min_tp = min_tp(sats.min_tp, sat.current_tp);
        sats.max_tp = max_tp(sats.max_tp, sat.current_tp);
        (valuation, if sat.init { insert_into_satisfactions(sats, sat) } else { insert_into_park(sats, sat) })
    } else {
        let res = if sat.init {
            let res = sat.lowest_out..sat.highest_out + 1;
            let new_sats = PastSatsA {
                parked: vec![], min_tp: Some(sat.current_tp), max_tp: Some(sat.current_tp), satisfactions: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            vec![res]
        } else {
            let new_sats = PastSatsA {
                satisfactions: vec![], min_tp: Some(sat.current_tp), max_tp: Some(sat.current_tp), parked: vec![sat],
            };
            beta_alpha.subscribers.insert(valuation.clone(), new_sats);
            vec![]
        };
        (valuation, res)
    }
}

fn insert_into_park(sats: &mut PastSatsA, sat: PastSatA) -> Vec<Range<usize>> {
    if sats.parked.is_empty() { sats.parked.push(sat); } else {
        sats.parked.insert(find_index_sat_a(&sats.parked, sat.current_tp).unwrap(), sat); }
    vec![]
}

fn insert_into_satisfactions(sats: &mut PastSatsA, sat: PastSatA) -> Vec<Range<usize>> {
    let (opt_pred, opt_succ) = find_neighbours_sat_a(&sats.satisfactions, sat.current_tp);
    let pred_overlap = opt_pred.map_or(false, |pred_idx| {
        overlaps_or_adjacent(sats.satisfactions[pred_idx].highest_out, sat.lowest_out)
    });

    let succ_overlap = opt_succ.map_or(false, |succ_idx| {
        overlaps_or_adjacent(sat.highest_out, sats.satisfactions[succ_idx].lowest_out)
    });

    if !pred_overlap && !succ_overlap {
        let index = if sats.satisfactions.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
        let res = vec![sat.lowest_out..sat.highest_out+1];
        sats.satisfactions.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        insert_handle_pred(sats, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ(sats, sat,opt_succ.unwrap())
    } else {
        insert_handle_pred_succ(sats, sat.highest_out, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn insert_handle_pred(betas: &mut PastSatsA, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
    let pred = &mut betas.satisfactions[index];
    let mut res = Vec::with_capacity(2);

    if sat.lowest_out < pred.lowest_out {
        res.push(sat.lowest_out..pred.lowest_out);
        pred.lowest_out = sat.lowest_out;
    }

    pred.current_tp = max(pred.current_tp, sat.current_tp);

    if pred.highest_out < sat.highest_out {
        res.push(pred.highest_out+1..sat.highest_out+1);
        pred.highest_out = sat.highest_out
    }

    pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
    res
}

fn insert_handle_succ(betas: &mut PastSatsA, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.satisfactions[index].clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = min(succ.lowest_seq, sat.lowest_seq);
    }

    for next_succ in remove_loop_past_generic(&mut betas.satisfactions, index+1, sat.highest_out).0 {
        ranges.push(succ.highest_out+1..next_succ.lowest_out);
        succ.current_tp  = next_succ.current_tp;
        succ.highest_out = next_succ.highest_out;
        succ.highest_seq = next_succ.highest_seq;
    }

    if succ.current_tp < sat.current_tp {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.current_tp = sat.current_tp;
        succ.highest_out = sat.highest_out;
        succ.highest_seq = sat.highest_seq;
    }

    // lower current tp but higher out
    if succ.highest_out < sat.highest_out {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.highest_out = sat.highest_out;
        succ.highest_seq = sat.highest_seq;
    }

    succ.prev_tp = min(succ.prev_tp, sat.prev_tp);

    betas.satisfactions[index] = succ;
    ranges
}

fn insert_handle_pred_succ(betas: &mut PastSatsA, highest: usize, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.satisfactions[succ_index].clone();
    let mut new_elem = betas.satisfactions.remove(pred_index);

    let mut res = vec![new_elem.highest_out+1..succ.lowest_out];

    // succ_index is shifted one left !remember
    let remove_stack = remove_loop_past_generic(&mut betas.satisfactions, pred_index, highest).0;
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest_out+1..next_succ.lowest_out);
        curr_succ.highest_out = next_succ.highest_out;
        curr_succ.current_tp  = next_succ.current_tp;
        curr_succ.highest_seq = next_succ.highest_seq;
    }

    if curr_succ.highest_out < highest {
        res.push(curr_succ.highest_out+1..highest+1);
        new_elem.highest_out = highest;
    } else {
        new_elem.highest_out = curr_succ.highest_out;
    };

    new_elem.highest_seq = max(curr_succ.highest_seq, highest);
    new_elem.current_tp  = max(curr_succ.current_tp, new_elem.current_tp);

    let insert_idx = pred_index.min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}



pub fn insert_alpha_variant(beta_alpha: &mut BetaAlphaSequenceAInf, tps: Vec<TransmissionRange>, obs_seq: &mut ObservationSequence) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps.into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    let mut results = Vec::new();
    for new_interval in new_intervals {
        for (valuation, sats) in &mut beta_alpha.subscribers {
            if sats.satisfactions.is_empty() && sats.parked.is_empty() { continue }
            results.push((valuation.clone(), insert_alpha_sats_update(sats, new_interval, beta_alpha.interval, obs_seq)));
        }
    }
    results
}

fn insert_alpha_sats_update(sats: &mut PastSatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    let park_a_op = sats.relevant_sats_parked_a_inf(new_interval);
    let mut res = Vec::new();
    if park_a_op.is_some() {
        let (lower_ind, upper_ind) = park_a_op.unwrap();
        for sat in insert_alpha_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            res.append(&mut insert_into_satisfactions(sats, sat));
        }
    }

    let ind_a_op  = sats.relevant_sats_a_inf(new_interval);
    if ind_a_op.is_none() { return res; }

    let (lower_ind, upper_ind) = ind_a_op.unwrap();
    let update_distance = lower_ind..upper_ind+1;
    let mut pending_updates = Vec::with_capacity(update_distance.len());
    for index in update_distance {
        if let Some((new_lower, new_upper)) = insert_alpha_sats_update_sat(sats, new_interval, interval, obs_seq, index) {
            pending_updates.push((index, new_lower, new_upper));
        }
    }

    if pending_updates.is_empty() { return res }

    let mut results = perform_alpha_updates(sats, pending_updates);
    results.append(&mut res);
    results
}

fn insert_alpha_sats_unpark(sats: &mut PastSatsA, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<PastSatA> {
    let (lower, upper) = new_interval.flatten();
    let mut to_remove = Vec::new();

    for index in lower_ind..=upper_ind {
        let Some(sat) = sats.parked.get_mut(index) else { continue };

        let connects = (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) && (sat.highest_seq < upper || sat.highest_out < sat.highest_seq) ;
        if !connects { continue }

        sat.highest_seq = max(sat.highest_seq, upper);
        let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) else { continue };
        if sat.highest_seq < new_low { break }

        if sat.highest_out < sat.highest_seq {
            sat.highest_out = sat.highest_seq;
            sat.init = true;
        }

        if new_low > sat.lowest_out {
            sat.lowest_out = new_low;
            sat.init = true;
        }

        if sat.init {
            to_remove.push(index);
        }
    }

    to_remove.iter().rev().map(|&i| sats.parked.remove(i)).collect::<Vec<_>>().into_iter().rev().collect()
}

fn insert_alpha_sats_update_sat(sats: &mut PastSatsA, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();

    let connects = sat.lowest_seq >= lower || sat.lowest_seq + 1 == lower || (sat.highest_seq >= lower && sat.highest_seq < upper);
    let needs_update = (sat.highest_seq < upper || sat.lowest_out > lower) && connects;
    if !needs_update { return None }

    let mut lower_op = None;
    let mut upper_op = None;

    if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) {
        sat.highest_seq = max(upper, sat.highest_seq);
        upper_op = (sat.highest_out < upper).then_some(upper);
        lower_op = (new_low < sat.lowest_out).then_some(new_low);
    }

    if sat.prev_tp != sat.current_tp {
        if let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp) {
            if new_low < sat.lowest_out {
                lower_op = Some(new_low);
            }
        }
    }

    match (lower_op, upper_op) {
        (Some(low), Some(up)) => Some((low, up)),
        (None, Some(x)) | (Some(x), None) => Some((x, x)),
        (None, None) => None,
    }
}

fn insert_alpha_compute_sat(obs_seq: &mut ObservationSequence, interval: TimeInterval, tp: usize) -> Option<usize> {
    let (_, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    match obs_seq.associated_lower_bound_ts(up_ts + interval.get_raw_start()) {
        InfinityIntervalsReturn::Literal(b) => { Some(b) }
        InfinityIntervalsReturn::Interval(a, _) => { Some(a) }
        _ => { None }
    }
}

fn perform_alpha_updates(sats: &mut PastSatsA, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut results = Vec::new();
    let mut off_set = 0usize;

    while number_of_updates >= update_counter {
        let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop_past_generic(&mut sats.satisfactions, adjusted_beta_index + 1, new_highest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_beta = &mut sats.satisfactions[adjusted_beta_index];

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }

        if remove_stack.is_empty() { update_counter += 1; }

        for next_succ in remove_stack {
            results.push(new_beta.highest_out+1..next_succ.lowest_out);
            new_beta.current_tp = next_succ.current_tp;
            new_beta.highest_out = next_succ.highest_out;
            new_beta.highest_seq = next_succ.highest_seq;
        }

        if new_beta.highest_out < new_highest {
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }
    }
    results
}





pub fn update_time_variant(beta_alpha: &mut BetaAlphaSequenceAInf, obs_seq: &mut ObservationSequence, relevant_range: Range<usize>, tp: usize) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let mut result = Vec::new();
    if beta_alpha.satisfactions.is_empty() { return result; }

    let new_interval_op = beta_alpha.satisfactions.get_suffix(tp);
    for (valuation, sats) in beta_alpha.subscribers.iter_mut() {
        if sats.satisfactions.is_empty() && sats.parked.is_empty() { continue }
        let res = update_time_sats(sats, new_interval_op, beta_alpha.interval, obs_seq, &relevant_range, tp);
        result.push((valuation.clone(), res));
    }
    result
}

fn update_time_sats(sats: &mut PastSatsA, new_interval_op: Option<Intervals>, interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_range: &Range<usize>, _tp: usize) -> Vec<Range<usize>> {
    if new_interval_op.is_none() { return Vec::new(); }
    let new_interval = new_interval_op.unwrap();
    let relevant_interval = Interval(relevant_range.start, relevant_range.end);
    let range_opt = sats.relevant_sats_a_inf(relevant_interval);
    let parked_opt = sats.relevant_sats_parked_a_inf(relevant_interval);

    if range_opt.is_none() && parked_opt.is_none() { return vec![] }

    let mut delayed_updates = Vec::new();
    if parked_opt.is_some() {
        let (lower_ind, upper_ind) = parked_opt.unwrap();
        for sat in time_sats_unpark(sats, lower_ind, upper_ind, new_interval, interval, obs_seq) {
            delayed_updates.push(sat);
        }
    }

    let (lower_ind, upper_ind) = range_opt.unwrap_or((1,0));
    let mut pending_updates_raw = Vec::with_capacity((lower_ind..upper_ind).len());
    for index in lower_ind..upper_ind+1 {
        if let Some((new_lower, new_upper)) = time_update_sats(sats, interval, obs_seq, index) {
            pending_updates_raw.push((index, new_lower, new_upper));
        }
    }

    if pending_updates_raw.is_empty() && delayed_updates.is_empty() { return vec![] }
    let (pending_updates, mut decompression_results) = compressed_updates_past_ab(pending_updates_raw, sats);
    if pending_updates.is_empty() && delayed_updates.is_empty() { return decompression_results }

    let mut results = if !pending_updates.is_empty() { perform_time_updates(sats, pending_updates) } else { vec![] };
    for update in delayed_updates {
        results.append(&mut insert_into_satisfactions(sats, update));
    }

    results.append(&mut decompression_results);
    results
}

fn time_update_sats(sats: &mut PastSatsA, interval: TimeInterval, obs_seq: &mut ObservationSequence, index: usize) -> Option<(usize, usize)> {
    let sat = sats.satisfactions.get_mut(index)?;

    if sat.prev_tp == sat.current_tp {
        let new_low = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp)?;
        let l = (new_low < sat.lowest_out).then_some(new_low);
        let r = (sat.highest_out < sat.highest_seq).then_some(sat.highest_seq);

        return match (l, r) {
            (Some(x), Some(y)) => Some((x,y)),
            (Some(x), None) | (None, Some(x)) => Some((x,x)),
            (_,_) => None
        };
    }

    let prev_opt = insert_alpha_compute_sat(obs_seq, interval, sat.prev_tp);
    let curr_opt = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp);

    let compute_bounds = |new_low: usize| -> (Option<usize>, Option<usize>) {
        let l = (new_low <= sat.highest_seq && new_low < sat.lowest_out).then_some(new_low);
        let r = (sat.highest_out < sat.highest_seq).then_some(sat.highest_seq);
        (l, r)
    };

    match (prev_opt, curr_opt) {
        (Some(prev_new_low), Some(curr_new_low)) => {
            let (ll, rr) = compute_bounds(prev_new_low);
            let (lr, r) = compute_bounds(curr_new_low);

            let lower = ll.into_iter().chain(lr).min();
            let upper = rr.into_iter().chain(r).max();

            match (lower, upper) {
                (Some(x), Some(y)) => Some((x, y)),
                (Some(x), None) | (None, Some(x)) => Some((x, x)),
                (None, None) => None,
            }
        }
        (Some(new_low), None) | (None, Some(new_low)) => {
            let (l, r) = compute_bounds(new_low);

            match (l, r) {
                (Some(x), Some(y)) => Some((x,y)),
                (Some(x), None) | (None, Some(x)) => Some((x,x)),
                (_,_) => None
            }
        }
        (None, None) => {None}
    }
}

fn time_sats_unpark(sats: &mut PastSatsA, lower_ind: usize, upper_ind: usize, new_interval: Intervals, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<PastSatA> {
    let (lower, upper) = new_interval.flatten();
    let mut to_remove = Vec::new();

    for index in lower_ind..=upper_ind {
        let Some(sat) = sats.parked.get_mut(index) else { continue };

        let connects = (sat.lowest_seq >= lower || sat.lowest_seq+1 == lower) && sat.highest_seq <= upper;
        if !connects { continue }

        sat.highest_seq = max(upper, sat.highest_seq);
        let Some(new_low) = insert_alpha_compute_sat(obs_seq, interval, sat.current_tp) else { continue };
        if sat.highest_seq < new_low { break }

        if new_low <= sat.highest_seq && sat.lowest_out < new_low {
            sat.lowest_out = new_low;
            sat.init = true;
        }

        if sat.highest_out <= sat.highest_seq {
            sat.highest_out = sat.highest_seq;
            sat.init = true;
        }

        if sat.init {
            to_remove.push(index);
        }
    }

    to_remove.iter().rev().map(|&i| sats.parked.remove(i)).collect::<Vec<_>>().into_iter().rev().collect()
}

fn perform_time_updates(sats: &mut PastSatsA, pending_updates: Vec<(usize, Range<usize>)>) -> Vec<Range<usize>> {
    let number_of_updates = pending_updates.len()-1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, range) = pending_updates[update_counter].clone();
        let new_lowest  = range.start;
        let new_highest = range.end;
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop_past_generic(&mut sats.satisfactions, adjusted_beta_index+1, new_highest);
        off_set += new_off_set;
        update_counter += new_update_counter;

        if remove_stack.is_empty() { update_counter += 1 }

        // might be out of bounds after modifying the vector add check
        let new_beta = &mut sats.satisfactions[adjusted_beta_index];

        for next_succ in remove_stack {
            results.push(new_beta.highest_out+1..next_succ.lowest_out);
            new_beta.current_tp = next_succ.current_tp;
            new_beta.highest_out = next_succ.highest_out;
            new_beta.highest_seq = next_succ.highest_seq;
        }

        if new_lowest < new_beta.lowest_out {
            results.push(new_lowest..new_beta.lowest_out);
            new_beta.lowest_out = new_lowest;
        }

        if new_beta.highest_out < new_highest && new_highest <= new_beta.highest_seq {
            results.push(new_beta.highest_out+1..new_highest+1);
            new_beta.highest_out = new_highest;
        }
    }

    results
}

pub fn clean_up(beta_alpha: &mut BetaAlphaSequenceAInf, frontier_tp: usize, _obs_seq: &mut ObservationSequence, stats: &mut RangeStats) -> CleanUp  {
    fn _inner_new_min_tp(fst: Option<&PastSatA>, prev_min: Option<usize>) -> Option<usize> {
        if let Some(fs) = fst { min_tp(prev_min, fs.prev_tp) } else { prev_min }
    }

    let verdict = if let Some(_) = beta_alpha.satisfactions.has_gap(frontier_tp) {
        beta_alpha.subscribers.retain(|_, subs| {
            let sub_length = subs.satisfactions.len();
            let mut running_index = 0usize;
            let mut up_opt: Option<usize> = None;
            loop {
                if let Some(sub) = subs.satisfactions.get(running_index) {
                    if sub.current_tp < frontier_tp && sub.highest_seq < frontier_tp { up_opt = Some(running_index); } else { break }
                } else { break }
                if running_index < sub_length { running_index += 1 } else { break }
            }

            if let Some(up) = up_opt {
                if up+1 == subs.satisfactions.len() { stats.register_remove(); } else {
                    let _ = subs.satisfactions.drain(..=up);
                    stats.register_modified();
                    subs.min_tp = _inner_new_min_tp(subs.satisfactions.first(), subs.min_tp);
                    let (n_min, n_max, n_n) = (subs.min_tp.unwrap_or(0), subs.max_tp.unwrap_or(0), subs.satisfactions.len());
                    stats.add_range(n_min as f64, n_max as f64, n_n);
                }
            } else { stats.register_nothing(); }
            !subs.satisfactions.is_empty()
        });
        if beta_alpha.subscribers.is_empty() { CleanUp::CleanUp } else { Keep }
    } else { Keep };

    match verdict { CleanUp::CleanUp => stats.register_remove(), Keep => stats.register_nothing() }
    let min_tps = beta_alpha.subscribers.iter()
        .map(|(_, beta)| beta.satisfactions.first())
        .filter(|opt| opt.is_some())
        .map(|opt| opt.unwrap().prev_tp).collect::<Vec<usize>>()
        .into_iter().min().unwrap_or(usize::MAX);

    if min_tps <= frontier_tp && min_tps > 0 { beta_alpha.satisfactions.clean_up(min_tps-1); }
    combined_verdict(verdict, if beta_alpha.satisfactions.satisfactions.is_empty() { CleanUp::CleanUp } else { Keep })
}
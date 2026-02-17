use std::cmp::{max, min};
use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::{PartialSequence};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{PastSats0, PastSatsA};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA};
use crate::operators::data_structures::shared_functionalities::{overlaps_or_adjacent, remove_loop_past_generic};
use crate::types::{Intervals};
use crate::types::Intervals::{Interval, Literal};

pub fn find_neighbours_sat_0(v: &Vec<PastSat0>, tp: usize) -> (Option<usize>, Option<usize>) {
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
        if v[0].lowest_out > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        let index = find_index_sat_0(v, tp);
        if index.is_none() {
            (Some(v.len()-1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind-1), None)
            } else {
                (Some(ind-1), Some(ind))
            }
        }
    }
}


pub fn find_index_sat_0(tmp : &Vec<PastSat0>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_sat_0(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

fn compare_sat_0(tup : &PastSat0, time_point : usize) -> i8 {
    let tup_tp = tup.tp;
    let lowest_tp = tup.lowest_out;
    if time_point > tup_tp {
        1
    } else if time_point < lowest_tp {
        -1
    } else {
        0
    }
}


// assumptions
//  v is not empty
//  the sat with tp will be unparked and hence have prev_tp==current_tp
pub fn find_neighbours_sat_a(v: &Vec<PastSatA>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.is_empty() {
        (None, None)
    } else if v.len() == 1 {
        if v[0].lowest_out > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }

    } else {
        //println!(" Find case 2 with {tp}");
        let index = find_index_sat_a(v, tp);
        if index.is_none() {
            (Some(v.len()-1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind-1), None)
            } else {
                (Some(ind-1), Some(ind))
            }
        }
    }
}


pub fn insert_beta_relevant_sequence(beta_alpha: &PartialSequence, tp: usize) -> Intervals {
    match beta_alpha.get_seq_suffix(tp) {
        None => Literal(tp),
        Some(intervals) => match intervals {
            Literal(a) => {
                if a + 1 == tp {
                    Interval(tp, a)
                } else {
                    Literal(tp)
                }
            }
            Interval(a, b) => {
                if tp+1 < a || tp >= b {
                    Literal(tp)
                } else {
                    Interval(tp, b)
                }
            }
        }
    }
}

pub fn find_index_sat_a(tmp : &Vec<PastSatA>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_sat_a(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end + 1) as usize);
}

fn compare_sat_a(tup : &PastSatA, time_point : usize) -> i8 {
    let tup_tp = tup.current_tp;
    let prev_tp = tup.prev_tp;

    if time_point > tup_tp {
        1
    } else if time_point < prev_tp {
        -1
    } else {
        0
    }
}

pub fn init_sat_0(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize) -> PastSat0 {
    PastSat0 { tp, lowest_seq, lowest_out, highest_seq, highest_out, init: true}
}

pub fn init_sat_a(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize, init: bool) -> PastSatA {
    PastSatA { prev_tp: tp, current_tp: tp, lowest_seq, lowest_out, highest_seq, highest_out, init,}
}

pub fn perform_alpha_updates_a(sats: &mut PastSatsA, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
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

pub fn overlap_a(tp: usize, seq_low: usize, seq_high: usize, out_low: usize, out_high: usize) -> (Range<usize>, bool)  {
    let lower = max(seq_low, out_low);
    let upper = min(seq_high, out_high);
    if lower <= upper && lower > tp { (lower..upper, true) } else { (seq_low..seq_low, false) }
}

pub fn perform_time_updates_a(sats: &mut PastSatsA, pending_updates: Vec<(usize, Range<usize>)>) -> Vec<Range<usize>> {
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


pub fn insert_into_park(sats: &mut PastSatsA, sat: PastSatA) -> Vec<Range<usize>> {
    if sats.parked.is_empty() { sats.parked.push(sat); } else {
        sats.parked.insert(find_index_sat_a(&sats.parked, sat.current_tp).unwrap(), sat); }
    vec![]
}

pub fn insert_into_satisfactions_a(sats: &mut PastSatsA, sat: PastSatA) -> Vec<Range<usize>> {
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
        insert_handle_pred_a(sats, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ_a(sats, sat, opt_succ.unwrap())
    } else {
        insert_handle_pred_succ_a(sats, sat.highest_out, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn insert_handle_pred_succ_a(betas: &mut PastSatsA, highest: usize, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.satisfactions[succ_index].clone();
    let mut new_elem = betas.satisfactions.remove(pred_index);

    let mut res = vec![new_elem.highest_out+1..succ.lowest_out];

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

fn insert_handle_pred_a(betas: &mut PastSatsA, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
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

fn insert_handle_succ_a(betas: &mut PastSatsA, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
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

    if succ.highest_out < sat.highest_out {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.highest_out = sat.highest_out;
        succ.highest_seq = sat.highest_seq;
    }

    succ.prev_tp = min(succ.prev_tp, sat.prev_tp);
    betas.satisfactions[index] = succ;
    ranges
}


pub fn insert_into_satisfactions(betas: &mut PastSats0, sat: PastSat0) -> Vec<Range<usize>> {
    let (opt_pred, opt_succ) = find_neighbours_sat_0(&betas.satisfactions, sat.tp);

    let pred_overlap = opt_pred.map_or(false, |pred_idx| {
        overlaps_or_adjacent(betas.satisfactions[pred_idx].highest_out, sat.lowest_out)
    });

    let succ_overlap = opt_succ.map_or(false, |succ_idx| {
        overlaps_or_adjacent(sat.highest_out, betas.satisfactions[succ_idx].lowest_out)
    });

    if !pred_overlap && !succ_overlap {
        let index = if betas.satisfactions.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
        let res = vec![sat.lowest_out..sat.highest_out+1];
        betas.satisfactions.insert(index, sat);
        res
    } else if pred_overlap && !succ_overlap {
        insert_handle_pred(betas, sat, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        insert_handle_succ(betas, sat, opt_succ.unwrap())
    } else {
        insert_handle_pred_succ(betas, sat, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn insert_handle_pred(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let pred = betas.satisfactions.get_mut(index).unwrap();
    pred.tp = max(sat.tp, pred.tp);
    let range = pred.highest_out+1..sat.highest_out+1;
    pred.highest_out = max(pred.highest_out, sat.highest_out);
    pred.highest_seq = max(pred.highest_seq, sat.highest_seq);
    vec![range]
}

fn insert_handle_succ(betas: &mut PastSats0, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.satisfactions[index].clone();

    if sat.lowest_out < succ.lowest_out {
        ranges.push(sat.lowest_out..succ.lowest_out);
        succ.lowest_out = sat.lowest_out;
        succ.lowest_seq = sat.lowest_seq;
    }

    for next_succ in remove_loop_past_generic(&mut betas.satisfactions, index+1, sat.highest_out).0 {
        ranges.push(succ.highest_out+1..next_succ.lowest_out);
        succ.tp = next_succ.tp;
        succ.highest_out = next_succ.highest_out;
        succ.highest_seq = next_succ.highest_seq;
    }

    if succ.highest_out < sat.highest_out {
        ranges.push(succ.highest_out+1..sat.highest_out+1);
        succ.highest_out = sat.highest_out;
        succ.highest_seq = sat.highest_seq;
    }

    betas.satisfactions[index] = succ;
    ranges
}

fn insert_handle_pred_succ(betas: &mut PastSats0, sat: PastSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
    let succ = betas.satisfactions[succ_index].clone();
    let mut new_elem = betas.satisfactions.remove(pred_index);

    let mut res = Vec::new();
    res.push(new_elem.highest_out+1..succ.lowest_out);

    let remove_stack = remove_loop_past_generic(&mut betas.satisfactions, pred_index, sat.highest_out).0;
    let mut curr_succ = remove_stack[0].clone();
    for next_succ in remove_stack.iter().skip(1) {
        res.push(curr_succ.highest_out+1..next_succ.lowest_out);
        curr_succ.highest_out = next_succ.highest_out;
        curr_succ.highest_seq = next_succ.highest_seq;
        curr_succ.tp = next_succ.tp;
    }

    if sat.highest_out > curr_succ.highest_out {
        res.push(curr_succ.highest_out+1..sat.highest_out+1);
        new_elem.highest_out = sat.highest_out;
        new_elem.highest_seq = sat.highest_seq;
    } else {
        new_elem.highest_out = curr_succ.highest_out;
        new_elem.highest_seq = curr_succ.highest_seq;
    }

    new_elem.tp = curr_succ.tp;

    let insert_idx = pred_index.min(betas.satisfactions.len());
    betas.satisfactions.insert(insert_idx, new_elem);
    res
}
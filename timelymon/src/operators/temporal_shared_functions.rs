use std::collections::{HashMap, HashSet};
use std::ops::Range;
use crate::types::Valuation;
use crate::operators::data_structures::partial_sequence::{PartialSequence, SatisfactionDs};
use crate::operators::future_temporal::future_operators::mem_until;
use crate::operators::non_temporal_shared_functions::split_keys_values;
use crate::operators::past_temporal::past_operators::mem_since;
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;

pub fn deduplicated_output(vals : Vec<(usize, Vec<Constant>)>, results : &mut HashMap<usize, Vec<Valuation>>, unique_res : &mut HashMap<usize, HashSet<Vec<Constant>>>) {
    for (tp_tmp, sat) in vals {
        let has_tp = unique_res.contains_key(&tp_tmp);
        let is_in_set = if has_tp { unique_res.entry(tp_tmp).or_default().contains(&sat) } else { false };
        if !is_in_set {
            results.entry(tp_tmp)
                .or_insert(Vec::new())
                .push(sat.clone());
            unique_res.entry(tp_tmp).or_default().insert(sat.clone());
        }
    }
}

pub fn not_deduplicated_output(vals : Vec<(usize, Vec<Constant>)>, results : &mut HashMap<usize, Vec<Valuation>>, _unique_res : &mut HashMap<usize, HashSet<Vec<Constant>>>) {
    for (tp_tmp, sat) in vals {
        results.entry(tp_tmp)
            .or_insert(Vec::new())
            .push(sat.clone());
    }
}

pub fn compute_alpha_satisfactions(alpha_ds: &mut PartialSequence, time_table: &HashMap<usize, usize>, time_interval: TimeInterval, beta_or_alpha : bool, record: Vec<Constant>, ) -> Vec<(usize, Vec<Constant>)> {
    let out = if beta_or_alpha {
        alpha_ds.single_output(record)
    } else {
        alpha_ds.output()
    };

    //println!("{:?}", out);

    let fun = if alpha_ds.since_or_until {mem_since} else {mem_until};
    let mut new_res = Vec::with_capacity(out.len());

    out.iter().for_each(|(valuation, vals, bound)| {
        if vals.len() > 0 {
            let beta_ts = *time_table.get(&bound).unwrap_or(&0);

            // create vector here and store all tps for a valuation instead
            // vec<(Valuation, Vec<usize>)>


            for i in vals[0]..vals[1] + 1 {
                //print!(" {i} ");
                // if default use obsseq to potentially approximate
                let alpha_ts = *time_table.get(&i).unwrap_or_else( || {println!("  Default hit");&0});
                /*for (tp_, ts_) in time_table.clone().iter().sorted() {
                    println!("{:?} -> {:?}", tp_, ts_);
                }*/
                if fun(beta_ts, alpha_ts, time_interval) {
                    //println!("   true");
                    new_res.push((i, valuation.clone()));
                } else {
                    //println!("   false");
                }
            }
        }
    });

    return new_res;
}


// for since and until
pub fn process_beta(
    tp: usize, tp_to_ts: &mut HashMap<usize, usize>,
    tuple: Vec<Constant>, rhs_index_location: Vec<usize>, alphas: &mut HashMap<Vec<Constant>, PartialSequence>,
    interval: TimeInterval, mode: bool, unique_beta: &mut HashMap<usize, HashSet<Vec<Constant>>>) -> Vec<(usize, Vec<Constant>)> {
    let key_assignments = split_keys_values(tuple.clone(), rhs_index_location);

    // prevent duplication
    if unique_beta.contains_key(&tp) && unique_beta.entry(tp).or_default().contains(&tuple) {
        return vec![]
    }

    // get alpha
    if !alphas.contains_key(&key_assignments) {
        alphas.insert(key_assignments.clone(), PartialSequence::empty(mode));
    };

    // add subscriber
    let alphas_ds = alphas.entry(key_assignments).or_default();
    alphas_ds.add_subscriber(tuple.clone(), tp);

    // add new beta
    unique_beta.entry(tp).or_default().insert(tuple.clone());

    // check output
    let res = alphas_ds.subscriber.len();
    let mut satisfied = Vec::with_capacity(1 + res);

    // check if interval includes bound
    if match interval.get_start() { None => false, Some(x) => x == 0} {
        satisfied.push((tp, tuple.clone()));
    };

    let mut sat1 = Vec::with_capacity(alphas_ds.subscriber.len());
    sat1.append(&mut compute_alpha_satisfactions(alphas_ds, &tp_to_ts, interval, true, tuple));
    satisfied.append(&mut sat1);

    return satisfied;
}

// split process alpha into process and store, also for beta

pub fn store_alpha(tp: usize, tuple: Vec<Constant>, alphas: &mut HashMap<Vec<Constant>, PartialSequence>, mode: bool) {
    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    // also update all betas subscribed to the index entry or create an entry
    if !alphas.contains_key(&tuple) {
        let mut ds = PartialSequence::empty(mode);
        ds.insert(tp);
        alphas.insert(tuple.clone(), ds);
    } else {
        alphas.entry(tuple.clone()).or_default().insert(tp);
    }
}

pub fn process_alpha(tuple: Vec<Constant>, alphas: &mut HashMap<Vec<Constant>, PartialSequence>, tp_to_ts: &mut HashMap<usize, usize>, interval: TimeInterval) -> Vec<(usize, Vec<Constant>)> {
    let alpha_ds = alphas.entry(tuple).or_default();
    let mut subs_length = 0;
    alpha_ds.subscriber.iter().for_each(|(_k,v)| subs_length += v.len());
    let mut res = Vec::with_capacity(subs_length);
    res.append(&mut compute_alpha_satisfactions(alpha_ds, &tp_to_ts, interval, false, vec![]));
    return res;
}


// for since and until
/*pub fn process_alpha(tp: usize, tp_to_ts: &mut HashMap<usize, usize>, tuple: Vec<Constant>, alphas: &mut HashMap<Vec<Constant>, PartialSequence>, interval: TimeInterval, mode : bool, ) -> Vec<(usize, Vec<Constant>)> {
    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    // also update all betas subscribed to the index entry or create an entry
    if !alphas.contains_key(&tuple) {
        let mut ds = PartialSequence::empty(mode);
        ds.insert(tp);
        alphas.insert(tuple.clone(), ds);
    } else {
        alphas.entry(tuple.clone()).or_default().insert(tp);
    }

    let alpha_ds = alphas.entry(tuple).or_default();
    let mut subs_length = 0;
    alpha_ds.subscriber.iter().for_each(|(_k,v)| subs_length += v.len());
    let mut res = Vec::with_capacity(subs_length);
    res.append(&mut compute_alpha_satisfactions(alpha_ds, &tp_to_ts, interval, false, vec![]));
    return res;
}*/

pub fn stream_deduplicated_output(vals : Vec<usize>, tuple: Vec<Constant>, results : &mut HashMap<usize, (HashSet<Valuation>, Vec<Valuation>)>) {
    for tp_tmp in vals {
        if let Some(res) = results.get_mut(&tp_tmp) {
            if res.0.insert(tuple.clone()) {
                res.1.push(tuple.clone())
            }
        } else {
            let tmp = results.entry(tp_tmp).or_insert((HashSet::new(), Vec::new()));
            tmp.0.insert(tuple.clone());
            tmp.1.push(tuple.clone());
        }
    }
}

pub fn stream_not_deduplicated_output(vals : Vec<usize>, tuple: Vec<Constant>, results : &mut HashMap<usize, (HashSet<Valuation>, Vec<Valuation>)>) {
    for tp_tmp in vals {
        results.entry(tp_tmp).or_insert((HashSet::new(), Vec::new())).1.push(tuple.clone());
    }
}

pub fn stream_out(vals : Vec<usize>, tuple: Vec<Constant>, results : &mut HashMap<usize, Vec<Valuation>>) {
    for tp_tmp in vals {
        results.entry(tp_tmp).or_insert(Vec::new()).push(tuple.clone());
    }
}

pub fn stream_out_range(vals : Vec<Range<usize>>, tuple: Vec<Constant>, results : &mut HashMap<usize, Vec<Valuation>>) {
    for tp_tmp in vals {
        for tp in tp_tmp {
            results.entry(tp).or_insert(Vec::new()).push(tuple.clone());
        }
    }
}

pub fn stream_out_range1(vals : Vec<Range<usize>>, tuple: Vec<Constant>, results : &mut HashMap<usize, Vec<Valuation>>, f: String) {
    for tp_tmp in vals {
        for tp in tp_tmp {
            if tp == 3 {
                println!("{:?}", f);
            }
            results.entry(tp).or_insert(Vec::new()).push(tuple.clone());
        }
    }
}

pub fn process_interval(val : &mut (usize,usize,usize,bool), lower: usize, upper: usize) -> Vec<usize> {
    return if val.3 {
        let left_interval = if val.1 > lower {
            let x = lower..val.1;
            val.1 = lower;
            x
        } else {0..0};

        let right_interval = if val.2 < upper {
            let x = val.2+1..upper+1;
            val.2 = upper;
            x
        } else {0..0};

        left_interval.chain(right_interval).collect::<Vec<usize>>()
    } else {
        val.1 = lower;
        val.2 = upper;
        val.3 = true;
        (lower..upper+1).collect::<Vec<usize>>()
    }
}
pub fn process_literal(val : &mut (usize,usize,usize,bool), tp: usize) -> Vec<usize> {
    return if val.3 {
        // check relevancy
        if tp < val.2 && val.1 < tp {
            return vec![]
        }

        let left_interval = if val.1 > tp {
            let x = tp..val.1;
            val.1 = tp;
            x
        } else if val.2 < tp {
            let x = val.2+1..tp+1;
            val.2 = tp;
            x
        } else {0..0};

        left_interval.collect::<Vec<usize>>()
    } else {
        val.1 = tp;
        val.2 = tp;
        val.3 = true;
        vec![tp]
    }
}
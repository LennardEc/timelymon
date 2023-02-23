use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::{Debug, Formatter};
use std::iter::FromIterator;
use rustyline::CompletionType::List;
use timely::dataflow::{Stream, Scope};
use timely::dataflow::operators::Operator;
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::generic::OutputHandle;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::{Map, Filter as timely};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::Notificator;
use timely::dataflow::operators::generic::FrontierNotificator;
use timely::dataflow::operators::generic::FrontieredInputHandle;
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::channels::Content;
use timely::dataflow::channels::pact::Pipeline;

use timeunits::{TimeInterval, TS};
use constants::calculate_hash;
use parser::formula_syntax_tree::Arg;
use dataflow_constructor::dataflow_constructor::Record;
use dataflow_constructor::SatisfactionDs::{SatisfactionDs, NaiveSatisfactionDs};
use TP;

// We need to use Record instead of D, because we need to be able to access the
// individual data elements and perform .get operations on the vector. I need
// to know that it is a vector in order to use its functions.
pub trait Operators<G: Scope<Timestamp=Product<RootTimestamp, usize>>> {
    fn join(&self, 
            visitor: &mut usize,
            rhs_stream: &Stream<G, Record>, 
            lhs_attrs: &Vec<String>, 
            rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>);

    fn union(&self, 
            visitor: &mut usize,
             rhs_stream: &Stream<G, Record>, 
             lhs_attrs: &Vec<String>, 
             rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>);

    fn anti_join(&self,
                 visitor: &mut usize,
                 rhs_stream: &Stream<G, Record>,
                 lhs_attrs: &Vec<String>,
                 rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>);

    fn projection(&self,
                  visitor: &mut usize,
                  attrs: &Vec<String>,
                  wanted_attrs: &Vec<String>)
                  -> (Vec<String>, Stream<G, Record>);
    
    fn since(&self,
             visitor: &mut usize,
             rhs_stream: &Stream<G, Record>,
             lhs_attrs: &Vec<String>,
             rhs_attrs: &Vec<String>,
             interval : TimeInterval)
        -> (Vec<String>, Stream<G, Record>);
    
    fn until(&self,
             visitor: &mut usize,
             rhs_stream: &Stream<G, Record>,
             lhs_attrs: &Vec<String>,
             rhs_attrs: &Vec<String>,
             interval : TimeInterval)
        -> (Vec<String>, Stream<G, Record>);

    fn filter(&self,
            visitor: &mut usize,
              attrs: Vec<String>,
              var: String,
              val: Arg) -> (Vec<String>, Stream<G, Record>);
    
    fn neg_filter(&self,
            visitor: &mut usize,
              attrs: Vec<String>,
              var: String,
              val: Arg) -> (Vec<String>, Stream<G, Record>);
}

impl<G: Scope<Timestamp=Product<RootTimestamp, usize>>> Operators<G> for Stream<G, Record> {    
    fn join(&self, visitor: &mut usize, rhs_stream: &Stream<G, Record>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>) {

        *visitor = visitor.clone()+1;
        // keys to join on
        let (new_attrs, lhs_key_indices, rhs_key_indices) 
            = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // data structures
        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();

        // Key distribution for internal partition
        let lhs_pact = key_exchange!(lhs_key_indices);
        let rhs_pact = key_exchange!(rhs_key_indices);

        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact,
                    "Join", None, move |lhs_input, rhs_input, output, notificator| {

            lhs_input.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    let (key, non_key) = split_keys(tuple, &lhs_key_indices);
                    save_keyed_tuple(&key, &non_key, *time, &mut lhs_stash);

                    let joined_tuples = join_with_rhs(key, non_key, *time, &rhs_stash);
                    joined_tuples.into_iter().for_each(|t| output.session(&time).give(t));
                });
                   
                notificator.notify_at(time.delayed(&time.time()));
            });
            
            rhs_input.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    let (key, non_key) = split_keys(tuple, &rhs_key_indices);
                    save_keyed_tuple(&key, &non_key, *time, &mut rhs_stash);

                    let joined_tuples = join_with_lhs(key, non_key, *time, &lhs_stash);
                    joined_tuples.into_iter().for_each(|t| output.session(&time).give(t));
                });
                   
                notificator.notify_at(time.delayed(&time.time()));
            });

            while let Some(cap) = notificator.next() {
                let timepoint = tp(*cap.0);
                
                lhs_stash.remove(&timepoint);
                rhs_stash.remove(&timepoint);
            }
        });

        (new_attrs, output_stream)
    }

    fn union(&self, visitor: &mut usize, rhs_stream: &Stream<G, Record>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>) {

        *visitor = visitor.clone()+1;
        let (new_attr_order, lhs_key_indices, rhs_key_indices) 
            = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        
        let mut acc_data = HashMap::new();

        let lhs_pact = key_exchange!(lhs_key_indices);
        let rhs_pact = key_exchange!(rhs_key_indices);

        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact,
                    "Union", None, move |lhs_input, rhs_input, output, notificator| {

            vec![(lhs_input, &lhs_key_indices), (rhs_input, &rhs_key_indices)]
                .into_iter().for_each(|(input, key_indices)| {

                input.for_each(|time, data| {
                    data.drain(..).for_each(|tuple| {
                        let ordered_tuple = reorder_attributes(tuple, key_indices);
                        let entry = acc_data.entry(tp(*time)).or_insert_with(HashSet::new);
                        
                        // Output data only if it is new.
                        if !entry.contains(&ordered_tuple) {
                            output.session(&time).give(ordered_tuple.clone());
                            entry.insert(ordered_tuple);
                        }
                    });

                    notificator.notify_at(time.delayed(&time.time()));
                });
            });

            while let Some(cap) = notificator.next() {
                let timepoint = tp(*cap.0);
                acc_data.remove(&timepoint);
            }
        });

        (new_attr_order.clone(), output_stream)
    }

    fn anti_join(&self, visitor: &mut usize, rhs_stream: &Stream<G, Record>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Record>) {
        *visitor = visitor.clone()+1;
        let (new_var_order, lhs_key_indices, rhs_key_indices)
            = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let lhs_pact = key_exchange!(lhs_key_indices);
        let rhs_pact = key_exchange!(rhs_key_indices);

        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();

        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact,
                    "Anti Join", None, move |lhs_input, rhs_input, output, notificator| {

            lhs_input.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    let ordered_tuple = reorder_attributes(tuple, &lhs_key_indices);
                    save_tuple(ordered_tuple, *time, &mut lhs_stash);
                });

                notificator.notify_at(time.delayed(&time.time()));
            });

            rhs_input.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    let ordered_tuple = reorder_attributes(tuple, &rhs_key_indices);
                    save_tuple(ordered_tuple, *time, &mut rhs_stash);
                });

                notificator.notify_at(time.delayed(&time.time()));
            });

            while let Some(cap) = notificator.next() {
                let timepoint = tp(*cap.0);

                let lhs = lhs_stash.remove(&timepoint).unwrap_or(HashSet::new());
                let rhs = rhs_stash.remove(&timepoint).unwrap_or(HashSet::new());

                lhs.difference(&rhs).for_each(|t| output.session(&cap.0).give(t.clone()));
            }
        });

        (new_var_order.clone(), output_stream)
    }

    fn projection(&self, visitor: &mut usize, attrs: &Vec<String>, unwanted_vars: &Vec<String>) -> (Vec<String>, Stream<G, Record>) {
        *visitor = visitor.clone()+1;
        let (indices, new_attrs) = get_wanted_indices(&attrs, &unwanted_vars);

        let stream = self.map(move |tuple| get_wanted_values(tuple, &indices));

        (new_attrs, stream)
    }

    fn since(&self, visitor: &mut usize, rhs_stream: &Stream<G, Record>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, Stream<G, Record>) {
        // update visitor
        *visitor = visitor.clone()+1;


        let (_, lhs_key_indices, rhs_key_indices) = find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // get the common subset and the location of the key variables in the rhs
        let (common_keys, rhs_index_location) = get_common_variables(rhs_attrs.clone(), lhs_attrs.clone());


        // TODO decide on method maybe just all keys for each side?
        // key exchanges
        let lhs_pact = key_exchange!(lhs_key_indices);
        let rhs_pact = key_exchange!(rhs_key_indices);

        // data structures
        // beta_tuple -> (tp, SatisfactionDs)
        let mut betas: HashMap<Record, Vec<(usize, NaiveSatisfactionDs)>> = HashMap::new();
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Record, NaiveSatisfactionDs> = HashMap::new();
        //alpha_assignment -> list of beta_tuples (associated with a certain alpha)
        let mut index: HashMap<Record, Vec<Record>> = HashMap::new();

        /*
            LHS receives a
            1. Create or insert tp_a into alphas
            2. Create or get entry of index
                 2.1 Iterate through all "subscribed" betas and insert tp_a
                 2.2 ?? Output and compute satisfactions ??
        */

        /*
            RHS receives b
            1. Get all satisfactions for alpha
            2. Create and slide satisfactionDs
            3. ?? output ??
            4. Create or insert beta into betas
            5. Create entry or "subscribe" to alpha in index
        */


        let output_stream = self.binary_notify(&rhs_stream, lhs_pact, rhs_pact, "Since", None,
                                               move |lhs_input, rhs_input,
                                                          output, notificator| {
                // left hand side
                lhs_input.for_each(|time, data| {
                    data.drain(..).for_each(|tuple| {
                        let tp = tp(*time);

                        // insert alpha tuple in data structure either by create a new entry or updating an existing one
                        if !alphas.contains_key(&*tuple.clone()) {
                            alphas.insert(tuple.clone(),NaiveSatisfactionDs::empty());
                        }

                        let mut ds = alphas.entry(tuple.clone()).or_default();
                        ds.insert(tp);

                        // also update all betas subscribed to the index entry or create an entry
                        index.entry(tuple.clone()).or_insert_with(Vec::new);

                        // iterate through all subscribers
                        for ent in index.entry(tuple.clone()).or_default() {
                            let mut tmp_beta = betas.entry(ent.clone()).or_default();
                            for tmp in tmp_beta {
                                tmp.1.insert(tp);
                            }

                        }
                    });

                    notificator.notify_at(time.delayed(&time.time()));
                });

                // right hand side
                rhs_input.for_each(|time, data| {
                    data.drain(..).for_each(|tuple| {
                        // check if beta exists if yes ignore (necessary?)
                        let tp = tp(*time);
                        let key_assignments = split_keys_values(tuple.clone(), rhs_index_location.clone());

                        // get alpha satisfactions for this beta
                        let prev_alphas = alphas.entry(key_assignments.clone()).or_default();
                        let mut ds = NaiveSatisfactionDs::init(prev_alphas.copy_satisfactions(), 0);
                        ds.slide_lower_bound(tp);
                        betas.insert(tuple.clone(), vec![(tp, ds)]);

                        // insert subset tuple into index and subscribe
                        // either insert new entry with empty values or insert with existing beta satisfactions
                        if !index.contains_key(&*key_assignments) {
                            index.insert(key_assignments.clone(), Vec::new());
                        }else {
                            let mut prev_betas = index.entry(key_assignments.clone()).or_default();
                            prev_betas.push(tuple.clone());
                        }
                    });

                    notificator.notify_at(time.delayed(&time.time()));
                });

                while let Some(cap) = notificator.next() {

                }
            });

        (rhs_attrs.clone(), output_stream)
    }

    /*fn since(&self, visitor: &mut usize, rhs_stream: &Stream<G, Record>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval : TimeInterval) -> (Vec<String>, Stream<G, Record>) {
        // update visitor
        todo!()
    }*/

    fn until(&self, visitor: &mut usize, rhs_stream: &Stream<G, Record>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval) -> (Vec<String>, Stream<G, Record>) {
        todo!()
    }
    
    fn filter(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg) -> (Vec<String>, Stream<G, Record>){
        *visitor = visitor.clone()+1;
        
        let indices = get_var_indices(&attrs, var);

        let output = timely::filter(self, move |tuple| {
            var_equals_val(tuple, &val, &indices)
        });

        (attrs, output)
    }
    
    fn neg_filter(&self, visitor: &mut usize, attrs: Vec<String>, var: String, val: Arg) -> (Vec<String>, Stream<G, Record>){
        *visitor = visitor.clone()+1;
        
        let indices = get_var_indices(&attrs, var);
        
        let output = timely::filter(self, move |tuple| {
            !var_equals_val(tuple, &val, &indices)
        });

        (attrs, output)
    }
}

/*fn save_beta(tuple: Record, time: Product<RootTimestamp, usize>, stash: &mut HashMap<Record, (usize, SatisfactionDs)>) {

    // check if beta exists if yes ignore
    // get alpha satisfactions for this beta

    // insert subset tuple into index and subscribe

    // either insert new entry with empty values or insert with existing beta satisfactions

    // create ds before

    let tp = tp(time);
    /*stash.entry(tuple)
        .or_insert_with(|| {
            let mut ds = NaiveSatisfactionDs {lower_bound: 0, satisfactions: vec![], returned_satisfactions : 0};
            SatisfactionDs::empty(&mut ds, t);
            (t, SatisfactionDs::insert(&mut ds, t))
        });*/
}

fn save_alpha(tuple: Record, time: Product<RootTimestamp, usize>, stash: &mut HashMap<Record, SatisfactionDs>) {
    // insert alpha tuple in data structure either by create a new entry or updating an existing one
    // also update all betas subscribed to the index entry or create an entry
    stash.entry(tuple)
         .or_insert_with(|| {
             let mut ds = NaiveSatisfactionDs {lower_bound: 0, satisfactions: vec![], returned_satisfactions : 0};
             SatisfactionDs::empty(&mut ds, 0);
             SatisfactionDs::insert(&mut ds, tp(time))
            })
         .insert(tp(time));
}*/


fn compute_ts_diff(current_tp: usize, tp_to_ts: &HashMap<usize, usize>) -> TS {
    if current_tp == 0 {return TS::flag(1);}

    if let Some(current_ts) = tp_to_ts.get(&current_tp) {
        let previous_tp = current_tp - 1;

        if let Some(previous_ts) = tp_to_ts.get(&previous_tp) {
            let ts_diff = current_ts - previous_ts;
            return TS::new(ts_diff);
        }
    }

    panic!("Computing timestamp difference with not enough information.")
}

fn clear_stash_for_tp(tp: usize, stash: &mut HashMap<usize, HashMap<TS, Vec<Record>>>) -> HashMap<TS, Vec<Record>> {
    stash.remove(&tp).unwrap_or(HashMap::new())
}

fn insert_data_in_stash(data: &mut Content<Record>, tp: usize, ts_diff: TS, stash: &mut HashMap<usize, HashMap<TS, Vec<Record>>>) {
    stash.entry(tp).or_insert_with(HashMap::new)
         .entry(ts_diff).or_insert_with(Vec::new)
         .append(&mut Vec::from_iter(data.iter().cloned()));
}

fn get_data_for_ts_diff(ts_diff: TS, mut tp_stash: HashMap<TS, Vec<Record>>) -> Vec<Record>{
    tp_stash.remove(&ts_diff)
            .unwrap_or(tp_stash.remove(&TS::infinity())
            .unwrap_or(Vec::new()))
}

fn get_wanted_indices(all: &Vec<String>, unwanted: &Vec<String>) -> (Vec<usize>, Vec<String>) {
    let mut indices = vec![];

    all.iter().enumerate().for_each(|(i, x)| {
        if !unwanted.contains(x) {
            indices.push(i);
        }
    });

    let mut attrs = all.clone();
    attrs.retain(|x| !unwanted.contains(&x));

    (indices, attrs)
}

fn get_wanted_values(tuple: Record, indices: &Vec<usize>) -> Record {
    let mut wanted_values = Vec::new();

    indices.iter().for_each(|&i| {
        if let Some(value) = tuple.get(i) {
            wanted_values.push(value.clone());
        }
    });

    wanted_values
}

fn join_matching_tuples<D: Eq+Clone>(keys: &Vec<D>, non_keys1: &Vec<D>, non_keys2: &Vec<D>) -> Vec<D> {
    let mut res: Vec<D> = (*keys).clone();
    res.append(&mut non_keys1.clone());
    res.append(&mut non_keys2.clone());
    res
}

pub fn split_keys_values(vec: Record, key_indices: Vec<usize>) -> Vec<Arg> {
    let mut keys = vec![];

    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push((*elem).clone());
        }
    });

    keys
}


pub fn split_keys<T: Clone>(vec: Vec<T>, key_indices: &Vec<usize>) -> (Vec<T>, Vec<T>) {
    let mut keys = vec![];
    let mut non_keys = vec![];

    key_indices.iter().for_each(|i| {
        if let Some(elem) = vec.get(*i) {
            keys.push((*elem).clone());
        }
    });
    vec.into_iter().enumerate().for_each(|(i, elem)| {
         if !key_indices.contains(&i) {
             non_keys.push(elem);
         }
    });

    (keys, non_keys)
}

// get the common variables and the location of the common variables in fst
pub fn get_common_variables(lhs: Vec<String>, rhs: Vec<String>) -> (Vec<String>, Vec<usize>) {
    let mut common = Vec::new();
    let mut index = Vec::new();

    lhs.clone().into_iter().enumerate().for_each(|(i, var_name)| {
            rhs.clone().into_iter().enumerate().for_each(|(j, var_name2)| {
                if var_name == var_name2 {
                    common.push(var_name.clone());
                    index.push(j);
                }
            })
        });

    (common, index)
}

// We assume here that all strings in 'fst' are unique and all strings in 'snd'
// are unique.
pub fn find_common_bound_variables(fst: Vec<String>, snd: Vec<String>) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = Vec::new();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();
    
    fst.clone().into_iter()
        .enumerate()
        .for_each(|(i, var_name)| {
            snd.clone().into_iter()
                .enumerate()
                .for_each(|(j, var_name2)| {
                   if var_name == var_name2 {
                       // First columns will be the common ones
                       new_var_name_order.push(var_name2);

                       lhs_key_indices.push(i);
                       rhs_key_indices.push(j);
                   }
                
                })
    });

    // After the common columns will be the non key columns from the first stream
    transfer_non_key_attrs_to(&mut new_var_name_order, fst, &lhs_key_indices);

    // Finally we add the non key columns from the second stream
    transfer_non_key_attrs_to(&mut new_var_name_order, snd, &rhs_key_indices);

    (new_var_name_order, lhs_key_indices, rhs_key_indices)
}

fn transfer_non_key_attrs_to(attrs: &mut Vec<String>, vec: Vec<String>, key_indices: &Vec<usize>) {
    let (_keys, mut non_keys) = split_keys(vec, key_indices);
    attrs.append(&mut non_keys);
}

fn save_keyed_tuple(key: &Record, non_key: &Record, time: Product<RootTimestamp, usize>, stash: &mut HashMap<usize, HashMap<Record, Vec<Record>>>) {
    stash.entry(tp(time)).or_insert_with(HashMap::new)
         .entry(key.clone()).or_insert_with(Vec::new)
         .push(non_key.clone());
}

fn save_tuple(tuple: Record, time: Product<RootTimestamp, usize>, stash: &mut HashMap<usize, HashSet<Record>>) {
    stash.entry(tp(time)).or_insert_with(HashSet::new)
         .insert(tuple);
}

fn join_with_other(key: Record, non_key: Record, time: Product<RootTimestamp, usize>, stash: &HashMap<usize, HashMap<Record, Vec<Record>>>) -> Vec<Record> {

    let mut joined_tuples = Vec::new();

    if let Some(ohs_timed_data) = stash.get(&tp(time)) {
        if let Some(ohs_non_keys) = ohs_timed_data.get(&key) {

            ohs_non_keys.into_iter().for_each(|ohs_non_key| {
                let joined_tuple = join_matching_tuples(&key,
                                                        &non_key,
                                                        &ohs_non_key);
                joined_tuples.push(joined_tuple)
            });
        }
    }

    joined_tuples
}

fn join_with_rhs(key: Record, non_key: Record, time: Product<RootTimestamp, usize>, rhs_stash: &HashMap<usize, HashMap<Record, Vec<Record>>>) -> Vec<Record> {

    let mut joined_tuples = Vec::new();

    if let Some(rhs_timed_data) = rhs_stash.get(&tp(time)) {
        if let Some(rhs_non_keys) = rhs_timed_data.get(&key) {
            
            rhs_non_keys.into_iter().for_each(|rhs_non_key| {
                let joined_tuple = join_matching_tuples(&key,
                                                        &non_key,
                                                        &rhs_non_key);
                joined_tuples.push(joined_tuple)
            });
        }
    }

    joined_tuples
}

fn join_with_lhs(key: Record, non_key: Record, time: Product<RootTimestamp, usize>, lhs_stash: &HashMap<usize, HashMap<Record, Vec<Record>>>) -> Vec<Record> {

    let mut joined_tuples = Vec::new();

    if let Some(lhs_timed_data) = lhs_stash.get(&tp(time)) {
        if let Some(lhs_non_keys) = lhs_timed_data.get(&key) {
            
            lhs_non_keys.into_iter().for_each(|lhs_non_key| {
                let joined_tuple = join_matching_tuples(&key,
                                                        &non_key,
                                                        &lhs_non_key);
                joined_tuples.push(joined_tuple)
            });
        }
    }

    joined_tuples
}

fn mem(stamp1 : usize, stamp2 : usize, interval : TimeInterval) -> bool {
    return mem_l(stamp1, stamp2, interval) && mem_r(stamp1, stamp2, interval);
}

fn mem_l(stamp1 : usize, stamp2 : usize, interval : TimeInterval) -> bool {
    return stamp1 + interval.get_start() <= stamp2;
}

fn mem_r(stamp1 : usize, stamp2 : usize, interval : TimeInterval) -> bool {
    return stamp1 + interval.get_end() >= stamp2;
}

fn tp(time: Product<RootTimestamp, usize>) -> usize {
    time.inner.clone()
}

fn reorder_attributes(tuple: Record, indices: &Vec<usize>) -> Record {
    split_keys(tuple, indices).0
}

fn get_var_indices(attrs: &Vec<String>, var: String) -> Vec<usize> {
    let mut indices = vec![];
    attrs.iter().enumerate().for_each(|(i, attr)| {
        if *attr == var {
            indices.push(i);
        }
    });

    indices
}

fn var_equals_val(tuple: &Record, val: &Arg, indices: &Vec<usize>) -> bool {
    let mut all_equal = true;

    indices.iter().for_each(|i| {
        if let Some(value) = tuple.get(*i) {
            if value != val {
                all_equal = false;
            }
        }
    });

    all_equal
}


#[cfg(test)]
mod test {
 use super::*;
 use std;
 use std::collections::HashMap;
 use timely;
 use timely::dataflow::operators::Probe;
 use timely::dataflow::operators::Input;
 use timely::dataflow::operators::Capture;
 use timely::dataflow::operators::capture::extract::Extract;
 use timely::dataflow::channels::pact::Pipeline;
 use parser::formula_syntax_tree::Arg;

 const NUM_WORKERS: usize = 10;

 #[test]
 fn sand_box() {
     let mut test : HashMap<i32, usize> = HashMap::new();

     test.insert(1,1);
     test.entry(1).or_insert_with(|| 2);
     test.entry(2).or_insert_with(|| 100);

     println!("{}", test.get(&1).unwrap());
     println!("{}", test.get(&2).unwrap());
 }

 #[test]
 fn mem_test() {
     // memL 4 + 2 <= 8 and memR 8 <= 4 + 4
     assert_eq!(true, mem(4,8, TimeInterval::new(TS::new(2), TS::new(4))));

     // memL 2 + 0 <= 3 and memR 3 <= 2+6
     assert_eq!(true, mem(2,3, TimeInterval::new(TS::new(0), TS::new(6))));

     // memL 1 + 2 <= 3 and memR 3 <= 2+4
     assert_eq!(true, mem(1,3, TimeInterval::new(TS::new(2), TS::new(4))));

     // 8 <= 4 + 3 violates memR
     assert_eq!(false, mem(3,8, TimeInterval::new(TS::new(2), TS::new(4))));

     // 7 + 2 <= 8 violates memL
     assert_eq!(false, mem(7,8, TimeInterval::new(TS::new(2), TS::new(4))));

     // 2 + 2 <= 3 violates memL
     assert_eq!(false, mem(2,3, TimeInterval::new(TS::new(2), TS::new(4))))
 }

    #[test]
    fn get_common_variables_test() {
        let vs1 = vec!["a".into(), "b".into(), "c".into()];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];

        let actual = get_common_variables(vs1, vs2);

        let expected =
            (vec!["a".into(), "b".into(), "c".into()], vec![3, 1, 0]);

        assert_eq!(expected, actual);

        let vs1 = vec!["a".into()];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];

        let actual = get_common_variables(vs1, vs2);

        let expected =
            (vec!["a".into()], vec![3]);

        assert_eq!(expected, actual);
    }

    #[test]
    fn split_keys_values_test() {
        let vs1 = vec!["a".into(), "b".into()];
        let data1 = vec![Arg::Str("a".parse().unwrap()), Arg::Str("b".parse().unwrap())];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];
        let data2 = vec![Arg::Str("c".parse().unwrap()), Arg::Str("b".parse().unwrap()), Arg::Str("w".parse().unwrap()), Arg::Str("a".parse().unwrap())];

        let (actual, order) = get_common_variables(vs1, vs2);

        let split_key_res = split_keys_values(data2, order);

        assert_eq!(vec![Arg::Str("a".parse().unwrap()), Arg::Str("b".parse().unwrap())], split_key_res);

        let vs1 = vec!["w".into(), "c".into()];
        let data1 = vec![Arg::Str("a".parse().unwrap()), Arg::Str("b".parse().unwrap())];
        let vs2 = vec!["c".into(), "b".into(), "w".into(), "a".into()];
        let data2 = vec![Arg::Str("c".parse().unwrap()), Arg::Str("b".parse().unwrap()), Arg::Str("w".parse().unwrap()), Arg::Str("a".parse().unwrap())];

        let (actual, order) = get_common_variables(vs1, vs2);

        let split_key_res = split_keys_values(data2, order);

        assert_eq!(vec![Arg::Str("w".parse().unwrap()), Arg::Str("c".parse().unwrap())], split_key_res);
    }

    #[test]
    fn index_data_structure_test() {
        let alpha_1_keys = vec!["a".into(), "b".into(), "c".into()];
        let alpha_2_keys = vec!["t".into(), "d".into()];
        let alpha1 = vec![Arg::Int(1), Arg::Str("b".into()), Arg::Int(2)];
        let alpha2 = vec![Arg::Str("test1".into()), Arg::Str("test".into())];

        let beta_1_keys = vec!["b".into(), "c".into(), "w".into(), "t".into(), "a".into()];
        let beta_2_keys = vec!["d".into(), "t".into()];
        let beta1 = vec![Arg::Str("b".into()), Arg::Int(2), Arg::Str("w".into()), Arg::Str("t".into()), Arg::Int(1)];
        let beta2 = vec![Arg::Str("test".into()), Arg::Str("test1".into())];

        let (common_1, order_1) = get_common_variables(alpha_1_keys.clone(), beta_1_keys.clone());
        let (common_2, order_2) = get_common_variables(alpha_2_keys.clone(), beta_2_keys.clone());

        // check that beta and alpha hash to the same entry
        let mut index1 : HashMap<Record, i32> = HashMap::new();
        // case 1 alpha then beta
        index1.insert(alpha1.clone(), 10);
        let key1 = split_keys_values(beta1, order_1);
        assert!(index1.contains_key(&*key1));
        assert_eq!(*index1.entry(key1.clone()).or_default(), 10);


        // check that beta and alpha hash to the same entry
        let mut index2 : HashMap<Record, i32> = HashMap::new();
        // case 2 beta then alpha
        let key2 = split_keys_values(beta2, order_2);
        index2.insert(key2.clone(), 100);
        assert!(index2.contains_key(&*alpha2));
        assert_eq!(*index2.entry(alpha2.clone()).or_default(), 100);
    }

 #[test]
 fn find_common_vars() {
     let vs1 = vec!["x".into(), "y".into(), "s".into()];
     let vs2 = vec!["z".into(), "x".into(), "w".into(), "s".into()];

     let actual = find_common_bound_variables(vs1, vs2);

     let expected =
         (vec!["x".into(), "s".into(), "y".into(), "z".into(), "w".into()],
          vec![0, 2],
          vec![1, 3]);

     assert_eq!(expected, actual);
 }

 #[test]
 fn split_keys_test() {
     let tuple = vec![1, 2, 3];
     let key_indices = vec![1, 0];

     let expected = (vec![2, 1], vec![3]);
     let actual = split_keys(tuple, &key_indices);

     assert_eq!(expected, actual);
 }

 /*#[test]
 fn test_since() {
     let data_lhs = vec![vec![vec![0], vec![1], vec![2]],
                         vec![vec![3], vec![4], vec![5]],
                         vec![vec![6], vec![7], vec![8]]];


     let data_rhs = vec![vec![vec![0, 10], vec![4, 10], vec![2, 10]],
                         vec![vec![1, 11], vec![7, 11], vec![5, 11]],
                         vec![vec![0, 12], vec![7, 12], vec![4, 12]]];

     let times = vec![(1, 1), (2, 2), (3, 3)];

     let lhs_attrs = vec!["x".into()];
     let rhs_attrs = vec!["x".into(), "y".into()];

     let expected = vec![(0, vec![vec![0, 10], vec![2, 10]]),
                         (1, vec![vec![5, 11]]),
                         (2, vec![vec![7, 12]])];
     //test_join(3, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
      //         rhs_attrs.clone(), times.clone(), expected.clone());

 }*/

 #[test]
 fn join_test() {
     let data_lhs = vec![vec![vec![0], vec![1], vec![2]],
                             vec![vec![3], vec![4], vec![5]],
                             vec![vec![6], vec![7], vec![8]]];

     let data_rhs = vec![vec![vec![0, 10], vec![1, 100], vec![4, 10], vec![2, 10]],
                      vec![vec![1, 11], vec![7, 11], vec![5, 11]],
                      vec![vec![0, 12], vec![7, 12], vec![4, 12]]];

     let times = vec![(1, 1), (2, 2), (3, 3)];

     let lhs_attrs = vec!["x".into()];
     let rhs_attrs = vec!["x".into(), "y".into()];

     let expected = vec![(0, vec![vec![0, 10], vec![1, 100], vec![2, 10]]),
                     (1, vec![vec![5, 11]]),
                     (2, vec![vec![7, 12]])];
     test_join(0, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                     rhs_attrs.clone(), times.clone(), expected.clone());
 }

 fn test_join(join_var: i32,
                    data_lhs: Vec<Vec<Vec<i32>>>,
                    data_rhs: Vec<Vec<Vec<i32>>>,
                    lhs_attrs: Vec<String>,
                    rhs_attrs: Vec<String>,
                    times: Vec<(usize, usize)>,
                    mut expected: Vec<(usize, Vec<Vec<i32>>)>) {

     let (send, recv) = ::std::sync::mpsc::channel();
     let send = std::sync::Arc::new(std::sync::Mutex::new(send));

     timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
         let send = send.lock().unwrap().clone();

         let (mut lhs_input, mut rhs_input, probe) =
             worker.dataflow::<usize,_,_>(|scope| {
             let (lhs_input, lhs_stream) = scope.new_input::<Record>();
             let (rhs_input, rhs_stream) = scope.new_input::<Record>();

             let (attr, output) = match join_var {
                 0 => {
                     lhs_stream.join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs)
                 },
                 1 => {
                     lhs_stream.union(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs)
                 },
                 2 => {
                     lhs_stream.anti_join(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs)
                 },
                 3 => {
                   lhs_stream.since(&mut 0, &rhs_stream, &lhs_attrs, &rhs_attrs, TimeInterval::new(TS::new(2), TS::new(4)))
                 },
                 _ => panic!()
             };

             let probe = output.probe();
             output.capture_into(send);
             (lhs_input, rhs_input, probe)
         });

         for round in 0usize..data_lhs.len() {
             if worker.index() == 0 {
                 data_lhs.get(round).unwrap().iter().for_each(|data| {
                     let event = data.iter().cloned().map(|arg| {
                         Arg::Int(arg)
                     }).collect();
                     lhs_input.send(event);
                 });

                 data_rhs.get(round).unwrap().iter().for_each(|data| {
                     let event = data.iter().cloned().map(|arg| {
                         Arg::Int(arg)
                     }).collect();

                     rhs_input.send(event);
                 });
             }

             let new_time = times[round].0;
             lhs_input.advance_to(new_time);
             rhs_input.advance_to(new_time);

             worker.step_while(|| probe.less_than(lhs_input.time()));
         }
     }).unwrap();

     let mut actual_res: Vec<_> = recv.extract().iter().cloned()
         .map(|(time, tuples)| (time.inner, tuples))
         .collect();

     let mut expected_res: Vec<_> = expected.into_iter()
         .map(|(time, tuples)| {
             (time, tuples.into_iter().map(|tuple| {
                 tuple.into_iter().map(|arg| Arg::Int(arg)).collect()
             }).collect())
         })
         .collect();

     sort_operator_result(&mut actual_res);
     sort_operator_result(&mut expected_res);

     // Printing results:
     println!("\nExpected:");
     print_operator_result(&expected_res);
     println!("\nActual:");
     print_operator_result(&actual_res);

     assert_eq!(expected_res, actual_res);
 }

 fn sort_operator_result(res: &mut Vec<(usize, Vec<Record>)>) {
     res.sort();
     for (ts, tuples) in res.iter_mut() {
         tuples.sort();
     };
 }

 fn print_operator_result(res: &Vec<(usize, Vec<Record>)>) {
     res.iter().for_each(|(time, tuples)| {
         println!("Tp {}: ", time.to_string());
         for tuple in tuples {
             print!("    ");
             tuple.into_iter().for_each(|d| {
                 print!("  {}  ", d.to_string());
             });
             println!();
         }
     });
 }

 #[test]
 fn union_test() {
     let data_lhs = vec![vec![vec![0, 20], vec![1, 20], vec![2, 20]],
                      vec![vec![3, 20], vec![4, 20], vec![5, 20]],
                      vec![vec![6, 20], vec![7, 20], vec![8, 20]]];
     let data_rhs = vec![vec![vec![10, 0], vec![10, 4], vec![10, 2]],
                      vec![vec![11, 1], vec![11, 7], vec![11, 5]],
                      vec![vec![12, 0], vec![12, 7], vec![12, 4]]];

     let times = vec![(1, 1), (2, 2), (3, 3)];

     let lhs_attrs = vec!["x".into(), "y".into()];
     let rhs_attrs = vec!["y".into(), "x".into()];

     let mut expected = Vec::new();

     data_lhs.clone().into_iter().zip(data_rhs.clone().into_iter()).enumerate().for_each(|(i, (mut d1, mut d2))| {
         let mut d2_cpy = d2.clone().into_iter().map(|mut d| {
             d.reverse();
             d
         }).collect();
         d1.append(&mut d2_cpy);
         expected.push((i, d1));
     });

     test_join(1, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                     rhs_attrs.clone(), times.clone(), expected.clone());
 }

 #[test]
 fn anti_join_test() {
     let data_lhs = vec![vec![vec![0], vec![1], vec![2]],
                      vec![vec![3], vec![4], vec![5]],
                      vec![vec![6], vec![7], vec![8]]];
     let data_rhs = vec![vec![vec![0], vec![3], vec![6]],
                      vec![vec![1], vec![4], vec![7]],
                      vec![vec![2], vec![5], vec![8]]];

     let times = vec![(1, 1), (2, 2), (3, 3)];

     let lhs_attrs = vec!["x".into(), "y".into()];
     let rhs_attrs = vec!["x".into(), "y".into()];

     let mut expected = vec![(0, vec![vec![1], vec![2]]),
                             (1, vec![vec![3], vec![5]]),
                             (2, vec![vec![6], vec![7]])];

     test_join(2, data_lhs.clone(), data_rhs.clone(), lhs_attrs.clone(),
                     rhs_attrs.clone(), times.clone(), expected.clone());
 }

 fn test_projection(data: Vec<Vec<Vec<i32>>>,
                    attrs: Vec<String>,
                    unwanted_attrs: Vec<String>,
                    times: Vec<(usize, usize)>,
                    mut expected: Vec<(usize, Vec<Vec<i32>>)>) {
     let (send, recv) = ::std::sync::mpsc::channel();
     let send = std::sync::Arc::new(std::sync::Mutex::new(send));

     timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
         let send = send.lock().unwrap().clone();

         let (mut input, probe) =
             worker.dataflow::<usize,_,_>(|scope| {
             let (input, stream) = scope.new_input::<Record>();

             let (attrs, output) = stream.projection(&mut 0, &attrs, &unwanted_attrs);

             let probe = output.probe();
             output.capture_into(send);

             (input, probe)
         });

         for round in 0usize..data.len() {
             if worker.index() == 0 {
                 data.get(round).unwrap().iter().for_each(|tuple| {
                     let event = tuple.iter().cloned().map(|arg| {
                         Arg::Int(arg)
                     }).collect();
                     input.send(event);
                 });
             }

             let new_time = times[round].0;
             input.advance_to(new_time);

             worker.step_while(|| probe.less_than(input.time()));
         }
     }).unwrap();

     let mut actual_res: Vec<_> = recv.extract().iter().cloned()
         .map(|(time, tuples)| (time.inner, tuples))
         .collect();

     let mut expected_res: Vec<_> = expected.into_iter()
         .map(|(time, tuples)| {
             (time, tuples.into_iter().map(|tuple| {
                 tuple.into_iter().map(|arg| Arg::Int(arg)).collect()
             }).collect())
         })
         .collect();

     sort_operator_result(&mut actual_res);
     sort_operator_result(&mut expected_res);

     // Printing results:
     println!("\nExpected:");
     print_operator_result(&expected_res);
     println!("\nActual:");
     print_operator_result(&actual_res);

     assert_eq!(expected_res, actual_res);
 }

 #[test]
 fn projection_test() {
     let data = vec![vec![vec![0, 100], vec![1, 101], vec![2, 102]],
                     vec![vec![3, 113], vec![4, 114], vec![5, 115]],
                     vec![vec![6, 126], vec![7, 127], vec![8, 128]]];

     let times = vec![(1, 1), (2, 2), (3, 3)];

     let attrs = vec!["x".into(), "y".into()];

     let mut unwanted_attrs = vec!["y".into()];

     let mut expected = vec![(0, vec![vec![0], vec![1], vec![2]]),
                             (1, vec![vec![3], vec![4], vec![5]]),
                             (2, vec![vec![6], vec![7], vec![8]])];

     test_projection(data.clone(), attrs.clone(), unwanted_attrs.clone(),
                     times.clone(), expected.clone());

     unwanted_attrs = vec!["x".into()];

     expected = vec![(0, vec![vec![100], vec![101], vec![102]]),
                             (1, vec![vec![113], vec![114], vec![115]]),
                             (2, vec![vec![126], vec![127], vec![128]])];

     test_projection(data.clone(), attrs.clone(), unwanted_attrs.clone(),
                     times.clone(), expected.clone());
 }

 #[test]
 fn get_wanted_indices_test() {
     let column_attrs = vec!["a".into(), "b".into(), "c".into()];
     let unwanted_column_attrs = vec!["c".into()];

     let(indices, new_attrs)
         = get_wanted_indices(&column_attrs, &unwanted_column_attrs);

     let expected_indices = vec![0, 1];

     assert_eq!(vec!["a".to_string(), "b".to_string()], new_attrs);
     assert_eq!(expected_indices, indices);
 }

}

use timely::dataflow::channels::pact::Pipeline;
use std::fmt::Debug;
use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use timely::Data;
use timely::dataflow::operators::capture::{EventLink, Replay, Extract};
use timely::dataflow::{Stream, Scope};
use timely::dataflow::operators::Operator;
use timely::dataflow::operators::generic::InputHandle;
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::generic::OutputHandle;
use timely::dataflow::operators::{Capability, Concat};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timeunit::{TS, TP};
use timeunit::TS::{FLAG, INFINITY};
use timely::dataflow::operators::generic::Notificator;
use timely::dataflow::operators::generic::FrontierNotificator;
use timely::dataflow::operators::generic::FrontieredInputHandle;
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;
use types::Arg::{Int, Str, Var};
use types::Formula::Fact;
use types::Arg;
use types::Formula;
use std::sync::{Arc, Mutex};
use std::iter::Iterator;
use timely::dataflow::channels::pact::Exchange;
use constants::calculate_hash;
use std::iter::FromIterator;
use timely::dataflow::operators::Broadcast;
use timely::dataflow::channels::pact::Puller;

// Need to use Vec<Arg> instead of D, because I need to be able to access the
// individual data elements and perform .get operations on the vector. I need
// to know that it is a vector in order to use its functions.
pub trait Join<G: Scope<Timestamp=Product<RootTimestamp, usize>>> {
    fn inner_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Vec<String>, Stream<G, Vec<Arg>>);
    
    fn accummulative_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>,
                  func: fn(&HashSet<Vec<Arg>>, &HashSet<Vec<Arg>>) -> Vec<Vec<Arg>>) 
        -> (Vec<String>, Stream<G, Vec<Arg>>);

    fn union_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Vec<String>, Stream<G, Vec<Arg>>);
    
    fn anti_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Vec<String>, Stream<G, Vec<Arg>>);
    
    fn projection(&self,
                  names: &Vec<String>,
                  wanted_names: &Vec<String>)
                      -> (Vec<String>, Stream<G, Vec<Arg>>);

    fn repeat(&self, tp: TP) -> Stream<G, Vec<Arg>>;
    
    fn ping(&self, other: &Stream<G, Vec<Arg>>) -> Stream<G, Vec<Arg>>;
}

impl<G: Scope<Timestamp=Product<RootTimestamp, usize>>> Join<G> for Stream<G, Vec<Arg>> {    
    fn inner_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Vec<String>, Stream<G, Vec<Arg>>) {
        let ns1 = names1.clone();
        let ns2 = names2.clone();
        let (new_var_order, key_indices1, key_indices2) 
            = find_common_bound_variables(ns1, ns2);
    
        let mut d1s: HashMap<usize, HashMap<Vec<Arg>, Vec<Vec<Arg>>>>
            = HashMap::new();
        let mut d2s: HashMap<usize, HashMap<Vec<Arg>, Vec<Vec<Arg>>>>
            = HashMap::new();

        let k_i1 = key_indices1.clone();
        let k_i2 = key_indices2.clone();
        let exchange1 = Exchange::new(move |event: &Vec<Arg>| {
            let k1 = split_keys(event.clone(), &k_i1).0;
            let hash = calculate_hash(&k1);
            //println!("1: event: {:?}, Key1: {:?}, hash: {:?}", event, k1, hash);
            calculate_hash(&k1)
        });
        
        let exchange2 = Exchange::new(move |event: &Vec<Arg>| {
            let k2 = split_keys(event.clone(), &k_i2).0;
            let hash = calculate_hash(&k2);
            //println!("2: event: {:?}, Key2: {:?}, hash: {:?}", event, k2, hash);
            calculate_hash(&k2)
        });

        let output_stream 
            = self.binary_notify(&stream2, exchange1, exchange2, "Inner Join", None, 
                                 move |input1, input2, output, notificator| {

            input1.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                        //println!("Received data at input1: {:?}", tuple);
                    let (key, non_keys) = split_keys(tuple.clone(), &key_indices1);
                  //  println!("Got inner join data form input1: {:?}", tuple.clone());
                    d1s.entry(time.time().inner.clone()).or_insert_with(HashMap::new)
                       .entry(key.clone()).or_insert_with(Vec::new)
                       .push(non_keys.clone());
                });
                
                notificator.notify_at(time.delayed(&time.time()));
            });
            
            input2.for_each(|time, data| {
                data.drain(..).for_each(|d| {
                           // println!("Received data at input2: {:?}", d);
                    let (key, non_keys) = split_keys(d.clone(), &key_indices2);
                    d2s.entry(time.time().inner.clone()).or_insert_with(HashMap::new)
                       .entry(key.clone()).or_insert_with(Vec::new)
                       .push(non_keys.clone());
                });
            
                notificator.notify_at(time.delayed(&time.time()));
            });

            while let Some(cap) = notificator.next() {
                let current_tp = cap.0.time().inner.clone();
                    
                let get_data = |tp_spec, map: &HashMap<usize, HashMap<Vec<Arg>, Vec<Vec<Arg>>>>| {
                    if let Some(tp) = get_wanted_tp(tp_spec, current_tp) {
                        if let Some(key_non_key_map) = map.get(&tp) {
                            return key_non_key_map.clone();
                        }
                    }

                    HashMap::new()
                };

                let lhs_timed_data = get_data(&tp1, &d1s);
                let rhs_timed_data = get_data(&tp2, &d2s);

                for (key, lhs_non_keys) in lhs_timed_data {
                    if let Some(rhs_non_keys) = rhs_timed_data.get(&key) {
                        rhs_non_keys.into_iter().for_each(|rhs_non_key| {
                            lhs_non_keys.iter().for_each(|lhs_non_key| {
                                let to_give = join_matching_tuples(&key, &lhs_non_key, &rhs_non_key);
                                //println!("Outputting join: {:?}", to_give);
                                output.session(&cap.0).give(to_give)
                            })
                        });
                    }
                    
                }
            }
            
        });
        (new_var_order, output_stream)
    }

    fn union_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Vec<String>, Stream<G, Vec<Arg>>) {
        self.accummulative_join(stream2, tp1, tp2, names1, names2, 
            |h1, h2| {
                h1.union(h2).cloned().collect()
            })
    }


    fn anti_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Vec<String>, Stream<G, Vec<Arg>>) {
        self.accummulative_join(stream2, tp1, tp2, names1, names2, 
            |h1, h2| {
                h1.difference(h2).cloned().collect()
            })
    }

    fn accummulative_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>,
                  func: fn(&HashSet<Vec<Arg>>, &HashSet<Vec<Arg>>) -> Vec<Vec<Arg>>) 
        -> (Vec<String>, Stream<G, Vec<Arg>>) {

            let ns1: HashSet<String> = HashSet::from_iter(names1.clone());
        if ns1 !=
            HashSet::from_iter(names2.clone()) {
            return (names1.clone(), self.clone());
        }

        let (new_var_order, key_indices1, key_indices2) 
            = find_common_bound_variables(names1.clone(), names2.clone());
        

        let mut d1s: HashMap<usize, HashSet<Vec<Arg>>>
            = HashMap::new();
        let mut d2s: HashMap<usize, HashSet<Vec<Arg>>>
            = HashMap::new();
        let worker_index = self.scope().index().clone();

        let k_i1 = key_indices1.clone();
        let k_i2 = key_indices2.clone();
        let exchange1 = Exchange::new(move |event: &Vec<Arg>| {
            let k1 = split_keys(event.clone(), &k_i1).0;
            let hash = calculate_hash(&k1);
       //     println!("1: event: {:?}, Key1: {:?}, hash: {:?}", event, k1, hash);
            calculate_hash(&k1)
        });
        
        let exchange2 = Exchange::new(move |event: &Vec<Arg>| {
            let k2 = split_keys(event.clone(), &k_i2).0;
            let hash = calculate_hash(&k2);
         //println!("2: event: {:?}, Key2: {:?}, hash: {:?}", event, k2, hash);
            calculate_hash(&k2)
        });
        let mut closed_tps = HashSet::new();

        let output_stream = self.binary_notify(&stream2, exchange1, exchange2,
                    "Union", None, move |input1, input2, output, notificator| {

            input1.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    let tp = time.time().inner;

                    //println!("{}: Received data at input1: {:?}", tp, tuple);
                    d1s.entry(time.time().inner.clone())
                        .or_insert_with(HashSet::new).insert(split_keys(tuple, &key_indices1).0);
                    //println!("Stash after inserting in input1: {:?}", d1s);
                });

                notificator.notify_at(time.delayed(&time.time()));
            });

            input2.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    let tp = time.time().inner;

                    //println!("{}: Received data at input2: {:?}", tp, tuple);
                    d2s.entry(tp.clone())
                        .or_insert_with(HashSet::new).insert(split_keys(tuple, &key_indices2).0);
                    //println!("Stash after inserting in input2: {:?}", d2s);
                });

                notificator.notify_at(time.delayed(&time.time()));
            });

            while let Some(cap) = notificator.next() {
                let current_tp = cap.0.time().inner.clone();
                //println!("Got notification for {}", current_tp);

                closed_tps.insert(current_tp);
                
                //println!("Stash before outputting d1: {:?}", d1s);
                //println!("Stash before outputting d2: {:?}", d2s);
                let get_data = |tp_spec, ds: &HashMap<usize, HashSet<Vec<Arg>>>| {
                    if let Some(tp) = get_wanted_tp(tp_spec, current_tp) {
                        if let Some(data) = ds.get(&tp) {
                            return data.clone();
                        }
                    }
                    HashSet::new()
                };

                let lhs_data = get_data(&tp1, &d1s);
                let rhs_data = get_data(&tp2, &d2s);

                //println!("tp {}: lhs: {:?}", current_tp, lhs_data);
                //println!("tp {}: rhs: {:?}", current_tp, rhs_data);
                func(&lhs_data, &rhs_data).into_iter().for_each(|d| {
                    //println!("tp {}: Outputting from union: {:?}", current_tp, d);
                    output.session(&cap.0).give(d.clone());
                });
            }

        });

        (names1.clone(), output_stream)
    }
    
    fn projection(&self,
                  names: &Vec<String>,
                  wanted_names: &Vec<String>)
                                          -> (Vec<String>, Stream<G, Vec<Arg>>) {

        let (indices, new_names) = get_wanted_indices(&names, &wanted_names);

        let stream = self.unary(Pipeline, "Projection", |_cap, _info| {
            move |input, output| {
                while let Some((time, data)) = input.next() {

                    if data.len() > 0 && data[0].len() > 0 {
                    data.drain(..).for_each(|d| {
                        if d.len() > 0 {
                        let mut new_tuple = vec![];
                        indices.iter().for_each(|i| {
                            match d.get(*i) {
                                Some(entry) => new_tuple.push((*entry).clone()),
                                None => ()
                            }
                        });
                        output.session(&time).give(new_tuple);
                        }
                    });
                    }
                }
            }
        });

        (new_names, stream)
    }

    fn repeat(&self, tp: TP) -> Stream<G, Vec<Arg>> {
        let mut stash: HashMap<usize, Vec<Vec<Arg>>> = HashMap::new();

        if TP::CURR == tp {
            return self.clone();
        }
        
        self.unary_notify(Pipeline, "Repeat", None,
            move |input, output, notificator| {
                
                while let Some((time, data)) = input.next() {
                    //println!("Got repeater notification for tp: {}", time.time().inner);
                        data.drain(..).for_each(|tuple| {

                      //          println!("Adding tuple in repeater stash: {:?}", tuple);
                                stash.entry(time.time().inner.clone())
                                    .or_insert_with(Vec::new)
                                    .push(tuple.clone());
                        });
                    notificator.notify_at(time.delayed(&time.time()));
                }

                while let Some(cap) = notificator.next() {
                    let current_tp = cap.0.time().inner;
                    let wanted_tp_option = get_wanted_tp(&tp, current_tp);
               //     println!("Repeating for tp: {}, stash: {:?}", current_tp, stash);

                    if let Some(wanted_tp) = wanted_tp_option {
                        if let Some(data) = stash.get(&wanted_tp) {

                 //       println!("Repeating information at tp: {}, for tp: {}, data: {:?}", current_tp, wanted_tp, data);
                            output.session(&cap.0).give_iterator(data.iter().cloned());
                        }
                    }
                }
            })
    }

    fn ping(&self, ping_stream: &Stream<G, Vec<Arg>>) -> Stream<G, Vec<Arg>> {
        let broadcast_ping_stream = ping_stream.broadcast();
        self.binary(&broadcast_ping_stream, Pipeline, Pipeline, "Ping", move |_def_cap, _info| {

            let mut ts_seen = Vec::new();
            move |stream_input, ping_input, output| {
                while let Some((time, data)) = ping_input.next() {
                    let curr_tp = time.time().inner;
                    if !ts_seen.contains(&curr_tp) {
                        ts_seen.push(curr_tp);
                        output.session(&time).give(Vec::new());
                    }
                }
                while let Some((time, data)) = stream_input.next() {
                    if data.len() > 0 && data[0].len() > 0 {
                        //println!("ping sends data: {:?}", data[0]);
                        output.session(&time).give_content(data);
                    }
                }
            }
        })
    }
}

pub fn temporal_join<G>(streams: Vec<(TS, Stream<G, Vec<Arg>>)>,
                        time_stream: Stream<G, usize>)
    -> Stream<G, Vec<Arg>> 
    where
        G: Scope<Timestamp=Product<RootTimestamp, usize>> {
        
    let mut pacts = Vec::new();
    for _ in 0..streams.len() {
        pacts.push(Pipeline);
    }
    
    let time_pact = Pipeline;

    let output = nary(streams, time_stream, time_pact, pacts,
                      "Temporal Join", move |cap| {
            
        // (ts_diff, tp) -> data
        let mut stash: HashMap<(TS, usize), Vec<Vec<Arg>>> = HashMap::new();
        let mut ts_seen: HashMap<usize, usize> = HashMap::new();
        move |inputs, time_input, output, notificator| {

            time_input.for_each(|time, ts| {
                ts_seen.insert(time.time().inner.clone(), ts[0]);
                //println!("Request notify");
                notificator.notify_at(time.delayed(&time.time()));
            });

            for (ts_diff, input) in inputs {
                //println!("New input");
                input.for_each(|time, data| {
                    let tp = time.time().inner;

                    //println!("tp {}:, Adding data: {:?} from input: {}", tp, data[0], ts_diff);
                    //println!("tp {}: In stash: {}", tp, ts_seen.get(&tp).unwrap());
                    if let FLAG(1) = ts_diff {
                        if tp > 0 {
                            return;
                        }
                    }

                    data.drain(..).for_each(|tuple| {
                        stash.entry((*ts_diff, tp)).or_insert_with(Vec::new)
                        .push(tuple);
                    //println!("On receiving data, stash is: {:?}", stash);
                    });
                });
            }

            while let Some(cap) = notificator.next() {
                let current_tp = cap.0.time().inner.clone();
                let current_ts = ts_seen.get(&current_tp).unwrap();

                //println!("Got notification: tp: {}, ts_seen: {:?}, frontier0: {:?}, stash: {:?}", current_tp, ts_seen, notificator.frontier(0).to_vec(), stash);
                if current_tp == 0 {
                    let data = stash.get(&(FLAG(1), current_tp)).unwrap_or(&Vec::new()).clone();
                    if data.len() != 0 && data[0].len() != 0 {
                        output.session(&cap.0).give_iterator(data.into_iter());
                    }
                    continue;
                }

                if let Some(previous_ts) = ts_seen.get(&(current_tp - 1)) {
                    //println!("tp: {}, prev_ts: {}, curr_ts: {}", current_tp, previous_ts, current_ts);
                    let ts_diff = current_ts - previous_ts;
                    let data = stash.get(&(TS::new(ts_diff), current_tp)).unwrap_or(
                        stash.get(&(TS::infinity(), current_tp)).unwrap_or(&Vec::new()))
                        .clone();
                    //println!("tp: {} - Final data: {:?}", current_tp, data);
                    output.session(&cap.0).give_iterator(data.into_iter());
                }
            };
        }
    });

    output
}

fn nary<B, L, P, G, P2>(others: Vec<(TS, Stream<G, Vec<Arg>>)>,
                    time_stream: Stream<G, usize>,
                    time_pact: P2,
                    mut pacts: Vec<P>,
                    name: &str, constructor: B) -> Stream<G, Vec<Arg>>
    where
        G: Scope<Timestamp=Product<RootTimestamp, usize>>,  
        B: FnOnce(Capability<Product<RootTimestamp, usize>>) -> L,
        L: FnMut(&mut Vec<(TS, FrontieredInputHandle<G::Timestamp, Vec<Arg>, P::Puller>)>,
                 &mut FrontieredInputHandle<G::Timestamp, usize, P2::Puller>,
                 &mut OutputHandle<G::Timestamp, Vec<Arg>, Tee<G::Timestamp, Vec<Arg>>>,
                 &mut Notificator<G::Timestamp>) + 'static,
        P: ParallelizationContract<Product<RootTimestamp, usize>, Vec<Arg>>,
        P2: ParallelizationContract<Product<RootTimestamp, usize>, usize> {

    let scope = others[0].1.scope();
    let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());

    let mut ts_diff_input_pair = Vec::new();

    others.into_iter()
        .for_each(|(ts, stream)| {
            let input = builder.new_input(&stream, pacts.pop().unwrap());
            ts_diff_input_pair.push((ts.clone(), input));
        });

    let mut time_input = builder.new_input(&time_stream, time_pact);

    let (mut output_wrapper, output_stream) = builder.new_output();

    builder.set_notify(true);

    let mut notificator = FrontierNotificator::new();
    
    builder.build(move |capability| {
        let mut logic = constructor(capability);
        
        let logging = scope.logging();
        move |frontiers| {
            let mut fs = vec![];
            let mut ts_diff_frontiered_inputs = vec![];
            
            let first_frontier = frontiers.get(0).unwrap();
            let mut frontiered_time_input =
                FrontieredInputHandle::new(&mut time_input, first_frontier);
            fs.push(first_frontier);
          
            frontiers[1..].iter().zip(ts_diff_input_pair.iter_mut()).for_each(
                |(f, (ts_diff, input))| {
                fs.push(f);
                ts_diff_frontiered_inputs.push((ts_diff.clone(), FrontieredInputHandle::new(input, f)));
            });
           
            let mut notificator: Notificator<'_, G::Timestamp> = Notificator::new(&fs[..], &mut notificator, &logging);
            
            let mut output_handle = output_wrapper.activate();
            logic(&mut ts_diff_frontiered_inputs,
                  &mut frontiered_time_input,
                  &mut output_handle, &mut notificator);
        }
    });

    output_stream
}

fn get_wanted_tp(tp: &TP, curr_time: usize) -> Option<usize> {
    match tp {
        TP::CURR => Some(curr_time),
        TP::PREV => {
            if curr_time > 0 {
                Some(curr_time - 1)
            } else {
                None
            }
        }
    }
}

fn get_wanted_indices(all: &Vec<String>, wanted: &Vec<String>) -> (Vec<usize>, Vec<String>) {
        let mut indices = vec![];
        let mut names = vec![];

        wanted.iter().for_each(|x| {
            match all.iter().position(|y| y == x) {
                Some(pos) => {
                    indices.push(pos);
                    names.push(x.clone());
                },
                None => ()
            }
        });

        (indices, names)
    }

fn join_matching_tuples<D: Eq+Clone>(keys: &Vec<D>,
                        non_keys1: &Vec<D>,
                        non_keys2: &Vec<D>) -> Vec<D> {
    let mut res: Vec<D> = (*keys).clone();
    res.append(&mut non_keys1.clone());
    res.append(&mut non_keys2.clone());
    res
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

// We assume here that all strings in 'fst' are unique and all strings in 'snd'
// are unique.
pub fn find_common_bound_variables(fst: Vec<String>, snd: Vec<String>) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = Vec::new();
    let mut key_indices1 = Vec::new();
    let mut key_indices2 = Vec::new();
    
    fst.clone().into_iter()
        .enumerate()
        .for_each(|(i, var_name)| {
            snd.clone().into_iter()
                .enumerate()
                .for_each(|(j, var_name2)| {
                   if var_name == var_name2 {
                       // First columns will be the common ones
                       new_var_name_order.push(var_name2);

                       key_indices1.push(i);
                       key_indices2.push(j);
                   }
                
                })
    });

    // After the common columns will be the non key columns from the first stream
    transfer_non_key_names_to(&mut new_var_name_order, fst, &key_indices1);

    // Finally we add the non key columns from the second stream
    transfer_non_key_names_to(&mut new_var_name_order, snd, &key_indices2);

    (new_var_name_order, key_indices1, key_indices2)
}

fn transfer_non_key_names_to(names: &mut Vec<String>, vec: Vec<String>, key_indices: &Vec<usize>) {
    let (_keys, mut non_keys) = split_keys(vec, key_indices);
    names.append(&mut non_keys);
}

#[cfg(test)]
mod test {
    use super::*;
    use std;
    use timely::dataflow::operators::Probe;
    use timely::dataflow::operators::Input;
    use timely::dataflow::InputHandle;
    use operators::get_wanted_indices;
    use operators::find_common_bound_variables;
    use std::collections::{HashMap, HashSet};
    use std::iter::FromIterator;
    use timely::dataflow::operators::Capture;
    use timely::dataflow::scopes::Child;
    use timely::dataflow::operators::ToStream;
    use timely::dataflow::operators::capture::extract::Extract;
    use timely::dataflow::{Stream, Scope};
    use operators::split_keys;
    use timely;
    use timely::dataflow::operators::capture::event::Event::*;
    use std::fmt::Debug;
    use timely::dataflow::channels::pact::Pipeline;
    use timeunit::TP;
    use timeunit::TP::{CURR, PREV};
    use timely::progress::nested::product::Product;
    use types::Arg;
    use types::Arg::*;
    use timely::dataflow::operators::Inspect;

    const NUM_WORKERS: usize = 3;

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

    #[test]
    fn inner_join_test() {
        let data1 = vec![vec![vec![0], vec![1], vec![2]],
                         vec![vec![3], vec![4], vec![5]],
                         vec![vec![6], vec![7], vec![8]]];
        let data2 = vec![vec![vec![0, 10], vec![4, 10], vec![2, 10]],
                         vec![vec![1, 11], vec![7, 11], vec![5, 11]],
                         vec![vec![0, 12], vec![7, 12], vec![4, 12]]];
        
        let times = vec![(1, 1), (2, 2), (3, 3)];
        
        let names1 = vec!["x".into()];
        let names2 = vec!["x".into(), "y".into()];
        
        let mut tp1 = CURR;
        let mut tp2 = PREV;
        let mut expected = vec![(1, vec![vec![4, 10]]), 
                                (2, vec![vec![7, 11]])];
        test_inner_join(0, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());

        let mut tp1 = CURR;
        let mut tp2 = CURR;
        expected = vec![(0, vec![vec![0, 10], vec![2, 10]]),
                        (1, vec![vec![5, 11]]),
                        (2, vec![vec![7, 12]])];
        test_inner_join(0, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
        
        let mut tp1 = PREV;
        let mut tp2 = CURR;
        expected = vec![(1, vec![vec![1, 11]]),
                        (2, vec![vec![4, 12]])];
        test_inner_join(0, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
        
        let mut tp1 = PREV;
        let mut tp2 = PREV;
        expected = vec![(1, vec![vec![0, 10], vec![2, 10]]),
                        (2, vec![vec![5, 11]])];
        test_inner_join(0, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
    }

    fn test_inner_join(join_var: i32,
                       data1: Vec<Vec<Vec<i32>>>,
                       data2: Vec<Vec<Vec<i32>>>,
                       names1: Vec<String>,
                       names2: Vec<String>,
                       tp1: TP,
                       tp2: TP,
                       times: Vec<(usize, usize)>,
                       mut expected: Vec<(usize, Vec<Vec<i32>>)>) {

        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input1, mut input2, probe, mut ping_input) = 
                worker.dataflow::<usize,_,_>(|scope| {
                let (input1, stream1) = scope.new_input::<Vec<Arg>>();
                let (input2, stream2) = scope.new_input::<Vec<Arg>>();
                let (ping_input, ping_stream) = scope.new_input::<Vec<Arg>>();
    
                let (attr, output) = match join_var {
                    0 => {
                        stream1.inner_join(&stream2, tp1, tp2, &names1, &names2)
                    },
                    1 => {
                        stream1.union_join(&stream2, tp1, tp2, &names1, &names2)
                    },
                    2 => {
                        stream1.anti_join(&stream2, tp1, tp2, &names1, &names2)
                    },
                    _ => panic!()
                };

                let probe = output.probe();
                output.capture_into(send);
                (input1, input2, probe, ping_input)
            });

            for round in 0usize..data1.len() {
                if worker.index() == 0 {
                    data1.get(round).unwrap().iter().for_each(|data| {
                        let event = data.iter().cloned().map(|arg| {
                            Arg::Int(arg)
                        }).collect();
                        input1.send(event);
                    });
                    
                    data2.get(round).unwrap().iter().for_each(|data| {
                        let event = data.iter().cloned().map(|arg| {
                            Arg::Int(arg)
                        }).collect();

                        input2.send(event);
                    });

                    ping_input.send(Vec::new());
                }
    
                let new_time = times[round].0;
                input1.advance_to(new_time);
                input2.advance_to(new_time);
                ping_input.advance_to(new_time);

                worker.step_while(|| probe.less_than(input1.time()));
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

    fn sort_operator_result(res: &mut Vec<(usize, Vec<Vec<Arg>>)>) {
        
        res.sort();
        res.iter().for_each(|(ref mut tp, ref mut tuples)|{
            tuples.sort();
        });
    }

    fn print_operator_result(res: &Vec<(usize, Vec<Vec<Arg>>)>) {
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
    fn union_join_test() {
        let data1 = vec![vec![vec![0, 20], vec![1, 20], vec![2, 20]],
                         vec![vec![3, 20], vec![4, 20], vec![5, 20]],
                         vec![vec![6, 20], vec![7, 20], vec![8, 20]]];
        let data2 = vec![vec![vec![10, 0], vec![10, 4], vec![10, 2]],
                         vec![vec![11, 1], vec![11, 7], vec![11, 5]],
                         vec![vec![12, 0], vec![12, 7], vec![12, 4]]];
        
        let times = vec![(1, 1), (2, 2), (3, 3)];
        
        let names1 = vec!["x".into(), "y".into()];
        let names2 = vec!["y".into(), "x".into()];
        
        let mut tp1 = CURR;
        let mut tp2 = CURR;

        let mut expected = Vec::new();

        data1.clone().into_iter().zip(data2.clone().into_iter()).enumerate().for_each(|(i, (mut d1, mut d2))| {
            let mut d2_cpy = d2.clone().into_iter().map(|mut d| {
                d.reverse();
                d
            }).collect();
            d1.append(&mut d2_cpy);
            expected.push((i, d1));
        });

        test_inner_join(1, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
        tp1 = CURR;
        tp2 = PREV;

        expected = Vec::new();
        expected.push((0, data1[0].clone()));

        let mut tp_1_data = Vec::new();
        data1[1].iter().zip(data2[0].iter()).for_each(|(d1, d2)|{
            let mut d2_cpy = d2.clone();
            d2_cpy.reverse();
            tp_1_data.push(d1.clone());
            tp_1_data.push(d2_cpy);
        });
        expected.push((1, tp_1_data));

        let mut tp_2_data = Vec::new();
        data1[2].iter().zip(data2[1].iter()).for_each(|(d1, d2)|{
            let mut d2_cpy = d2.clone();
            d2_cpy.reverse();
            tp_2_data.push(d1.clone());
            tp_2_data.push(d2_cpy);
        });
        expected.push((2, tp_2_data));

        test_inner_join(1, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
        
        tp1 = PREV;
        tp2 = PREV;

        expected = Vec::new();

        tp_1_data = Vec::new();
        data1[0].iter().zip(data2[0].iter()).for_each(|(d1, d2)|{
            let mut d2_cpy = d2.clone();
            d2_cpy.reverse();
            tp_1_data.push(d1.clone());
            tp_1_data.push(d2_cpy);
        });
        expected.push((1, tp_1_data));

        tp_2_data = Vec::new();
        data1[1].iter().zip(data2[1].iter()).for_each(|(d1, d2)|{
            let mut d2_cpy = d2.clone();
            d2_cpy.reverse();
            tp_2_data.push(d1.clone());
            tp_2_data.push(d2_cpy);
        });
        expected.push((2, tp_2_data));

        test_inner_join(1, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
        
        tp1 = PREV;
        tp2 = CURR;

        expected = Vec::new();
        let d2_cpy = data2[0].clone().into_iter().map(|mut d| {
            d.reverse();
            d
        }).collect();
        expected.push((0, d2_cpy));

        tp_1_data = Vec::new();
        data1[0].iter().zip(data2[1].iter()).for_each(|(d1, d2)|{
            let mut d2_cpy = d2.clone();
            d2_cpy.reverse();
            tp_1_data.push(d1.clone());
            tp_1_data.push(d2_cpy);
        });
        expected.push((1, tp_1_data));

        tp_2_data = Vec::new();
        data1[1].iter().zip(data2[2].iter()).for_each(|(d1, d2)|{
            let mut d2_cpy = d2.clone();
            d2_cpy.reverse();
            tp_2_data.push(d1.clone());
            tp_2_data.push(d2_cpy);
        });
        expected.push((2, tp_2_data));

        test_inner_join(1, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
    }
    
    #[test]
    fn anti_join_test() {
        let data1 = vec![vec![vec![0], vec![1], vec![2]],
                         vec![vec![3], vec![4], vec![5]],
                         vec![vec![6], vec![7], vec![8]]];
        let data2 = vec![vec![vec![0], vec![3], vec![6]],
                         vec![vec![1], vec![4], vec![7]],
                         vec![vec![2], vec![5], vec![8]]];
        
        let times = vec![(1, 1), (2, 2), (3, 3)];
        
        let names1 = vec!["x".into(), "y".into()];
        let names2 = vec!["x".into(), "y".into()];
        
        let mut tp1 = CURR;
        let mut tp2 = CURR;

        let mut expected = vec![(0, vec![vec![1], vec![2]]),
                                (1, vec![vec![3], vec![5]]),
                                (2, vec![vec![6], vec![7]])];

        test_inner_join(2, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());

        tp1 = CURR;
        tp2 = PREV;

        expected = vec![(0, vec![vec![0], vec![1], vec![2]]),
                        (1, vec![vec![4], vec![5]]),
                        (2, vec![vec![6], vec![8]])];

        test_inner_join(2, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
        
        tp1 = PREV;
        tp2 = PREV;

        expected = vec![(1, vec![vec![1], vec![2]]),
                        (2, vec![vec![3], vec![5]])];

        test_inner_join(2, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
        
        tp1 = PREV;
        tp2 = CURR;

        expected = vec![(1, vec![vec![0], vec![2]]),
                        (2, vec![vec![3], vec![4]])];

        test_inner_join(2, data1.clone(), data2.clone(), names1.clone(),
                        names2.clone(), tp1.clone(), tp2.clone(),
                        times.clone(), expected.clone());
    }
    
    fn test_projection(data: Vec<Vec<Vec<i32>>>,
                       names: Vec<String>,
                       wanted_names: Vec<String>,
                       times: Vec<(usize, usize)>,
                       mut expected: Vec<(usize, Vec<Vec<i32>>)>) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, probe) = 
                worker.dataflow::<usize,_,_>(|scope| {
                let (input, stream) = scope.new_input::<Vec<Arg>>();
    
                let (attrs, output) = stream.projection(&names, &wanted_names);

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
        
        let names = vec!["x".into(), "y".into()];
        
        let mut wanted_names = vec!["x".into()];
        
        let mut expected = vec![(0, vec![vec![0], vec![1], vec![2]]),
                                (1, vec![vec![3], vec![4], vec![5]]),
                                (2, vec![vec![6], vec![7], vec![8]])];
        
        test_projection(data.clone(), names.clone(), wanted_names.clone(),
                        times.clone(), expected.clone());
        
        wanted_names = vec!["y".into()];

        expected = vec![(0, vec![vec![100], vec![101], vec![102]]),
                                (1, vec![vec![113], vec![114], vec![115]]),
                                (2, vec![vec![126], vec![127], vec![128]])];

        test_projection(data.clone(), names.clone(), wanted_names.clone(),
                        times.clone(), expected.clone());
    }


    #[test]
    fn get_wanted_indices_test() {
        let column_names = vec!["a".into(), "b".into(), "c".into()];
        let wanted_column_names = vec!["b".into(), "a".into()];

        let(indices, new_names) 
            = get_wanted_indices(&column_names, &wanted_column_names);

        let expected_indices = vec![1, 0];

        assert_eq!(wanted_column_names, new_names);
        assert_eq!(expected_indices, indices);
    }

    
    fn test_nary(datas: HashMap<TS, Vec<Vec<Vec<i32>>>>,
                 times: Vec<(usize, usize)>,
                 expected: Vec<(usize, Vec<Vec<i32>>)>) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut inputs, mut time_input, probe) = 
                worker.dataflow::<usize,_,_>(|scope| {

                    let mut inputs = Vec::new();
                    let mut streams = Vec::new();
                    let mut pacts = Vec::new();

                    for (ts, stream_data) in datas.clone() {
                        let (input, stream) = scope.new_input::<Vec<Arg>>();
                        inputs.push((ts, input));
                        streams.push((ts, stream));
                        pacts.push(Pipeline);
                    }

                    let (time_input, time_stream) = scope.new_input::<usize>();

                    let stream = nary(streams, time_stream, Pipeline, pacts, "Nary Union", |_cap| {
                        let mut stash = HashMap::new();

                        move |inputs, time_input, output, notificator| {
                            time_input.for_each(|time, ts| {
                                notificator.notify_at(time.delayed(&time.time()));
                            });

                            inputs.into_iter().for_each(|(ts, input)| {
                                input.for_each(|time, data| {
                                    let entry = stash.entry(time.time().inner
                                                            .clone())
                                        .or_insert_with(Vec::new);
                                    data.drain(..).for_each(|d| {
                                        entry.push(d);
                                    });
                                });
                            });

                            while let Some(cap) = notificator.next() {
                                let tp = &cap.0.time().inner;
                                let tp_data = stash.get(&tp).unwrap_or(&Vec::new()).clone();
                                output.session(&cap.0).give_iterator(tp_data.into_iter());
                            }
                        }
                    });
                    
                    stream.capture_into(send);

                    (inputs, time_input, stream.probe())
                });

            let first_epoch = times[0].0;
           inputs.iter().for_each(|(_, ref mut input)| {input.advance_to(first_epoch)});

           time_input.advance_to(first_epoch);
            // Send data and step the workers
            for round in 0..times.len()-1 {
                let next_epoch = times[round+1].0;

                time_input.send(times[round].1);
                
                inputs.iter().for_each(|(ref mut ts, ref mut input)| {
                    if worker.index() == 0 {
                        let input_data = datas.get(&ts)
                            .unwrap_or(&Vec::new()).clone();
                        let input_data_tp = input_data.get(round)
                            .unwrap_or(&Vec::new()).clone();
 
                        for d in input_data_tp {
                            let event = d.iter().cloned()
                                         .map(|arg| Arg::Int(arg))
                                         .collect();
                            input.send(event);
                        }
                    }


                    input.advance_to(next_epoch);
                    time_input.advance_to(next_epoch);
                });

                worker.step_while(|| probe.less_than(inputs[0].1.time()));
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
    fn nary_test() {
        let EVENTS_PER_EPOCH = 3;
        let MAX_TP           = 3;
        let MAX_TS_DIFF      = 3;

        let mut ts_data_map = HashMap::new();
        let mut expected = Vec::new();
        let mut times = Vec::new();

        for ts in 0..MAX_TS_DIFF {
            let mut ts_data = Vec::new();
            for tp in 0usize..MAX_TP {
                let mut tp_data = Vec::new();
                for num_events in 0..EVENTS_PER_EPOCH {
                    tp_data.push(vec![(ts*100 + tp*10 + num_events) as i32]);
                }
                if tp == expected.len() {
                    expected.push((tp.clone(), Vec::new()));
                }
                expected[tp].1.append(&mut tp_data.clone());
                ts_data.push(tp_data);
                
                if !times.contains(&(tp, tp)) {
                    times.push((tp, tp));
                }
            }
            ts_data_map.insert(TS::new(ts), ts_data);
        }
        times.push((MAX_TS_DIFF, MAX_TS_DIFF));

        test_nary(ts_data_map, times, expected);
    }

   fn test_temporal_join(datas: HashMap<TS, Vec<Vec<Vec<i32>>>>,
                         times: Vec<(usize, usize)>,
                         expected: Vec<(usize, Vec<Vec<i32>>)>) {
       let (send, recv) = ::std::sync::mpsc::channel();
       let send = std::sync::Arc::new(std::sync::Mutex::new(send));
       
       timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
           let send = send.lock().unwrap().clone();

           let (mut inputs, mut time_input, probe) = 
               worker.dataflow::<usize,_,_>(|scope| {

                   let mut inputs = Vec::new();
                   let mut streams = Vec::new();
                   let mut pacts = Vec::new();

                   for (ts, stream_data) in datas.clone() {
                       let (input, stream) = scope.new_input::<Vec<Arg>>();
                       inputs.push((ts, input));
                       streams.push((ts, stream));
                       pacts.push(Pipeline);
                   }
                   
                   let (mut time_input, time_stream) = scope.new_input::<usize>();

                   let output_stream = temporal_join(streams, time_stream);
                   
                   output_stream.capture_into(send);

                   (inputs, time_input, output_stream.probe())
               });

           let first_time = times[0].0;
           inputs.iter().for_each(|(_, ref mut input)| {input.advance_to(first_time)});
           time_input.advance_to(first_time);


           // Send data and step the workers
           for round in 0..times.len()-1 {
               let next_epoch = times[round+1].0;
               
               time_input.send(times[round].1);
               time_input.advance_to(next_epoch);
               
               inputs.iter().for_each(|(ref mut ts, ref mut input)| {
                   if worker.index() == 0 {
                       let input_data = datas.get(&ts)
                           .unwrap_or(&Vec::new()).clone();
                       let input_data_tp = input_data.get(round)
                           .unwrap_or(&Vec::new()).clone();
                       
                       for d in input_data_tp {
                           let event = d.iter().cloned()
                                        .map(|arg| Arg::Int(arg))
                                        .collect();
                           input.send(event);
                       }
                   }

                   input.advance_to(next_epoch);
               });

               worker.step_while(|| probe.less_than(inputs[0].1.time()));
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
   fn temporal_join_test() {
        let EVENTS_PER_EPOCH = 3;
        let MAX_TP           = 3;
        let MAX_TS_DIFF      = 3;

        let mut ts_data_map = HashMap::new();

        for ts in 0..MAX_TS_DIFF {
            let mut ts_data = Vec::new();
            for tp in 0usize..MAX_TP {
                let mut tp_data = Vec::new();
                for num_events in 0..EVENTS_PER_EPOCH {
                    tp_data.push(vec![(ts*100 + tp*10 + num_events) as i32]);
                }
                ts_data.push(tp_data);
            }
            ts_data_map.insert(TS::new(ts), ts_data);
        }

        let mut times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let mut expected = vec![(1, vec![vec![110], vec![111], vec![112]]),
                                (2, vec![vec![120], vec![121], vec![122]])];

        test_temporal_join(ts_data_map.clone(), times, expected);
   
        times = vec![(0, 0), (1, 1), (2, 3), (4, 4)];

        expected = vec![(1, vec![vec![110], vec![111], vec![112]]),
                        (2, vec![vec![220], vec![221], vec![222]])];

        test_temporal_join(ts_data_map, times, expected);
   }

   #[test]
   fn repeat_test() {
       let data = vec![vec![vec![3]],
                       vec![vec![4]],
                       vec![vec![5]]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];
        let expected = vec![(1, vec![vec![3]]),
                            (2, vec![vec![4]])];
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, probe) = 
                worker.dataflow::<usize,_,_>(|scope| {
                let (input, stream) = scope.new_input::<Vec<Arg>>();
    
                let output = stream.repeat(PREV);

                let probe = output.probe();
                output.capture_into(send);
                (input, probe)
            });
           
           let first_time = times[0].0;
           input.advance_to(first_time);

            for round in 0usize..data.len() {
                if worker.index() == 0 {
                    data.get(round).unwrap().iter().for_each(|tuple| {
                        let event = tuple.iter().cloned().map(|arg| {
                            Arg::Int(arg)
                        }).collect();
                        input.send(event);
                    });
                }
                
                let new_time = times[round+1].0;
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
}

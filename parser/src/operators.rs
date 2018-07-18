use timely::dataflow::channels::pact::Pipeline;
use std::fmt::Debug;
use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use timely::Data;
use timely::dataflow::{Stream, Scope};
use timely::dataflow::operators::Operator;
use timely::dataflow::operators::generic::InputHandle;
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::generic::OutputHandle;
use timely::dataflow::operators::{Capability, Concat};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timeunit::{TS, TP};
use timely::dataflow::operators::generic::Notificator;
use timely::dataflow::operators::generic::FrontierNotificator;
use timely::dataflow::operators::generic::FrontieredInputHandle;
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;
use types::Arg::{Int, Str, Var};
use types::Formula::Fact;
use types::Arg;
use types::Formula;
use std::iter::Iterator;

// Need to use Vec<Arg> instead of D, because I need to be able to access the
// individual data elements and perform .get operations on the vector. I need
// to know that it is a vector in order to use its functions.
pub trait Join<G: Scope<Timestamp=Product<RootTimestamp, Product<usize, usize>>>> {
    fn inner_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Stream<G, Vec<Arg>>, Vec<String>);
    
    fn accummulative_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>,
                  func: fn(&HashSet<Vec<Arg>>, &HashSet<Vec<Arg>>) -> Vec<Vec<Arg>>) 
        -> (Stream<G, Vec<Arg>>, Vec<String>);

    fn union_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Stream<G, Vec<Arg>>, Vec<String>);
    
    fn anti_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Stream<G, Vec<Arg>>, Vec<String>);
    
    fn projection(&self,
                  column_names: &Vec<String>,
                  wanted_column_names: Vec<String>)
                      -> (Stream<G, Vec<Arg>>, Vec<String>);

    fn repeat(&self, tp: TP) -> Stream<G, Vec<Arg>>;
}

impl<G: Scope<Timestamp=Product<RootTimestamp, Product<usize, usize>>>> Join<G> for Stream<G, Vec<Arg>> {    
    fn inner_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Stream<G, Vec<Arg>>, Vec<String>) {
        // TODO: Implement time differentiated join
        let ns1 = names1.clone();
        let ns2 = names2.clone();
        let (new_var_order, key_indices1, key_indices2) 
            = find_common_bound_variables(ns1, ns2);
    
        let mut d1s: HashMap<usize, HashMap<Vec<Arg>, Vec<Vec<Arg>>>>
            = HashMap::new();
        let mut d2s: HashMap<usize, HashMap<Vec<Arg>, Vec<Vec<Arg>>>>
            = HashMap::new();

        let output_stream 
            = self.binary_notify(&stream2, Pipeline, Pipeline, "Inner Join", None, 
                                 move |input1, input2, output, notificator| {

            input1.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    let (key, non_keys) = split_keys(tuple, &key_indices1);
                    d1s.entry(time.time().inner.outer.clone()).or_insert_with(HashMap::new)
                       .entry(key.clone()).or_insert_with(Vec::new)
                       .push(non_keys.clone());
                });
                
                notificator.notify_at(time.delayed(&time.time()));
            });
            
            input2.for_each(|time, data| {
                data.drain(..).for_each(|d| {
                    let (key, non_keys) = split_keys(d.clone(), &key_indices2);
                    d2s.entry(time.time().inner.outer.clone()).or_insert_with(HashMap::new)
                       .entry(key.clone()).or_insert_with(Vec::new)
                       .push(non_keys.clone());
                });
            
                notificator.notify_at(time.delayed(&time.time()));
            });

            while let Some(cap) = notificator.next() {
                let current_tp = cap.0.time().inner.outer.clone();
                    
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
                                output.session(&cap.0).give(
                                        join_matching_tuples(&key, &lhs_non_key, &rhs_non_key))
                            })
                        });
                    }
                    
                }
            }
            
        });
        (output_stream, new_var_order)
    }

    fn union_join(&self, 
                  stream2: &Stream<G, Vec<Arg>>, 
                  tp1: TP,
                  tp2: TP,
                  names1: &Vec<String>, 
                  names2: &Vec<String>) -> (Stream<G, Vec<Arg>>, Vec<String>) {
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
                  names2: &Vec<String>) -> (Stream<G, Vec<Arg>>, Vec<String>) {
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
        -> (Stream<G, Vec<Arg>>, Vec<String>) {

        if names1 != names2 {
            return (self.clone(), names1.clone());
        }

        let mut d1s: HashMap<usize, HashSet<Vec<Arg>>>
            = HashMap::new();
        let mut d2s: HashMap<usize, HashSet<Vec<Arg>>>
            = HashMap::new();

        let mut closed_tps = HashSet::new();

        let output_stream = self.binary_notify(&stream2, Pipeline, Pipeline,
                    "Union", None, move |input1, input2, output, notificator| {

            input1.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    d1s.entry(time.time().inner.outer.clone())
                        .or_insert_with(HashSet::new).insert(tuple);
                });
                notificator.notify_at(time.delayed(&time.time()));
            });

            input2.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    d2s.entry(time.time().inner.outer.clone())
                        .or_insert_with(HashSet::new).insert(tuple);
                });
                notificator.notify_at(time.delayed(&time.time()));
            });

            while let Some(cap) = notificator.next() {
                let current_tp = cap.0.time().inner.outer.clone();

                closed_tps.insert(current_tp);
                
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

                lhs_data.union(&rhs_data).into_iter().for_each(|d| {
                    output.session(&cap.0).give(d.clone());
                });
            }

        });

        (output_stream, names1.clone())
    }
    
    fn projection(&self,
                  column_names: &Vec<String>,
                  wanted_column_names: Vec<String>)
                                          -> (Stream<G, Vec<Arg>>, Vec<String>) {

        let (indices, new_names) = get_wanted_indices(&column_names, &wanted_column_names);

        let stream = self.unary(Pipeline, "Projection", |_cap, _info| {
            move |input, output| {
                while let Some((time, data)) = input.next() {
                    data.drain(..).for_each(|d| {
                        let mut new_tuple = vec![];
                        indices.iter().for_each(|i| {
                            match d.get(*i) {
                                Some(entry) => new_tuple.push((*entry).clone()),
                                None => ()
                            }
                        });
                        output.session(&time).give(new_tuple);
                    });
                }
            }
        });

        (stream, new_names)
    }

    fn repeat(&self, tp: TP) -> Stream<G, Vec<Arg>> {
        let out_stream = self.unary(Pipeline, "Repeat", |_cap, _info| {
            move |input, output| {
                while let Some((time, data)) = input.next() {
                    output.session(&time).give_content(data);
                }
            }
        });

        out_stream
    }
}

pub fn nary<B, L, P, G>(others: Vec<(TS, Stream<G, Vec<Arg>>)>, mut pacts: Vec<P>,
                   name: &str, constructor: B) -> Stream<G, Vec<Arg>>
    where
        G: Scope<Timestamp=Product<RootTimestamp, Product<usize, usize>>>,  
        B: FnOnce(Capability<Product<RootTimestamp, Product<usize, usize>>>) -> L,
        L: FnMut(&mut Vec<(TS, FrontieredInputHandle<G::Timestamp, Vec<Arg>, P::Puller>)>,
                 &mut OutputHandle<G::Timestamp, Vec<Arg>, Tee<G::Timestamp, Vec<Arg>>>,
                 &mut Notificator<G::Timestamp>) + 'static,
        P: ParallelizationContract<Product<RootTimestamp, Product<usize, usize>>, Vec<Arg>> {

    let scope = others[0].1.scope();
    let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());

    let mut ts_diff_input_pair = Vec::new();

    others.into_iter()
        .for_each(|(ts, stream)| {
            let input = builder.new_input(&stream, pacts.pop().unwrap());
            ts_diff_input_pair.push((ts.clone(), input));
        });

    let (mut output_wrapper, output_stream) = builder.new_output();

    builder.set_notify(false);

    let mut notificator = FrontierNotificator::new();
    
    builder.build(move |capability| {
        let mut logic = constructor(capability);
        
        let logging = scope.logging();
        move |frontiers| {
            let mut fs = vec![];
            let mut ts_diff_frontiered_inputs = vec![];
            
            frontiers.iter().zip(ts_diff_input_pair.iter_mut()).for_each(
                |(f, (ts_diff, input))| {
                fs.push(f);
                ts_diff_frontiered_inputs.push((ts_diff.clone(), FrontieredInputHandle::new(input, f)));
            });
           
            let mut notificator: Notificator<'_, G::Timestamp> = Notificator::new(&fs[..], &mut notificator, &logging);
            
            let mut output_handle = output_wrapper.activate();
            logic(&mut ts_diff_frontiered_inputs, &mut output_handle, &mut notificator);
        }
    });

    output_stream
}

fn get_wanted_tp(tp: &TP, curr_time: usize) -> Option<usize> {
    match tp {
        CURR => Some(curr_time),
        PREV => {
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
    use std;
    use timely::dataflow::operators::Probe;
    use timely::dataflow::operators::Input;
    use timely::dataflow::InputHandle;
    use operators::get_wanted_indices;
    use operators::find_common_bound_variables;
    use std::collections::HashMap;
    use timely::dataflow::operators::Capture;
    use timely::dataflow::scopes::Child;
    use timely::dataflow::operators::ToStream;
    use timely::dataflow::operators::capture::extract::Extract;
    use operators::Join;
    use timely::dataflow::{Stream, Scope};
    use operators::split_keys;
    use timely;
    use timely::dataflow::operators::capture::event::Event::*;
    use std::fmt::Debug;
    use timely::dataflow::channels::pact::Pipeline;
    use timeunit::TP::{CURR, PREV};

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
        let (data, actual_names) = timely::example(|scope| {
            let var_names1 = vec!["y".into(), "s".into(), "x".into()];
            let lhs = vec![vec!(5, 0, 4)]
                       .to_stream(scope);

            let var_names2 = vec!["x".into(), "z".into(), "y".into()]; 
            let rhs = vec![vec!(4, 7, 5)] 
                      .to_stream(scope);

            let (stream, names) = lhs.inner_join(&rhs, &CURR, &CURR, 
                                                 &var_names1, &var_names2);
            (stream.capture(), names)
        });

        let raw_data = match data.recv().unwrap() {
            Messages(_, res) => res,
            _ => Vec::new()
        };

        println!("Data: {:?}", raw_data);
        println!("Names: {:?}", actual_names);
        let expected_tuples = vec![vec![5, 4, 0, 7]];
        let expected_names = vec!["y".to_owned(), "x".to_owned(), "s".to_owned(), "z".to_owned()];

        assert_eq!(expected_tuples, raw_data);
        assert_eq!(expected_names, actual_names);
    }
    
    #[test]
    fn union_join_test() {
        let (data, names) = timely::example(|scope| {
            let var_names = vec!["a".into(), "b".into(), "c".into()];

            let lhs = vec![vec!(1, 2, 3)].to_stream(scope);
            let rhs = vec![vec!(4, 5, 6)].to_stream(scope);

            let (stream, names) = lhs.union_join(&rhs, &CURR, &CURR,
                                                 &var_names, &var_names);
            (stream.capture(), names)
        });

        let raw_data = match data.recv().unwrap() {
            Messages(_, res) => res,
            _ => Vec::new()
        };

        println!("Data: {:?}", raw_data);
        let expected_tuples = vec![vec![1, 2, 3], 
                                   vec![4, 5, 6]];

        assert_eq!(expected_tuples, raw_data);
    }
    
    #[test]
    fn anti_join_test() {
        let (data, names) = timely::example(|scope| {
            let var_names = vec!["a".into(), "b".into()];

            let lhs = vec![vec![1, 2], vec![3, 4], vec![5, 6], vec![7, 8]]
                .to_stream(scope);
            let rhs = vec![vec![5, 6], vec![1, 2], vec![9, 10]]
                .to_stream(scope);

            let (stream, names) = lhs.anti_join(&rhs, &CURR, &CURR,
                                                 &var_names, &var_names);
            (stream.capture(), names)
        });

        let raw_data = match data.recv().unwrap() {
            Messages(_, res) => res,
            _ => Vec::new()
        };

        println!("Data: {:?}", raw_data);
        let expected_tuples: Vec<Vec<i32>> = vec![vec![3, 4], vec![7, 8]]; 

        assert_eq!(expected_tuples, raw_data);
    }
    
    #[test]
    fn projection_test() {
        let (data, names) = timely::example(|scope| {
            let column_names = vec!["a".into(), "b".into(), "c".into()];
            let stream = vec![vec!(1, 2, 3),
                              vec!(4, 5, 6)]
                       .to_stream(scope);

            let wanted_column_names = vec!["b".into(), "a".into()];
            let (new_stream, names) 
                = stream.projection(&column_names, wanted_column_names);
            
            (new_stream.capture(), names)
        });

        let raw_data = match data.recv().unwrap() {
            Messages(_, res) => res,
            _ => Vec::new()
        };

        println!("Data: {:?}", raw_data);
        let expected_tuples = vec![vec![2, 1], 
                                   vec![5, 4]];

        assert_eq!(expected_tuples, raw_data);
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

    #[test]
    fn nary_test() {
        let stream_capture = timely::example(|scope| {
            let fst: Stream<_, Vec<i32>> = vec![vec![1, 2],
                           vec![3, 4]].to_stream(scope);

            let snd:Stream<_, Vec<i32>> = vec![vec![5, 6],
                           vec![7, 8]].to_stream(scope);

            let trd = vec![vec![9, 0],
                           vec![10, 11]].to_stream(scope);

            let all_streams = vec![fst.clone(), snd, trd];
            let pacts = vec![Pipeline, Pipeline, Pipeline];

            let stream = fst.nary(all_streams, pacts, "Nary Union", |_cap| {
                    |inputs, output| {
                        inputs.into_iter().for_each(|input| {
                            input.for_each(|time, data| {
                                data.drain(..).for_each(|d| {
                                    output.session(&time).give(d.clone());
                                });
                            })
                        })
                    }
                });

            stream.capture()
        });


        let expected_tuples = vec![vec![1, 2],
                                   vec![3, 4],
                                   vec![5, 6],
                                   vec![7, 8],
                                   vec![9, 0],
                                   vec![10, 11]];

        let raw_data = match stream_capture.recv().unwrap() {
            Messages(_, res) => res,
            _ => Vec::new()
        };

        println!("Data from output stream: {:?}", raw_data);
        assert_eq!(expected_tuples, raw_data);
    }

    #[test]
    fn replication_test() {
        let stream_captures = timely::example(|scope| {
            let stream = vec![vec!(1, 2, 3),
                              vec!(4, 5, 6)].to_stream(scope);

            let mut stream_captures = vec![];
            stream.replicate_n_times(3).into_iter().for_each(|stream| {
                stream_captures.push(stream.capture());
            });

            stream_captures
        });

        let expected_tuples = vec![vec![1, 2, 3],
                                   vec![4, 5, 6]];

        stream_captures.into_iter().for_each(|data| {
            let raw_data = match data.recv().unwrap() {
                Messages(_, res) => res,
                _ => Vec::new()
            };

            println!("Data: {:?}", raw_data);
            assert_eq!(expected_tuples, raw_data);
        });
    }
}

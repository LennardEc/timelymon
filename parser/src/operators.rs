use timely::dataflow::channels::pact::Pipeline;
use std::fmt::Debug;
use std::collections::HashMap;
use std::hash::Hash;
use timely::Data;
use timely::dataflow::operators::generic::Binary;
use timely::dataflow::{Stream, Scope};
use timely::dataflow::operators::Operator;
use timely::dataflow::operators::generic::InputHandle;
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::generic::OutputHandle;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;

// Need to use Vec<D> instead of D, because I need to be able to access the
// individual data elements and perform .get operations on the vector. I need
// to know that it is a vector in order to use its functions.
pub trait Join<G: Scope, D: Data+Clone+Eq+Hash+Debug> {
    fn inner_join(&self, 
                  stream2: &Stream<G, Vec<D>>, 
                  names1: Vec<String>, 
                  names2: Vec<String>) -> (Stream<G, Vec<D>>, Vec<String>);
    
    fn union_join(&self, 
                  stream2: &Stream<G, Vec<D>>, 
                  names1: Vec<String>, 
                  names2: Vec<String>) -> (Stream<G, Vec<D>>, Vec<String>);
    
    fn anti_join(&self, 
                  stream2: &Stream<G, Vec<D>>, 
                  names1: Vec<String>, 
                  names2: Vec<String>) -> (Stream<G, Vec<D>>, Vec<String>);
    
    fn projection(&self,
                  column_names: &Vec<String>,
                  wanted_column_names: Vec<String>)
                      -> (Stream<G, Vec<D>>, Vec<String>);

    fn nary<B, L, P>(&self, others: Vec<Stream<G, Vec<D>>>, number_outputs: i32,
           pacts: Vec<P>, name: &str, constructor: B) -> Vec<Stream<G, Vec<D>>>
        where
            B: FnOnce(Capability<G::Timestamp>) -> L,
            L: FnMut(&mut Vec<InputHandle<G::Timestamp, Vec<D>, P::Puller>>,
                     &mut Vec<OutputHandle<G::Timestamp, Vec<D>, Tee<G::Timestamp, Vec<D>>>>)+'static,
            P: ParallelizationContract<G::Timestamp, Vec<D>>;

    fn replicate_n_times(&self, n: i32) -> Vec<Stream<G, Vec<D>>>;
}

impl<G: Scope, D: Data+Clone+Eq+Hash+Debug> Join<G, D> for Stream<G, Vec<D>> {    
    fn inner_join(&self, 
                  stream2: &Stream<G, Vec<D>>, 
                  names1: Vec<String>, 
                  names2: Vec<String>) -> (Stream<G, Vec<D>>, Vec<String>) {
        let (new_var_order, key_indices1, key_indices2) 
            = find_common_bound_variables(names1, names2);
    
        let mut d1s: HashMap<Vec<D>, Vec<Vec<D>>> = HashMap::new();
        let mut d2s: HashMap<Vec<D>, Vec<Vec<D>>> = HashMap::new();

        let output_stream = self.binary_stream(&stream2, Pipeline, Pipeline, "Inner Join", move |input1, input2, output| {

            input1.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    let (key, non_keys) = split_keys(tuple, &key_indices1);
                    d1s.entry(key.clone()).or_insert_with(Vec::new).push(non_keys.clone());
                    if let Some(d2_non_keys) = d2s.get(&key) {
                        output.session(&time).give_iterator(
                            d2_non_keys.into_iter().map(|d| 
                        join_matching_tuples(&key, &non_keys, &d)));
                    }
                })
            });
            
            input2.for_each(|time, data| {
                data.drain(..).for_each(|d| {
                    let (key, non_keys) = split_keys(d.clone(), &key_indices2);
                    d2s.entry(key.clone()).or_insert_with(Vec::new).push(non_keys.clone());
                    if let Some(d1_non_keys) = d1s.get(&key) {
                        output.session(&time).give_iterator(
                            d1_non_keys.into_iter().map(|d| 
                        join_matching_tuples(&key, &d, &non_keys)));
                    }
                })
            });
        });
        (output_stream, new_var_order)
    }

    fn union_join(&self, 
                  stream2: &Stream<G, Vec<D>>, 
                  names1: Vec<String>, 
                  names2: Vec<String>) -> (Stream<G, Vec<D>>, Vec<String>) {

        if names1 != names2 {
            return (self.clone(), names1);
        }

        let output_stream = self.binary_stream(&stream2, Pipeline, Pipeline, 
                                 "Union Join", move |input1, input2, output| {

            input1.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    output.session(&time).give(tuple);
                })
            });
            
            input2.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    output.session(&time).give(tuple);
                })
            });
        });

        (output_stream, names1)
    }
    
    fn anti_join(&self, 
                  stream2: &Stream<G, Vec<D>>, 
                  names1: Vec<String>, 
                  names2: Vec<String>) -> (Stream<G, Vec<D>>, Vec<String>) {

        if names1 != names2 {
            return (self.clone(), names1);
        }

        let mut rhs_seen = vec![];
        let output_stream = self.binary_stream(&stream2, Pipeline, Pipeline, 
                                 "Anti Join", move |input1, input2, output| {

            input1.for_each(|time, data| {
                data.drain(..).for_each(|tuple| {
                    if !rhs_seen.contains(&tuple) {
                       output.session(&time).give(tuple.clone());
                    }
                })
            });
            
            input2.for_each(|_time, data| {
                data.drain(..).for_each(|tuple| {
                    rhs_seen.push(tuple.clone());
                })
            });
        });

        (output_stream, names1)
    }

    fn projection(&self,
                  column_names: &Vec<String>,
                  wanted_column_names: Vec<String>)
                                          -> (Stream<G, Vec<D>>, Vec<String>) {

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

    fn nary<B, L, P>(&self, others: Vec<Stream<G, Vec<D>>>, mut number_outputs: i32, mut pacts: Vec<P>,
                       name: &str, constructor: B) -> Vec<Stream<G, Vec<D>>>
        where
            B: FnOnce(Capability<G::Timestamp>) -> L,
            L: FnMut(&mut Vec<InputHandle<G::Timestamp, Vec<D>, P::Puller>>,
                     &mut Vec<OutputHandle<G::Timestamp, Vec<D>, Tee<G::Timestamp, Vec<D>>>>)+'static,
            P: ParallelizationContract<G::Timestamp, Vec<D>> {

        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());

        let mut inputs = Vec::new();

        others.into_iter()
            .for_each(|stream| {
                let input = builder.new_input(&stream, pacts.pop().unwrap());
                inputs.push(input);
            });

        let mut output_wrappers = vec![];
        let mut output_streams = vec![];

        while number_outputs > 0 {
            let (output, stream) = builder.new_output();
            output_wrappers.push(output);
            output_streams.push(stream);
            number_outputs -= 1;
        }

        builder.set_notify(false);

        builder.build(move |capability| {
            let mut logic = constructor(capability);
            move |_frontiers| {
                let mut output_handles = vec![];
                output_wrappers.iter_mut().for_each(|output| {
                    let output_handle = output.activate();
                    output_handles.push(output_handle);
                });
                logic(&mut inputs, &mut output_handles);
            }
        });

        output_streams
    }

    fn replicate_n_times(&self, mut n: i32) -> Vec<Stream<G, Vec<D>>> {
        let mut builder = OperatorBuilder::new("Replicate".to_owned(), self.scope());

        let mut input = builder.new_input(&self, Pipeline);

        let mut output_wrappers = vec![];
        let mut output_streams = vec![];

        while n > 0 {
            let (output, stream) = builder.new_output();
            output_wrappers.push(output);
            output_streams.push(stream);
            n -= 1;
        }

        builder.set_notify(false);

        builder.build(move |capability| {
            move |_frontiers| {
                let mut output_handles = vec![];
                output_wrappers.iter_mut().for_each(|output| {
                    let output_handle = output.activate();
                    output_handles.push(output_handle);
                });

                input.for_each(|time, data| {
                    data.drain(..).for_each(|d| {
                        // Output the data to all outputs
                        output_handles.iter_mut().for_each(|output| {
                            output.session(&time).give(d.clone());
                        });
                    });
                });
            }
        });

        output_streams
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

            let (stream, names) = lhs.inner_join(&rhs, var_names1, var_names2);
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
            let var_names1 = vec!["a".into(), "b".into(), "c".into()];
            let lhs = vec![vec!(1, 2, 3)]
                       .to_stream(scope);

            let var_names2 = vec!["a".into(), "b".into(), "c".into()]; 
            let rhs = vec![vec!(4, 5, 6)] 
                      .to_stream(scope);

            let (stream, names) = lhs.union_join(&rhs, var_names1, var_names2);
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
        let res = timely::execute_from_args(std::env::args(), |worker| {

            let mut input1 = InputHandle::new();
            let mut input2 = InputHandle::new();
    
            // create a new input, exchange data, and inspect its output
            let (probe, data, names) = worker.dataflow(|scope| {
                let s1 = scope.input_from(&mut input1);
                let s2 = scope.input_from(&mut input2);

                let var_names = vec!["a".into(), "b".into(), "c".into()];

                let (stream, names) = s1.anti_join(&s2, var_names.clone(), var_names);
                (stream.probe(), stream.capture(), names)
            });
   
            let in1 = vec![vec![1, 2, 3],
                           vec![4, 5, 6]];
            let in2 = vec![vec![4, 5, 6],
                           vec![7, 8, 9]];
            for round in 0 .. 2 {
 
                match ((*in1).get(round), (*in2).get(round)) {
                    (Some(x), Some(y)) => {
                        input1.send(x.clone());
                        input2.send(y.clone());
                    },
                    _ => ()
                };

                input1.advance_to(round+1);
                input2.advance_to(round+1);

                while probe.less_than(input1.time()) {
                    worker.step();
                }
            }

            input1.close();
            input2.close();

            worker.step();
            worker.step();
            
            data.extract()
        }).unwrap();
        
        let join = res.join();
        let mut actual = vec![];
        join.into_iter().for_each(|x| {
            match x {
                Ok(mut data) => {
                    data.into_iter().for_each(|(_, mut data)| {
                        actual.append(&mut data)
                    });
                },
                _ => ()
            }
        });
        
        let expected = vec![vec![1, 2, 3]];
        assert_eq!(expected, actual);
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
        let stream_captures = timely::example(|scope| {
            let fst: Stream<_, Vec<i32>> = vec![vec![1, 2],
                           vec![3, 4]].to_stream(scope);

            let snd:Stream<_, Vec<i32>> = vec![vec![5, 6],
                           vec![7, 8]].to_stream(scope);

            let trd = vec![vec![9, 0],
                           vec![10, 11]].to_stream(scope);

            let all_streams = vec![fst.clone(), snd, trd];
            let pacts = vec![Pipeline, Pipeline, Pipeline];

            let streams = fst.nary(all_streams, 3, pacts, "Nary Union", |_cap| {
                    |inputs, outputs| {
                        inputs.into_iter().for_each(|input| {
                            input.for_each(|time, data| {
                                data.drain(..).for_each(|d| {
                                    // Output the data to all outputs
                                    outputs.iter_mut().for_each(|output| {
                                        output.session(&time).give(d.clone());
                                    });
                                });
                            })
                        })
                    }
                });

            let mut stream_captures = vec![];
            streams.into_iter().for_each(|stream| {
                stream_captures.push(stream.capture());
            });

            stream_captures
        });


        let expected_tuples = vec![vec![1, 2],
                                   vec![3, 4],
                                   vec![5, 6],
                                   vec![7, 8],
                                   vec![9, 0],
                                   vec![10, 11]];

        let mut i = 0;
        stream_captures.into_iter().for_each(|data| {
            let raw_data = match data.recv().unwrap() {
                Messages(_, res) => res,
                _ => Vec::new()
            };

            println!("Data for stream{}: {:?}", i, raw_data);
            assert_eq!(expected_tuples, raw_data);
            i += 1;
        });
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

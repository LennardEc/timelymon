use timely::dataflow::channels::pact::Pipeline;
use std::fmt::Debug;
use std::collections::HashMap;
use std::hash::Hash;
use timely::Data;
use timely::dataflow::operators::generic::Binary;
use timely::dataflow::{Stream, Scope};

pub trait Join<G: Scope, D: Data+Clone+Eq+Hash+Debug> {
    fn inner_join(&self, 
                  stream2: &Stream<G, Vec<D>>, 
                  names1: Vec<String>, 
                  names2: Vec<String>) -> (Stream<G, Vec<D>>, Vec<String>);
    
    fn union_join(&self, 
                  stream2: &Stream<G, Vec<D>>, 
                  names1: Vec<String>, 
                  names2: Vec<String>) -> (Stream<G, Vec<D>>, Vec<String>);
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
}

use std::collections::{BTreeMap, HashSet};
use parser::formula_syntax_tree::Constant;

pub fn verify_results(actual: BTreeMap<usize, Vec<Vec<Constant>>>, mut expected: BTreeMap<usize, Vec<Vec<Constant>>>) -> bool {
    if actual.len() != expected.len() {
        println!("Unequal length actual {} != expected {}", actual.len(), expected.len());
        return false;
    }

    for (key, values1) in actual {
        if let Some(exp_values1) = expected.get_mut(&key) {
            let mut values = HashSet::with_capacity(values1.len());
            for v in values1 { values.insert(v); }
            let mut exp_values = HashSet::with_capacity(exp_values1.len());
            for v in exp_values1 { exp_values.insert(v.clone()); }

            if values.len() != exp_values.len() {
                println!("Unequal number of records at Keys: ({})   actual {} != expected {}", key, values.len(), exp_values.len());
                return false;
            }

            let x = values.iter().all(|x| if exp_values.contains(x) { true } else {
                println!("Tuple {:?} is not in expected results", x);
                false
            });

            if !x {
                return false
            }
        } else {
            println!("Miss matching Keys: ({})", key);
            return false
        }
    }
    println!("Results Verified succesfully");
    true
}
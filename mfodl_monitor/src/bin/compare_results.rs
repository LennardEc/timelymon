extern crate mfodl_monitor;
extern crate rand;
extern crate structopt;
extern crate timely;
extern crate nom;

use std::collections::{BTreeMap, HashSet};
use std::{println};

use mfodl_monitor::parser::formula_syntax_tree::{Constant};
use std::path::{Path};

use structopt::StructOpt;
use mfodl_monitor::parser::csv_parser::{parse_timelymon_results, parse_verimon_results};

// const MODE_VALS: &[&str] = &["order", "out_of_order"];

#[derive(Debug, StructOpt)]
#[structopt(name = "Compare", about = "Compare two result files")]
pub struct ProgArgs {
    first_file: String,
    second_file: String,

    #[structopt(short, long, default_value="0")]
    mode1: usize,
    #[structopt(short, long, default_value="1")]
    mode2 : usize,
}

fn main() {
    let args = ProgArgs::from_args();

    let f1 = args.first_file;
    let f2 = args.second_file;

    let f1_path = Path::new(&f1);
    let f2_path = Path::new(&f2);
    if Path::exists(f1_path) && Path::exists(f2_path) {
        let res1 = if args.mode1 == 0 {
            parse_timelymon_results(f1)
        } else {
            // todo pass max_ts
            parse_verimon_results(f1, (false, 0))
        };
        println!("File 1 parsed");

        let res2 = if args.mode2 == 1 {
            parse_verimon_results(f2, (false, 0))
        } else {
            // todo pass max_ts
            parse_timelymon_results(f2)
        };
        println!("File 2 parsed");

        assert!(verify_results(res1, res2));
        println!("Verified");

    } else {
        panic!("The first file ({:?}) cannot be accessed", f1)
    };
}

fn verify_results(actual: BTreeMap<usize, Vec<Vec<Constant>>>, mut expected: BTreeMap<usize, Vec<Vec<Constant>>>, ) -> bool {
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
#![allow(dead_code)]

extern crate clap;
extern crate mfodl_monitor;
extern crate rand;
extern crate timely;

use std::collections::{BTreeMap, HashMap};

use clap::Parser;
use mfodl_monitor::{build_dependency_graph, create_dataflow, parse_formula};
// use rand::{Rng, StdRng};
use std::path::PathBuf;
use std::time::Instant;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::{Capture, Probe, UnorderedInput};
use timely::progress::nested::product::Product;
// use timely::progress::timestamp::RootTimestamp;

use mfodl_monitor::dataflow_constructor::dataflow_constructor::FlowValues::{Data, MetaData};
use mfodl_monitor::parser::csv_parser::{
    parse_csv_file_to_vec, parse_delay_csv_file_to_vec, parse_verimon_results,
};
use mfodl_monitor::parser::formula_syntax_tree::Arg;

///Timelymon is a First-Order Monitoring tool which transparently supports parallel execution
#[derive(Debug, Parser)]
#[clap(name = "timelymon", version = "0.1.0")]
pub struct Args {
    /// Policy string
    policy: String,

    /// Data set file
    file: PathBuf,
}

fn main() {
    let args = Args::parse();

    let policy = "B(x,z) && x == w".to_string();
    let path_data = args.file;

    let data_specs = vec![
        "50K50TS".to_string(),
        "100K100TS".to_string(),
        "250K250TS".to_string(),
    ];
    let num_workers = 1;
    let num_runs = 5;

    let mut res_fun1: HashMap<String, Vec<String>> = HashMap::new();
    let mut res_hash1: HashMap<String, Vec<String>> = HashMap::new();
    println!(
        "Dataset {:?} with {} workers and {} runs",
        path_data.to_str(),
        num_workers.clone(),
        num_runs.clone()
    );
    let mut time_per_run = Vec::new();
    let full_time = Instant::now();
    execute(policy.clone(), path_data.clone(), num_workers);
    time_per_run.push(full_time.elapsed().as_micros());
    res_fun1.entry(key.clone()).or_default().push(value);

    println!("------------------In order---------------------:");
    for (key, val) in res_hash1.clone() {
        println!("{}", key);
        for v in val {
            println!("{}", v);
        }
    }

    for (key, val) in res_fun1.clone() {
        println!("#{}", key);
        print!("[");
        for v in val {
            print!(" {}, ", v);
        }
        println!("]");
    }
}

fn execute(policy: String, path_data: PathBuf, workers: usize) {
    let start = Instant::now();
    let result = parse_csv_file_to_vec(path_data.clone());

    println!("Length result: {}", result.len());

    let mut times = Vec::new();
    let mut datas = Vec::new();

    result.iter().for_each(|((tp, ts), tuples)| {
        times.push((*tp, *ts));
        datas.push(tuples.clone());
    });

    //let mut expected = parse_verimon_results(path_result);
    println!("Time elapsed preparation is: {:?}", start.elapsed());

    let start_overhead = Instant::now();
    let (send, recv) = ::std::sync::mpsc::channel();
    let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

    let input_data: Vec<Vec<String>> = datas
        .into_iter()
        .map(|data| data.into_iter().collect())
        .collect();

    let graph = build_dependency_graph(&parse_formula(&policy));
    let time_execute = Instant::now();
    timely::execute(timely::Configuration::Process(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let (mut input, cap, _probe) = worker.dataflow::<usize, _, _>(|scope| {
            let ((input, input_cap), stream) = scope.new_unordered_input::<(usize, String)>();

            let (_attrs, output) = create_dataflow(graph.clone(), stream);

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, probe)
        });

        println!("Time elapsed for overhead: {:?}", start_overhead.elapsed());
        // Send data and step the workers
        let start_computation = Instant::now();
        if worker.index() == 0 {
            for round in 0usize..times.len() {
                let next_epoch = times[round].0;
                let new_prod = Product::new(cap.outer, next_epoch);

                let data = input_data.get(round).unwrap_or(&Vec::new()).clone();

                let mut send_data = Vec::new();
                for d in data {
                    send_data.push((times[round].1, d));
                }

                input
                    .session(cap.delayed(&new_prod))
                    .give_iterator(send_data.into_iter());
                worker.step();
            }
            let new_prod = Product::new(cap.outer, times.len());
            input
                .session(cap.delayed(&new_prod))
                .give((10000000, "<eos>".parse().unwrap()));
            worker.step();
        }

        println!(
            "Time elapsed for computation: {:?}",
            start_computation.elapsed()
        );
    })
    .unwrap();
    println!("Time execute block: {:?}", time_execute.elapsed());

    let start_post = Instant::now();
    // Vector holding a tuple (timepoint, vector with data for each timestamp)
    let _actual_res: Vec<_> = recv
        .extract()
        .iter()
        .cloned()
        .map(|(time, tuples)| (time.inner, tuples))
        .collect();

    //print_operator_result(btree_res.clone());
    // println!("Result set size {}", btree_res.len());
    //let verdict = verify_results(btree_res, expected.clone());
    //assert!(verdict);
    println!("-------------------- finsihed -------------------");
    println!(
        "Time elapsed for post-processing and verification: {:?}",
        start_post.elapsed()
    );
}

fn verify_results(
    actual: BTreeMap<(usize, usize), Vec<Vec<Arg>>>,
    expected: BTreeMap<(usize, usize), Vec<Vec<Arg>>>,
) -> bool {
    if actual.len() != expected.len() {
        println!(
            "Unequal length actual {} != expected {}",
            actual.len(),
            expected.len()
        );
        return false;
    }

    for (key, values) in actual {
        if let Some(exp_values) = expected.get(&key) {
            if values.len() != exp_values.len() {
                println!(
                    "Unequal number of records at Keys: ({}, {})   actual {} != expected {}",
                    key.0.clone(),
                    key.1.clone(),
                    values.len(),
                    exp_values.len()
                );
                return false;
            }

            //values.sort();
            //exp_values.sort();

            for i in 0..values.len() {
                let act_val = values[i].clone();
                let exp_val = exp_values[i].clone();

                if act_val != exp_val {
                    println!(
                        "Value miss match at Keys: ({}, {}) and index {}",
                        key.0.clone(),
                        key.1.clone(),
                        i
                    );
                    return false;
                }
            }
        } else {
            println!("Miss matching Keys: ({}, {})", key.0.clone(), key.1.clone());
            return false;
        }
    }
    println!("Results Verified succesfully");
    true
}

fn print_operator_result(res: BTreeMap<(usize, usize), Vec<Vec<Arg>>>) {
    res.iter().for_each(|((time, ts), tuples)| {
        println!("Tp {}: ", time);
        for tuple in tuples {
            print!("    ");
            print!("TS {}:", ts);
            for v_ in tuple {
                print!(" {}  ", v_)
            }
            println!();
        }
    });
}
